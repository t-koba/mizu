"""Queue opening prompt-budget trimming: fit, drain, exact read and preflight."""
import dataclasses
import json
from types import SimpleNamespace

import support  # noqa: F401
from support import Fixture, ScriptDriver
from mizu import dispatch_evidence, queue_facts
from mizu.drivers import EVENT_RECORD_BYTES
from mizu.errors import ConfigError
from mizu.fs import canonical, digest
from mizu.engine_run import _fit_queues_to_driver_cap
from mizu.message_acks import UnitHandoffs
from mizu.shared_records import MANIFEST_ROWS
from mizu.kernel import parse_queues
from mizu.pi_durable import PiDurableDriver
from mizu.project import Project
from mizu.runtime import Engine

QUEUES = {
    "notes": {"write": ["role:*", "operator", "host"],
              "read": ["role:worker", "operator", "host"],
              "wake": ["role:worker"], "ack_queue": "handled",
              "schema": {"title": {"type": "string", "max": 80, "required": True},
                         "body": {"type": "string", "max": 1000}}},
    "answers": {"write": ["operator"], "read": ["role:*", "operator", "host"],
                "wake": ["role:worker"], "ack_queue": "handled",
                "schema": {"title": {"type": "string", "max": 80, "required": True},
                           "body": {"type": "string", "max": 1000}}},
    "handled": {"write": ["host"], "read": ["host"]},
}

FINISH = {"outcome": "wait", "summary": "Read the queues", "state": "Next."}


def token(message, role="worker"):
    return digest(canonical(["queue-message-ack-v1", role, message["queue"], message["id"],
                             digest(canonical(message["body"])), digest(canonical(message["refs"]))]))


class CappedDriver(ScriptDriver):
    """Test double with a pi-durable-like local hard prompt cap."""

    def __init__(self, callback=None, cap=65536):
        super().__init__(callback)
        self.PROMPT_LIMIT_BYTES = cap

    def preflight_prompt(self, prompt):
        if len(prompt.encode("utf-8")) > self.PROMPT_LIMIT_BYTES:
            raise ConfigError("Prompt exceeds the bounded record")


class QueuePromptBudgetFixture(Fixture):
    def setUp(self):
        super().setUp()
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=(*roles["worker"].capabilities, "queues"))
        self.config = dataclasses.replace(
            self.config, roles=roles, queues=parse_queues(QUEUES),
            limits=dataclasses.replace(self.config.limits, queue_opening_messages=4))
        self.project = Project(self.config, self.project.name)
        self.store = self.project.kernel_queues

    def dispatch(self, driver):
        return Engine(self.config, driver=driver).run(self.project, "worker")


class PromptBudgetTrimTests(QueuePromptBudgetFixture):
    def test_budget_candidates_trim_refs_then_newest_across_queues(self):
        queues = [
            {"queue": "a-new", "messages": [
                {"id": "new-1", "seq": 1, "at": "2026-01-02T00:00:00+00:00", "body": {}},
                {"id": "new-2", "seq": 2, "at": "2026-01-02T00:00:00+00:00", "body": {},
                 "refers": [{"id": "new-ref", "body": {}}]},
            ]},
            {"queue": "z-old", "messages": [
                {"id": "old-1", "seq": 1, "at": "2026-01-01T00:00:00+00:00", "body": {}},
                {"id": "old-2", "seq": 2, "at": "2026-01-01T00:00:00+00:00", "body": {},
                 "refers": [{"id": "old-ref-1", "body": {}}, {"id": "old-ref-2", "body": {}}]},
            ]},
        ]
        self.assertEqual(
            [slot["id"] for slot in queue_facts.prompt_budget_slots(queues)],
            ["old-ref-2", "old-ref-1", "new-ref", "new-2", "new-1", "old-2", "old-1"],
        )

    def test_oversized_opening_fits_and_drains_in_order(self):
        refs_target = [self.store.append("answers", {"title": f"a{i}", "body": "r" * 900},
                                        "operator") for i in range(5)]
        notes = [self.store.append("notes", {"title": f"n{i}", "body": "x" * 900}, "operator")
                 for i in range(3)]
        parent = self.store.append("notes", {"title": "parent", "body": "y" * 900},
                                   "operator", refs=[refs_target[4]["id"]])
        prompts = []
        offered_ids = []

        def reader(ctx, prompt, profile=None):
            prompts.append(prompt)
            offered_ids.append({source.id for source in ctx.message_acks.offered.values()})
            ctx.handle("finish", dict(FINISH))

        cap = 9000
        units = 0
        seen_bodyful = []
        saw_stub = False
        while queue_facts.due(self.project, "worker"):
            expected = {name: self.store.pending(name, "role:worker")["count"]
                        for name in ("answers", "notes")}
            prompts.clear()
            self.dispatch(CappedDriver(reader, cap=cap))
            units += 1
            self.assertEqual(len(prompts), 1)
            prompt_bytes = prompts[0].encode("utf-8")
            self.assertLessEqual(len(prompt_bytes), cap)
            decoded = json.loads(prompts[0])
            # Queue facts are preserved: counts track the undelivered remainder
            # while row shape and exact message ids stay.
            rows = {row["queue"]: row for row in decoded["queues"]}
            for name in ("answers", "notes"):
                row = rows.get(name, {"count": 0})
                self.assertEqual(row["count"], expected[name])
                if name in rows:
                    self.assertTrue({"queue", "count", "more", "messages", "through"}
                                    <= set(row))
            final_ack_ids = set()
            for row in decoded["queues"]:
                for message in row.get("messages", []):
                    self.assertIn("id", message)
                    if message.get("body_omitted") == "prompt_budget":
                        saw_stub = True
                        self.assertNotIn("ack_token", message)
                        continue
                    self.assertIn("body", message)
                    seen_bodyful.append((message["queue"], message["seq"]))
                    self.assertEqual(message.get("ack_token"), token(message))
                    final_ack_ids.add(message["id"])
                    for referred in message.get("refers", []):
                        if "body" in referred:
                            self.assertEqual(referred.get("ack_token"), token(referred))
                            final_ack_ids.add(referred["id"])
                        else:
                            self.assertNotIn("ack_token", referred)
                            if referred.get("body_omitted") == "prompt_budget":
                                saw_stub = True
                        self.assertIn("id", referred)
            # Only bodyful rows are credited; stubs stay undelivered.
            for row in decoded["queues"]:
                for message in row.get("messages", []):
                    delivered = self.store.delivered(row["queue"], message["seq"], "role:worker")
                    self.assertEqual(delivered, "body" in message)
                    for referred in message.get("refers", []):
                        if "queue" in referred and isinstance(referred.get("seq"), int):
                            self.assertEqual(
                                self.store.delivered(referred["queue"], referred["seq"],
                                                     "role:worker"), "body" in referred)
            self.assertEqual(offered_ids[-1], final_ack_ids)
            self.assertLess(units, 10)
        # Trimming engaged, everything drained, oldest first per queue.
        self.assertTrue(saw_stub)
        self.assertEqual(sorted(seen_bodyful),
                         [("answers", s) for s in range(1, 6)] + [("notes", s) for s in range(1, 5)])
        first_seen = {}
        for index, (queue, seq) in enumerate(seen_bodyful):
            first_seen.setdefault((queue, seq), index)
        for queue, seqs in (("answers", range(1, 6)), ("notes", range(1, 5))):
            self.assertEqual([first_seen[(queue, s)] for s in seqs],
                             sorted(first_seen[(queue, s)] for s in seqs))
        self.assertTrue(self.store.delivered("answers", refs_target[4]["seq"], "role:worker"))
        self.assertTrue(self.store.delivered("notes", parent["seq"], "role:worker"))
        for message in notes:
            self.assertTrue(self.store.delivered("notes", message["seq"], "role:worker"))

    def test_single_omitted_body_stays_exact_and_readable(self):
        written = self.store.append("notes", {"title": "only", "body": "z" * 900}, "operator")
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(prompt)
            ctx.handle("finish", dict(FINISH))

        self.dispatch(CappedDriver(reader, cap=5000))
        self.assertEqual(len(prompts), 1)
        self.assertLessEqual(len(prompts[0].encode("utf-8")), 5000)
        message = json.loads(prompts[0])["queues"][0]["messages"][0]
        self.assertEqual(message["id"], written["id"])
        self.assertEqual(message["queue"], "notes")
        self.assertEqual(message["seq"], written["seq"])
        self.assertEqual(message["refs"], [])
        self.assertEqual(message.get("body_omitted"), "prompt_budget")
        self.assertNotIn("body", message)
        self.assertNotIn("ack_token", message)
        # A bodyless stub is not delivery.
        self.assertFalse(self.store.delivered("notes", written["seq"], "role:worker"))
        # message_read is the exact retrieval path and records delivery.
        read = self.context().handle("message_read", {"id": written["id"]})
        self.assertEqual(read["body"], {"title": "only", "body": "z" * 900})
        self.assertTrue(self.store.delivered("notes", written["seq"], "role:worker"))
        # The consumed wake does not continue.
        self.assertFalse(queue_facts.due(self.project, "worker"))

    def test_preflight_rejection_before_handoff_credits_nothing(self):
        first = self.store.append("notes", {"title": "one", "body": "a"}, "operator")
        second = self.store.append("notes", {"title": "two", "body": "b"}, "operator")
        driver = CappedDriver(cap=512)
        with self.assertRaises(ConfigError):
            self.dispatch(driver)
        self.assertEqual(driver.calls, [])
        self.assertFalse(self.store.delivered("notes", first["seq"], "role:worker"))
        self.assertFalse(self.store.delivered("notes", second["seq"], "role:worker"))
        self.assertTrue(queue_facts.due(self.project, "worker"))

    def test_dispatch_preflight_runs_before_handoff(self):
        context = self.context()
        credited = []
        context._opening_handoff = lambda: credited.append(True)
        with self.assertRaises(ConfigError):
            dispatch_evidence.execute(context, CappedDriver(cap=8), "x" * 64)
        self.assertEqual(credited, [])
        self.assertFalse(getattr(context, "_dispatch_in_progress", False))
        self.assertFalse(getattr(context, "_dispatch_evidence", {}).get("attempts", []))

    def test_prompt_budget_uses_utf8_bytes(self):
        decoded = {"queues": [{"queue": "notes", "count": 1, "messages": [{
            "id": "a" * 32, "queue": "notes", "seq": 1, "refs": [],
            "body": {"title": "wide", "body": "é" * 100}}]}]}
        prompt = json.dumps(decoded, ensure_ascii=False)
        cap = len(prompt.encode("utf-8")) - 50
        handoffs = UnitHandoffs()
        context = SimpleNamespace(config=self.config,
                                  role=SimpleNamespace(name="worker"),
                                  message_acks=handoffs)
        fitted, tokens = _fit_queues_to_driver_cap(context, CappedDriver(cap=cap),
                                                    decoded, prompt)
        self.assertLessEqual(len(fitted.encode("utf-8")), cap)
        message = json.loads(fitted)["queues"][0]["messages"][0]
        self.assertEqual(message.get("body_omitted"), "prompt_budget")
        self.assertNotIn("body", message)
        self.assertNotIn("ack_token", message)
        self.assertEqual(tokens, set())
        self.assertEqual(handoffs.offered, {})

    def test_turnover_first_512_survivors_tokenized(self):
        # Four queues x 256 eligible messages, the first two newer than the
        # latter two, with short bodies and a cap near the post-preview size.
        # Trimming newest-first must turnover the 512-row manifest to the
        # surviving opening order without leaving a readable body untokened
        # among the first 512 survivors.
        handoffs = UnitHandoffs()
        queue_decls = dict(self.config.queues)
        source_decl = queue_decls["notes"]
        queue_decls.update({
            f"q{index}": dataclasses.replace(source_decl, name=f"q{index}")
            for index in range(4)
        })
        config = dataclasses.replace(self.config, queues=queue_decls)
        context = SimpleNamespace(config=config,
                                  role=SimpleNamespace(name="worker"),
                                  message_acks=handoffs)
        newer_at = "2026-01-02T00:00:00+00:00"
        older_at = "2026-01-01T00:00:00+00:00"

        def make(queue, seq, at):
            return {"id": f"{queue[-1]}{seq:031x}", "queue": queue, "seq": seq,
                    "at": at, "refs": [], "body": {"title": "t", "body": "x" * 20}}

        def fresh_opening():
            return [
                {"queue": "q0", "count": 256, "more": False,
                 "messages": [make("q0", seq, newer_at) for seq in range(1, 257)],
                 "through": 256},
                {"queue": "q1", "count": 256, "more": False,
                 "messages": [make("q1", seq, newer_at) for seq in range(1, 257)],
                 "through": 256},
                {"queue": "q2", "count": 256, "more": False,
                 "messages": [make("q2", seq, older_at) for seq in range(1, 257)],
                 "through": 256},
                {"queue": "q3", "count": 256, "more": False,
                 "messages": [make("q3", seq, older_at) for seq in range(1, 257)],
                 "through": 256},
            ]

        preview_opening = fresh_opening()
        preview_handoffs = UnitHandoffs()
        preview_context = SimpleNamespace(config=config,
                                          role=SimpleNamespace(name="worker"),
                                          message_acks=preview_handoffs)
        preview_handoffs.preview_opening(preview_context, preview_opening)
        post_preview = len(json.dumps({"queues": preview_opening},
                                      ensure_ascii=False).encode("utf-8"))
        cap = post_preview - 2000
        opening = fresh_opening()
        decoded = {"queues": opening}
        prompt = json.dumps(decoded, ensure_ascii=False)
        self.assertLess(len(prompt.encode("utf-8")), cap)
        self.assertLess(cap, post_preview)
        fitted, tokens = _fit_queues_to_driver_cap(context, CappedDriver(cap=cap),
                                                    decoded, prompt)
        self.assertLessEqual(len(fitted.encode("utf-8")), cap)
        fitted_queues = json.loads(fitted)["queues"]
        survivors = []
        for row in fitted_queues:
            for message in row.get("messages", []):
                if "body" in message:
                    survivors.append(message)
                else:
                    self.assertNotIn("ack_token", message)
                    self.assertEqual(message.get("body_omitted"), "prompt_budget")
        self.assertGreater(len(survivors), MANIFEST_ROWS)
        self.assertTrue(any(message["queue"] in {"q2", "q3"}
                            for message in survivors[:MANIFEST_ROWS]))
        self.assertLessEqual(len(handoffs.offered), MANIFEST_ROWS)
        self.assertEqual(set(handoffs.offered.keys()), set(tokens))
        self.assertEqual(set(tokens),
                         {message["ack_token"] for message in survivors[:MANIFEST_ROWS]})
        self.assertEqual(len(tokens), MANIFEST_ROWS)
        for message in survivors[:MANIFEST_ROWS]:
            self.assertEqual(message.get("ack_token"), token(message))
        for message in survivors[MANIFEST_ROWS:]:
            self.assertNotIn("ack_token", message)

    def test_aliased_ref_and_top_level_share_token(self):
        # Occurrence aliasing: the same source token appears bodyfully as a
        # top-level message and in ``refers``. Trimming the ``refers`` copy
        # must not retire the surviving top-level occurrence. 699 top-level
        # notes messages with 80-character bodies, message 1 referring to
        # target 601 plus a filler ref, and a handled (non-ack) row whose
        # bodies sit between the ref and top-level candidates in trim order.
        import copy
        handoffs = UnitHandoffs()
        context = SimpleNamespace(config=self.config,
                                  role=SimpleNamespace(name="worker"),
                                  message_acks=handoffs)
        target_seq = 601
        total = 699

        def make_body(seq):
            return {"title": f"t{seq:04d}", "body": "x" * 80}

        def fresh_opening():
            messages = []
            for seq in range(1, total + 1):
                messages.append({
                    "id": f"{seq:032x}",
                    "queue": "notes", "seq": seq,
                    "at": "2026-01-01T00:00:00+00:00",
                    "refs": [], "body": make_body(seq),
                })
            target = messages[target_seq - 1]
            filler = {"id": f"{9000:032x}", "queue": "notes",
                      "seq": 9000, "at": "2026-01-01T00:00:00+00:00",
                      "refs": [], "body": {"title": "filler", "body": "f" * 80}}
            messages[0]["refs"] = [target["id"], filler["id"]]
            messages[0]["refers"] = [copy.deepcopy(target), copy.deepcopy(filler)]
            handled = [{"id": f"{10000 + index:032x}", "queue": "handled", "seq": index,
                        "at": "2026-01-01T00:00:00+00:00", "refs": [],
                        "body": {"title": "h", "body": "y" * 80}}
                       for index in range(1, 4)]
            return [
                {"queue": "notes", "count": total, "more": False,
                 "messages": messages, "through": total},
                {"queue": "handled", "count": len(handled), "more": False,
                 "messages": handled, "through": len(handled)},
            ]

        preview_opening = fresh_opening()
        preview_handoffs = UnitHandoffs()
        preview_context = SimpleNamespace(config=self.config,
                                          role=SimpleNamespace(name="worker"),
                                          message_acks=preview_handoffs)
        preview_handoffs.preview_opening(preview_context, preview_opening)
        post_preview = len(json.dumps({"queues": preview_opening},
                                      ensure_ascii=False).encode("utf-8"))
        cap = post_preview - 2000
        opening = fresh_opening()
        # Keep the original bodies to name trimmed-only tokens below.
        filler_body = {"title": "filler", "body": "f" * 80}
        filler_ref = {"queue": "notes", "id": f"{9000:032x}",
                      "refs": [], "body": filler_body}
        filler_token = token(filler_ref)
        decoded = {"queues": opening}
        prompt = json.dumps(decoded, ensure_ascii=False)
        fitted, tokens = _fit_queues_to_driver_cap(context, CappedDriver(cap=cap),
                                                    decoded, prompt)
        self.assertLessEqual(len(fitted.encode("utf-8")), cap)
        fitted_queues = json.loads(fitted)["queues"]
        # The aliased target survives top-level with its token intact.
        survivor = None
        for row in fitted_queues:
            if row.get("queue") != "notes":
                continue
            for message in row.get("messages", []):
                if message.get("seq") == target_seq and "body" in message:
                    survivor = message
        self.assertIsNotNone(survivor)
        self.assertIn("ack_token", survivor)
        self.assertEqual(survivor["ack_token"], token(survivor))
        self.assertIn(survivor["ack_token"], tokens)
        self.assertIn(survivor["ack_token"], handoffs.offered)
        # Every bodyful token is returned and offered with exact binding;
        # bodyless stubs keep no token; trimmed-only tokens are absent.
        bodyful_tokens = set()
        for row in fitted_queues:
            for message in row.get("messages", []):
                if "body" in message:
                    if message["queue"] == "handled":
                        self.assertNotIn("ack_token", message)
                    elif "ack_token" in message:
                        self.assertEqual(message["ack_token"], token(message))
                        self.assertIn(message["ack_token"], tokens)
                        self.assertIn(message["ack_token"], handoffs.offered)
                        bodyful_tokens.add(message["ack_token"])
                else:
                    self.assertNotIn("ack_token", message)
                    self.assertEqual(message.get("body_omitted"), "prompt_budget")
                for referred in message.get("refers", []):
                    if "body" in referred:
                        self.assertIn("ack_token", referred)
                        self.assertEqual(referred["ack_token"], token(referred))
                        self.assertIn(referred["ack_token"], tokens)
                        self.assertIn(referred["ack_token"], handoffs.offered)
                        bodyful_tokens.add(referred["ack_token"])
                    else:
                        self.assertNotIn("ack_token", referred)
        self.assertEqual(bodyful_tokens, set(tokens))
        self.assertEqual(set(handoffs.offered.keys()), set(tokens))
        self.assertLessEqual(len(tokens), MANIFEST_ROWS)
        self.assertNotIn(filler_token, tokens)
        self.assertNotIn(filler_token, handoffs.offered)

    def test_durable_limit_is_the_event_record_bound(self):
        self.assertEqual(PiDurableDriver.PROMPT_LIMIT_BYTES, EVENT_RECORD_BYTES)
        driver = PiDurableDriver(self.config)
        driver.preflight_prompt("x" * EVENT_RECORD_BYTES)
        driver.preflight_prompt("é" * (EVENT_RECORD_BYTES // 2))
        with self.assertRaises(ConfigError):
            driver.preflight_prompt("x" * (EVENT_RECORD_BYTES + 1))
        with self.assertRaises(ConfigError):
            driver.preflight_prompt("é" * (EVENT_RECORD_BYTES // 2 + 1))
        with self.assertRaises(ConfigError):
            driver.preflight_prompt("")

    def test_durable_execute_preflights_before_starting_driver(self):
        driver = PiDurableDriver(self.config)
        context = SimpleNamespace(began=False,
                                  begin_driver=lambda *_: setattr(context, "began", True))
        with self.assertRaises(ConfigError):
            driver.execute(context, "x" * (EVENT_RECORD_BYTES + 1))
        self.assertFalse(context.began)
