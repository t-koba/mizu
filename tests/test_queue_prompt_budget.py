"""Queue opening prompt-budget trimming: fit, drain, exact read and preflight."""
import dataclasses
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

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

FINISH = {"outcome": "wait", "wait_seconds": 60, "summary": "Read the queues", "state": "Next."}


def token(message, role="worker"):
    return digest(canonical(["queue-message-ack-v1", role, message["queue"], message["id"],
                             digest(canonical(message["body"])), digest(canonical(message["refs"]))]))


class CappedDriver(ScriptDriver):
    """Test double with a pi-durable-like local hard prompt cap."""

    def __init__(self, callback=None, cap=65536, *, keep=None):
        super().__init__(callback)
        self.PROMPT_LIMIT_BYTES = cap
        self.keep = keep
        self.queue_bytes = None

    def fit(self, context, driver, decoded, prompt):
        # Fix the queue allowance at the first opening's requested boundary.
        # Other prompt sections (including previous state) vary between runs.
        def size(value):
            return len(json.dumps(value, ensure_ascii=False).encode("utf-8"))

        if self.queue_bytes is None:
            target = json.loads(prompt)["queues"]
            for index, message in enumerate(reversed(queue_facts.prompt_budget_slots(target))):
                if index < self.keep:
                    message["ack_token"] = token(message)
                    message["ack_handle"] = "0" * 16
                else:
                    queue_facts.omit_body_for_prompt_budget(message)
            self.queue_bytes = size(target)
        self.PROMPT_LIMIT_BYTES = size(decoded) - size(decoded["queues"]) + self.queue_bytes
        return _fit_queues_to_driver_cap(context, driver, decoded, prompt)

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

    def dispatch(self, driver, *, event_trigger=False):
        engine = Engine(self.config, driver=driver)
        if driver.keep is None:
            return engine.run(self.project, "worker", event_trigger=event_trigger)
        with patch("mizu.engine_run._fit_queues_to_driver_cap", driver.fit):
            return engine.run(self.project, "worker", event_trigger=event_trigger)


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

        driver = CappedDriver(reader, keep=2)
        units = 0
        seen_bodyful = []
        saw_stub = False
        def _pending_total():
            return sum(self.store.pending(name, "role:worker")["count"]
                       for name in ("answers", "notes"))
        # Event-triggered units keep draining after body progress; only a
        # no-progress handoff may suppress an unchanged oversized stub.
        while queue_facts.due(self.project, "worker"):
            expected = {name: self.store.pending(name, "role:worker")["count"]
                        for name in ("answers", "notes")}
            prompts.clear()
            result = self.dispatch(driver, event_trigger=True)
            self.assertNotIn("skipped", result)
            units += 1
            self.assertEqual(len(prompts), 1)
            prompt_bytes = prompts[0].encode("utf-8")
            self.assertLessEqual(len(prompt_bytes), driver.PROMPT_LIMIT_BYTES)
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
            if _pending_total() > 0:
                self.assertTrue(queue_facts.due(self.project, "worker"),
                                "body progress must keep a drainable backlog due")
            self.assertLess(units, 10)
        # Trimming engaged, everything drained by event-triggered runs, oldest first.
        self.assertEqual(_pending_total(), 0)
        self.assertFalse(queue_facts.due(self.project, "worker"))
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

        driver = CappedDriver(reader, keep=0)
        self.dispatch(driver)
        self.assertEqual(len(prompts), 1)
        self.assertLessEqual(len(prompts[0].encode("utf-8")), driver.PROMPT_LIMIT_BYTES)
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

    def test_event_trigger_progress_keeps_remaining_stub_due(self):
        written = [self.store.append("notes", {"title": f"n{i}", "body": "x" * 900},
                                    "operator") for i in range(2)]
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(prompt)
            ctx.handle("finish", dict(FINISH))

        driver = CappedDriver(reader, keep=1)
        first = self.dispatch(driver, event_trigger=True)
        self.assertNotIn("skipped", first)
        first_messages = json.loads(prompts[-1])["queues"][0]["messages"]
        bodyful = [message for message in first_messages if "body" in message]
        stubs = [message for message in first_messages
                 if message.get("body_omitted") == "prompt_budget"]
        self.assertEqual(len(bodyful), 1)
        self.assertEqual(len(stubs), 1)
        self.assertNotIn("ack_token", stubs[0])
        self.assertTrue(self.store.delivered("notes", bodyful[0]["seq"], "role:worker"))
        self.assertFalse(self.store.delivered("notes", stubs[0]["seq"], "role:worker"))
        self.assertTrue(queue_facts.due(self.project, "worker"))

        second = self.dispatch(driver, event_trigger=True)
        self.assertNotIn("skipped", second)
        self.assertEqual(len(prompts), 2)
        signals = self.project.snapshots.get()["progress"]["signals"]
        self.assertTrue(signals["message"])
        self.assertFalse(signals["input"])
        second_messages = json.loads(prompts[-1])["queues"][0]["messages"]
        self.assertEqual([message["id"] for message in second_messages], [stubs[0]["id"]])
        self.assertIn("body", second_messages[0])
        self.assertTrue(self.store.delivered("notes", stubs[0]["seq"], "role:worker"))
        self.assertTrue(all(self.store.delivered("notes", message["seq"], "role:worker")
                            for message in written))
        self.assertFalse(queue_facts.due(self.project, "worker"))

    def test_new_message_passes_full_opening_of_noticed_stubs(self):
        older = [self.store.append("notes", {"title": f"n{i}", "body": "x" * 900},
                                   "operator") for i in range(4)]
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(prompt)
            ctx.handle("finish", dict(FINISH))

        driver = CappedDriver(reader, keep=0)
        first = self.dispatch(driver, event_trigger=True)
        self.assertNotIn("skipped", first)
        stubs = json.loads(prompts[-1])["queues"][0]["messages"]
        self.assertEqual([message["id"] for message in stubs],
                         [message["id"] for message in older])
        self.assertTrue(all(message.get("body_omitted") == "prompt_budget"
                            and "ack_token" not in message for message in stubs))
        self.assertFalse(queue_facts.due(self.project, "worker"))
        self.assertEqual(self.store.pending("notes", "role:worker")["count"], 4)

        fresh = self.store.append("notes", {"title": "fresh", "body": "small"}, "operator")
        self.assertTrue(queue_facts.due(self.project, "worker"))
        second = self.dispatch(driver, event_trigger=True)
        self.assertNotIn("skipped", second)
        row = json.loads(prompts[-1])["queues"][0]
        self.assertEqual(row["count"], 5)
        self.assertEqual([message["id"] for message in row["messages"]], [fresh["id"]])
        self.assertIn("body", row["messages"][0])
        self.assertTrue(self.store.delivered("notes", fresh["seq"], "role:worker"))
        self.assertTrue(all(not self.store.delivered("notes", message["seq"], "role:worker")
                            for message in older))
        self.assertEqual(self.store.pending("notes", "role:worker")["count"], 4)
        self.assertFalse(queue_facts.due(self.project, "worker"))

        retrieved = self.context().handle("message_read", {"id": older[0]["id"]})
        self.assertEqual(retrieved["body"], {"title": "n0", "body": "x" * 900})
        self.assertTrue(self.store.delivered("notes", older[0]["seq"], "role:worker"))

    def test_prefer_unnoticed_pending_does_not_cross_delayed_head(self):
        instant = datetime(2026, 1, 1, tzinfo=timezone.utc)
        now = instant.isoformat()
        older = self.store.append("notes", {"title": "old", "body": "large"},
                                  "operator", now=now)
        stored = self.store._message("notes", older["seq"])
        self.store.record_prompt_notice(
            "notes", older["seq"], "role:worker", "notice-unit", id=older["id"],
            body_digest=digest(canonical(stored["body"])),
            refs_digest=digest(canonical(stored["refs"])), now=now)
        delayed_at = (instant + timedelta(days=1)).isoformat()
        delayed = self.store.append("notes", {"title": "delayed"}, "operator",
                                    deliver_at=delayed_at, now=now)
        newer = self.store.append("notes", {"title": "new"}, "operator", now=now)

        view = self.store.pending("notes", "role:worker", newest=4, now=now,
                                  prefer_unnoticed=True)
        self.assertEqual(view["count"], 1)
        self.assertEqual([message["id"] for message in view["messages"]], [older["id"]])
        self.assertNotIn(delayed["id"], [message["id"] for message in view["messages"]])
        self.assertNotIn(newer["id"], [message["id"] for message in view["messages"]])
        self.assertTrue(view["more"])
        self.assertFalse(self.store.due("notes", "role:worker", now=now))

    def test_failed_handoff_releases_its_prompt_budget_notice(self):
        written = self.store.append("notes", {"title": "only", "body": "z" * 900}, "operator")

        def fail(ctx, prompt, profile=None):
            raise RuntimeError("driver failed after receiving opening")

        driver = CappedDriver(fail, keep=0)
        with self.assertRaisesRegex(RuntimeError, "driver failed"):
            self.dispatch(driver, event_trigger=True)
        self.assertFalse(self.store._notice("notes", written["seq"], "role:worker"))
        self.assertTrue(queue_facts.due(self.project, "worker"))
        self.assertEqual(self.store.pending("notes", "role:worker")["count"], 1)

    def test_event_trigger_stub_notice_suppresses_repeat_wake(self):
        written = self.store.append("notes", {"title": "only", "body": "z" * 900}, "operator")
        prompts = []

        def reader(ctx, prompt, profile=None):
            prompts.append(prompt)
            ctx.handle("finish", dict(FINISH))

        driver = CappedDriver(reader, keep=0)
        first = self.dispatch(driver, event_trigger=True)
        self.assertNotIn("skipped", first)
        self.assertEqual(len(prompts), 1)
        self.assertLessEqual(len(prompts[0].encode("utf-8")), driver.PROMPT_LIMIT_BYTES)
        stub = json.loads(prompts[0])["queues"][0]["messages"][0]
        self.assertEqual(stub["id"], written["id"])
        self.assertEqual(stub["queue"], "notes")
        self.assertEqual(stub["seq"], written["seq"])
        self.assertEqual(stub.get("body_omitted"), "prompt_budget")
        self.assertNotIn("body", stub)
        # A stub carries no acknowledgement and no delivery credit.
        self.assertNotIn("ack_token", stub)
        self.assertFalse(self.store.delivered("notes", written["seq"], "role:worker"))
        # The handed stub suppresses only its own repeat event wake.
        self.assertFalse(queue_facts.due(self.project, "worker"))
        self.assertEqual(self.store.pending("notes", "role:worker")["count"], 1)
        # Two further event triggers must not launch: same unchanged stub.
        for _ in range(2):
            calls = []
            def _reader(ctx, prompt, profile=None, _calls=calls):
                _calls.append(prompt)
                ctx.handle("finish", dict(FINISH))
            result = Engine(self.config, driver=CappedDriver(_reader, cap=driver.PROMPT_LIMIT_BYTES)).run(
                self.project, "worker", event_trigger=True)
            self.assertEqual(result.get("skipped"), "no-event")
            self.assertEqual(calls, [])
            self.assertFalse(self.store.delivered("notes", written["seq"], "role:worker"))
            self.assertFalse(queue_facts.due(self.project, "worker"))
        # A later message still wakes the reader and takes the opening ahead
        # of the noticed stub, which remains pending without delivery credit.
        later = self.store.append("notes", {"title": "later", "body": "small"}, "operator")
        self.assertTrue(queue_facts.due(self.project, "worker"))
        prompts.clear()
        result = Engine(self.config, driver=CappedDriver(reader, cap=65536)).run(
            self.project, "worker", event_trigger=True)
        self.assertNotIn("skipped", result)
        queued = json.loads(prompts[-1])["queues"][0]["messages"]
        self.assertEqual([row["id"] for row in queued], [later["id"]])
        self.assertIn("body", queued[0])
        self.assertTrue(self.store.delivered("notes", later["seq"], "role:worker"))
        self.assertFalse(self.store.delivered("notes", written["seq"], "role:worker"))
        self.assertEqual(self.store.pending("notes", "role:worker")["count"], 1)
        self.assertFalse(queue_facts.due(self.project, "worker"))
        # A later opening with room can still deliver the noticed body.
        prompts.clear()
        self.dispatch(CappedDriver(reader, cap=65536))
        queued = json.loads(prompts[-1])["queues"][0]["messages"]
        self.assertEqual([row["id"] for row in queued], [written["id"]])
        self.assertIn("body", queued[0])
        self.assertTrue(self.store.delivered("notes", written["seq"], "role:worker"))
        self.assertFalse(queue_facts.due(self.project, "worker"))

    def test_notice_upgrades_to_body_delivery_on_read_and_handoff(self):
        # A notice is not delivery; an exact read retrieves and credits it.
        written = self.store.append("notes", {"title": "only", "body": "z" * 900}, "operator")
        prompts = []
        offered = []

        def reader(ctx, prompt, profile=None):
            prompts.append(prompt)
            offered.append({source.id for source in ctx.message_acks.offered.values()})
            ctx.handle("finish", dict(FINISH))

        self.dispatch(CappedDriver(reader, keep=0))
        self.assertEqual(len(prompts), 1)
        stub = json.loads(prompts[0])["queues"][0]["messages"][0]
        self.assertEqual(stub.get("body_omitted"), "prompt_budget")
        self.assertNotIn("ack_token", stub)
        self.assertEqual(offered[-1], set())
        self.assertFalse(self.store.delivered("notes", written["seq"], "role:worker"))
        self.assertFalse(queue_facts.due(self.project, "worker"))
        # Exact retrieval still works and records real body delivery.
        read = self.context().handle("message_read", {"id": written["id"]})
        self.assertEqual(read["body"], {"title": "only", "body": "z" * 900})
        self.assertTrue(self.store.delivered("notes", written["seq"], "role:worker"))
        self.assertFalse(queue_facts.due(self.project, "worker"))
        # A corrupt binding never suppresses the wake again.
        second = self.store.append("notes", {"title": "two", "body": "q" * 900}, "operator")
        prompts.clear()
        self.dispatch(CappedDriver(reader, keep=0))
        self.assertEqual(json.loads(prompts[-1])["queues"][0]["messages"][0].get("body_omitted"),
                         "prompt_budget")
        self.assertFalse(queue_facts.due(self.project, "worker"))
        signals = self.project.snapshots.get()["progress"]["signals"]
        self.assertFalse(signals["message"] or signals["input"])
        notice_path = self.store._notice_path("notes", second["seq"], "role:worker")
        raw = json.loads(notice_path.read_text())
        raw["body_digest"] = "0" * 64
        notice_path.write_text(json.dumps(raw))
        self.assertTrue(queue_facts.due(self.project, "worker"))
        # A later bodyful handoff supersedes the notice as real delivery.
        prompts.clear()
        self.dispatch(CappedDriver(reader, cap=65536))
        handed = json.loads(prompts[-1])["queues"][0]["messages"][0]
        self.assertIn("body", handed)
        self.assertEqual(handed["body"], {"title": "two", "body": "q" * 900})
        self.assertTrue(self.store.delivered("notes", second["seq"], "role:worker"))
        self.assertFalse(notice_path.exists())
        self.assertFalse(queue_facts.due(self.project, "worker"))

    def test_bodyful_threaded_message_with_stub_records_notice(self):
        # Regression: notice() recurses through ``refers`` even when the
        # bodyful thread context was delivered earlier; its queue must be
        # available when the separate current stub is recorded.
        first = self.store.append("notes", {"title": "a", "body": "x"}, "operator")
        second = self.store.append("notes", {"title": "b", "body": "y"}, "operator")
        third = self.store.append("notes", {"title": "c", "body": "z"}, "operator")
        for message in (first, second):
            self.store.record_delivery("notes", message["seq"], "role:worker", "prior-unit")
        stored_third = self.store._message("notes", third["seq"])
        bindings = {third["id"]: {
            "queue": "notes", "seq": third["seq"], "id": third["id"],
            "body_digest": digest(canonical(stored_third["body"])),
            "refs_digest": digest(canonical(stored_third["refs"])),
        }}
        rows = [{"queue": "notes", "count": 3, "more": False, "through": 3, "messages": [
            {"id": first["id"], "queue": "notes", "seq": first["seq"],
             "refs": [second["id"]], "body": {"title": "a", "body": "x"},
             "refers": [{"id": second["id"], "queue": "notes",
                         "seq": second["seq"],
                         "body": {"title": "b", "body": "y"}}]},
            {"id": third["id"], "queue": "notes", "seq": third["seq"],
             "refs": [], "body_omitted": "prompt_budget"},
        ]}]
        body_progress = queue_facts.deliver_opening(
            self.project, "worker", rows, "unit-threaded")
        self.assertFalse(body_progress)
        # Old bodyful thread context must not prevent the stub notice walk.
        queue_facts.record_prompt_notices(self.project, "worker", rows, bindings,
                                          "unit-threaded", body_progress=body_progress)
        notice_path = self.store._notice_path("notes", third["seq"], "role:worker")
        self.assertTrue(notice_path.exists())
        stored = self.store._notice("notes", third["seq"], "role:worker")
        self.assertIsNotNone(stored)
        self.assertEqual(stored["id"], third["id"])
        # A notice never counts as delivery.
        self.assertFalse(self.store.delivered("notes", third["seq"], "role:worker"))

    def test_removal_retires_prompt_notice_directory(self):
        # Retention/removal must retire the notice directory with the
        # message: absent is fine, but no orphan sidecar may survive.
        written = self.store.append("notes", {"title": "only", "body": "z" * 900},
                                    "operator")
        stored = self.store._message("notes", written["seq"])
        self.store.record_prompt_notice(
            "notes", written["seq"], "role:worker", "unit-retire",
            id=written["id"],
            body_digest=digest(canonical(stored["body"])),
            refs_digest=digest(canonical(stored["refs"])))
        notice_dir = self.store._notice_dir("notes", written["seq"])
        notice_path = self.store._notice_path("notes", written["seq"], "role:worker")
        self.assertTrue(notice_path.exists())
        self.assertTrue(notice_dir.is_dir())
        # Same shared cleanup as explicit removal: retention pruning retires
        # delivery facts, notices and skip runs with the body.
        message = self.store._message("notes", written["seq"])
        self.store._remove_message("notes", written["seq"], message)
        self.assertFalse(notice_path.exists())
        self.assertFalse(notice_dir.exists())

    def test_record_notice_does_not_reread_omitted_body(self):
        # The handed opening already supplied exact digests; recording must
        # not reread the omitted body. ``due`` still validates against the
        # live message so stale bindings fail open.
        written = self.store.append("notes", {"title": "only", "body": "z" * 900},
                                    "operator")
        stored = self.store._message("notes", written["seq"])
        body_digest = digest(canonical(stored["body"]))
        refs_digest = digest(canonical(stored["refs"]))
        with patch.object(self.store, "_message",
                          side_effect=AssertionError("must not reread omitted body")):
            record = self.store.record_prompt_notice(
                "notes", written["seq"], "role:worker", "unit-no-reread",
                id=written["id"], body_digest=body_digest, refs_digest=refs_digest)
        self.assertIsNotNone(record)
        self.assertEqual(record["id"], written["id"])
        self.assertFalse(self.store.delivered("notes", written["seq"], "role:worker"))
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

    def test_operator_previews_trim_before_queue_bodies(self):
        opening = [{"queue": "notes", "count": 1, "messages": [{
            "id": "a" * 32, "queue": "notes", "seq": 1, "refs": [],
            "body": {"title": "pending", "body": "still delivered"}}]}]
        operator = [{"queue": "notes", "author": "operator", "messages": [{
            "id": "b" * 32, "seq": 2, "body_preview": "operator" * 250,
            "preview_truncated": True}]}]
        decoded = {"queues": opening, "operator_messages": operator}
        prompt = json.dumps(decoded, ensure_ascii=False)
        # Leave room for the pending message's acknowledgement token and
        # operator exact-ID stub, but not its preview.
        cap = len(prompt.encode("utf-8")) - 500
        context = SimpleNamespace(run_dir=self.project.root, config=self.config,
                                  role=SimpleNamespace(name="worker"),
                                  message_acks=UnitHandoffs())
        fitted, tokens = _fit_queues_to_driver_cap(context, CappedDriver(cap=cap),
                                                    decoded, prompt)
        self.assertLessEqual(len(fitted.encode("utf-8")), cap)
        result = json.loads(fitted)
        pending = result["queues"][0]["messages"][0]
        self.assertIn("body", pending)
        self.assertIn("ack_token", pending)
        self.assertEqual(result["operator_messages"][0]["messages"][0].get("body_omitted"),
                         "prompt_budget")
        self.assertNotIn("body_preview", result["operator_messages"][0]["messages"][0])
        self.assertEqual(tokens, {pending["ack_token"]})
        self.assertEqual(set(context.message_acks.offered), tokens)

    def test_prompt_budget_uses_utf8_bytes(self):
        decoded = {"queues": [{"queue": "notes", "count": 1, "messages": [{
            "id": "a" * 32, "queue": "notes", "seq": 1, "refs": [],
            "body": {"title": "wide", "body": "é" * 100}}]}]}
        prompt = json.dumps(decoded, ensure_ascii=False)
        cap = len(prompt.encode("utf-8")) - 50
        handoffs = UnitHandoffs()
        context = SimpleNamespace(run_dir=self.project.root, config=self.config,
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
        context = SimpleNamespace(run_dir=self.project.root, config=config,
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
        preview_context = SimpleNamespace(run_dir=self.project.root, config=config,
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
        context = SimpleNamespace(run_dir=self.project.root, config=self.config,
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
        preview_context = SimpleNamespace(run_dir=self.project.root, config=self.config,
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
