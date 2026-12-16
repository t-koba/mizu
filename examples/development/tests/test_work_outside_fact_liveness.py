"""Bounded exact-index outside-fact liveness never scans queues or delivers."""
import hashlib
import io
import json
import sys
import tempfile
import tomllib
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    import work_view
    from work_outside_fact_liveness import observe_outside_fact
    from work_outside_fact_resolutions import build_outside_fact_resolution
    from work_records import ConversionError
    from mizu.kernel import QueueStore, parse_queues
    from mizu.kernel.queue_query import query_queue

QUEUES = tomllib.loads((DEVELOPMENT / "queues.toml").read_text(encoding="utf-8"))["queues"]
SCHEMA = QUEUES["work"]["schema"]
DECLARATIONS = parse_queues(QUEUES)
WORKER = "role:worker"
UNBOUND_DELIVERY = {"delivery_schema": 1, "delivery": "null\n"}
OPERATOR = "operator"
WAITER = "wi_" + "f" * 32
OTHER = "wi_" + "0" * 32


def outside_wait(queue, observation):
    return {"kind": "outside_fact", "queue": queue, "observation": observation}


def outside_digest(observation):
    return hashlib.sha256(observation.encode("utf-8")).hexdigest()


class _OutsideFactCase(unittest.TestCase):
    def setUp(self):
        self.store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        self.reads = []

    def query(self, request, *, actor=OPERATOR):
        scope = request["query"].get("scope")
        self.reads.append((request["queue"], scope))
        return query_queue(self.store, request["queue"], actor,
                           query=request["query"], cursor=request.get("cursor"))

    def assert_scopes(self, *expected):
        self.assertEqual(self.reads, list(expected))
        self.reads.clear()

    def append(self, queue, body, author, **kwargs):
        if queue == "work" and body.get("kind") == "transition":
            body = {**UNBOUND_DELIVERY, **body}
        return self.store.append(queue, body, author, **kwargs)

    def waiting(self, item, wait, *, status="blocked"):
        seed = self.append("work", {"item": item, "title": "Example", "kind": "item", "rev": 1, "status": "open"}, WORKER)
        transition = self.append("work", {"item": item, "title": "Example", "kind": "transition", **UNBOUND_DELIVERY, "rev": 2, "status": status, "holder": WORKER}, WORKER, refs=[seed["id"]])
        self.append("work", {"item": item, "title": "Example", "kind": "wait", "rev": 2, "status": status, "body": json.dumps(wait)}, WORKER, refs=[transition["id"]])

    def notice(self, observation, *, author="host", with_digest=True, digest=None, **kwargs):
        body = {"body": observation}
        if with_digest:
            body["outside_fact_digest"] = digest if digest is not None else outside_digest(observation)
        return self.append("notices", body, author, **kwargs)

    def proposal(self, observation, *, author="host", with_digest=True, digest=None, **kwargs):
        body = {"title": "Idea", "body": observation}
        if with_digest:
            body["outside_fact_digest"] = digest if digest is not None else outside_digest(observation)
        return self.append("proposals", body, author, **kwargs)

    def message_lookup(self, key):
        return self.store.message(key, OPERATOR)

    def snapshot_lookup(self, key):
        raise AssertionError("snapshot lookup unused for outside-fact")

    def observe(self, waiter=WAITER, **kwargs):
        return observe_outside_fact(self.query, waiter, SCHEMA, DECLARATIONS, **kwargs)


class DeclarationTests(unittest.TestCase):
    def test_supported_queues_declare_exact_digest_index(self):
        for name in ("proposals", "notices"):
            with self.subTest(queue=name):
                self.assertEqual(QUEUES[name]["query_indexes"], ["outside_fact_digest"])
                self.assertNotIn("body", QUEUES[name]["query_indexes"])
                field = QUEUES[name]["schema"]["outside_fact_digest"]
                self.assertEqual(field["type"], "digest")
                self.assertFalse(field.get("required", False))


class DueTests(_OutsideFactCase):
    def test_single_due_host_notice_is_due_with_candidate(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        row = self.notice("Release installed")
        digest = outside_digest("Release installed")
        before_notice_worker = self.store.delivered("notices", row["seq"], WORKER)
        before_notice_operator = self.store.delivered("notices", row["seq"], OPERATOR)
        before_work_worker = [self.store.delivered("work", seq, WORKER) for seq in (1, 2, 3)]
        before_work_operator = [self.store.delivered("work", seq, OPERATOR) for seq in (1, 2, 3)]
        result = self.observe()
        self.assertEqual(result, {"status": "due", "reason": "single_due_match", "candidate": row["id"]})
        self.assert_scopes(
            ("work", {"field": "body.item", "value": WAITER}),
            ("notices", {"field": "body.outside_fact_digest", "value": digest}),
        )
        self.assertEqual(self.store.delivered("notices", row["seq"], WORKER), before_notice_worker)
        self.assertEqual(self.store.delivered("notices", row["seq"], OPERATOR), before_notice_operator)
        self.assertEqual([self.store.delivered("work", seq, WORKER) for seq in (1, 2, 3)], before_work_worker)
        self.assertEqual([self.store.delivered("work", seq, OPERATOR) for seq in (1, 2, 3)], before_work_operator)

    def test_single_due_operator_proposal_is_due(self):
        self.waiting(WAITER, outside_wait("proposals", "Ship it"))
        row = self.proposal("Ship it", author="operator")
        digest = outside_digest("Ship it")
        before_proposal_worker = self.store.delivered("proposals", row["seq"], WORKER)
        before_proposal_operator = self.store.delivered("proposals", row["seq"], OPERATOR)
        before_work_worker = [self.store.delivered("work", seq, WORKER) for seq in (1, 2, 3)]
        before_work_operator = [self.store.delivered("work", seq, OPERATOR) for seq in (1, 2, 3)]
        result = self.observe()
        self.assertEqual(result["status"], "due")
        self.assertEqual(result["candidate"], row["id"])
        self.assert_scopes(
            ("work", {"field": "body.item", "value": WAITER}),
            ("proposals", {"field": "body.outside_fact_digest", "value": digest}),
        )
        self.assertEqual(self.store.delivered("proposals", row["seq"], WORKER), before_proposal_worker)
        self.assertEqual(self.store.delivered("proposals", row["seq"], OPERATOR), before_proposal_operator)
        self.assertEqual([self.store.delivered("work", seq, WORKER) for seq in (1, 2, 3)], before_work_worker)
        self.assertEqual([self.store.delivered("work", seq, OPERATOR) for seq in (1, 2, 3)], before_work_operator)
        self.assertFalse(self.store.delivered("proposals", row["seq"], WORKER))

    def test_role_authored_match_is_not_live(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        # notices rejects role writes; use proposals role-authored body instead.
        self.waiting(OTHER, outside_wait("proposals", "Ship it"))
        self.proposal("Ship it", author="role:worker")
        result = self.observe(OTHER)
        self.assertEqual(result, {"status": "unknown", "reason": "no_live_match"})


class UnknownTests(_OutsideFactCase):
    def test_no_match_is_unknown(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        self.notice("Other text")
        self.assertEqual(self.observe(), {"status": "unknown", "reason": "no_live_match"})
        self.assert_scopes(
            ("work", {"field": "body.item", "value": WAITER}),
            ("notices", {"field": "body.outside_fact_digest", "value": outside_digest("Release installed")}),
        )

    def test_delayed_message_is_unknown(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        self.notice("Release installed", deliver_at="2099-01-01T00:00:00+00:00")
        self.assertEqual(self.observe(), {"status": "unknown", "reason": "no_live_match"})

    def test_removed_match_is_unknown(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        live = self.notice("Release installed")
        real = self.query
        def with_tombstone(request, *, actor=OPERATOR):
            page = real(request, actor=actor)
            if request["queue"] == "notices":
                page = dict(page, rows=[dict(row, removed=True,
                                            **{"body.body": None, "body.outside_fact_digest": None}) if row["id"] == live["id"] else row
                                       for row in page["rows"]])
            return page
        self.assertEqual(observe_outside_fact(with_tombstone, WAITER, SCHEMA, DECLARATIONS),
                         {"status": "unknown", "reason": "no_live_match"})

    def test_ambiguous_matches_are_unknown_without_candidate(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        self.notice("Release installed")
        self.notice("Release installed")
        result = self.observe()
        self.assertEqual(result, {"status": "unknown", "reason": "ambiguous_match"})
        self.assertNotIn("candidate", result)

    def test_missing_digest_is_unknown_never_absence(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        self.notice("Release installed", with_digest=False)
        self.assertEqual(self.observe(), {"status": "unknown", "reason": "no_live_match"})
        self.assert_scopes(
            ("work", {"field": "body.item", "value": WAITER}),
            ("notices", {"field": "body.outside_fact_digest", "value": outside_digest("Release installed")}),
        )

    def test_mismatched_digest_is_unknown(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        self.notice("Release installed", digest=outside_digest("Other text"))
        self.assertEqual(self.observe(), {"status": "unknown", "reason": "no_live_match"})

    def test_digest_match_with_body_mismatch_is_unknown(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        # Writer error: digest of the observation paired with a different body.
        self.append("notices", {"body": "Other text", "outside_fact_digest": outside_digest("Release installed")}, "host")
        self.assertEqual(self.observe(), {"status": "unknown", "reason": "no_live_match"})

    def test_unsupported_queue_is_unknown(self):
        self.waiting(WAITER, outside_wait("questions", "Release installed"))
        self.assertEqual(self.observe(), {"status": "unknown", "reason": "unsupported_queue"})
        self.assert_scopes(("work", {"field": "body.item", "value": WAITER}))

    def test_malformed_waiters_are_refused(self):
        self.waiting(OTHER, {"kind": "code_change"})
        for waiter, error in (
            (WAITER, "thread absent"),
            (OTHER, "exact outside_fact"),
        ):
            with self.subTest(waiter=waiter), self.assertRaisesRegex(ConversionError, error):
                self.observe(waiter)

    def test_nonblocked_and_malformed_observation_are_refused(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"), status="doing")
        with self.assertRaisesRegex(ConversionError, "not blocked"):
            self.observe()
        self.reads.clear()
        seed = self.append("work", {"item": OTHER, "title": "Example", "kind": "item", "rev": 1, "status": "open"}, WORKER)
        transition = self.append("work", {"item": OTHER, "title": "Example", "kind": "transition", **UNBOUND_DELIVERY, "rev": 2, "status": "blocked", "holder": WORKER}, WORKER, refs=[seed["id"]])
        self.append("work", {"item": OTHER, "title": "Example", "kind": "wait", "rev": 2, "status": "blocked", "body": json.dumps({"kind": "outside_fact", "queue": "notices", "observation": "  "})}, WORKER, refs=[transition["id"]])
        with self.assertRaisesRegex(ConversionError, "malformed observation"):
            self.observe(OTHER)

    def test_invalid_utf8_observation_is_rejected_by_thread_replay(self):
        self.waiting(WAITER, outside_wait("notices", "\ud800"))
        with self.assertRaisesRegex(ConversionError, "malformed work wait"):
            self.observe()

    def test_unavailable_observation_query_fails_closed(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        self.notice("Release installed")
        def denied(request, *, actor=WORKER):
            if request["queue"] == "notices":
                raise ConversionError("boom")
            return self.query(request, actor=actor)
        with self.assertRaisesRegex(ConversionError, "boom"):
            observe_outside_fact(denied, WAITER, SCHEMA, DECLARATIONS)

    def test_no_delivery_side_effects(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        row = self.notice("Release installed")
        before = (self.store.delivered("notices", row["seq"], OPERATOR),
                  self.store.delivered("notices", row["seq"], WORKER),
                  self.store.delivered("work", 1, OPERATOR),
                  self.store.delivered("work", 1, WORKER))
        self.observe()
        after = (self.store.delivered("notices", row["seq"], OPERATOR),
                 self.store.delivered("notices", row["seq"], WORKER),
                 self.store.delivered("work", 1, OPERATOR),
                 self.store.delivered("work", 1, WORKER))
        self.assertEqual(after, before)


class RecurringOutsideFactLivenessTests(_OutsideFactCase):
    def test_second_wait_needs_authorized_lookups(self):
        self.waiting(WAITER, outside_wait("notices", "First fact"))
        first = self.notice("First fact")
        planned = build_outside_fact_resolution(
            self.query, WAITER, SCHEMA, DECLARATIONS,
            snapshot_lookup=self.snapshot_lookup, message_lookup=self.message_lookup)
        self.assertEqual(planned["refs"][1], first["id"])
        self.store.append("work", planned["body"], WORKER, refs=planned["refs"])
        thread = work_view.project_thread(
            self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)
        tail = thread["events"][-1][0]["id"]
        self.assertEqual(thread["item"]["rev"], 3)
        reblock = self.append(
            "work", {"item": WAITER, "title": "Example", "kind": "transition", **UNBOUND_DELIVERY,
                     "rev": 4, "status": "blocked", "holder": WORKER},
            WORKER, refs=[tail])
        self.append(
            "work", {"item": WAITER, "title": "Example", "kind": "wait",
                     "rev": 4, "status": "blocked",
                     "body": json.dumps(outside_wait("notices", "Second fact"))},
            WORKER, refs=[reblock["id"]])
        second = self.notice("Second fact")
        # Without the authorized lookups the prior resolution cannot replay.
        self.reads.clear()
        with self.assertRaisesRegex(ConversionError, "fact source is unavailable"):
            self.observe()
        self.reads.clear()
        due = self.observe(snapshot_lookup=self.snapshot_lookup,
                           message_lookup=self.message_lookup)
        self.assertEqual(due, {"status": "due", "reason": "single_due_match",
                              "candidate": second["id"]})
        self.assert_scopes(
            ("work", {"field": "body.item", "value": WAITER}),
            ("notices", {"field": "body.outside_fact_digest",
                         "value": outside_digest("Second fact")}),
        )

    def test_unavailable_message_lookup_refuses(self):
        self.waiting(WAITER, outside_wait("notices", "First fact"))
        first = self.notice("First fact")
        planned = build_outside_fact_resolution(
            self.query, WAITER, SCHEMA, DECLARATIONS,
            snapshot_lookup=self.snapshot_lookup, message_lookup=self.message_lookup)
        self.store.append("work", planned["body"], WORKER, refs=planned["refs"])
        thread = work_view.project_thread(
            self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)
        tail = thread["events"][-1][0]["id"]
        reblock = self.append(
            "work", {"item": WAITER, "title": "Example", "kind": "transition", **UNBOUND_DELIVERY,
                     "rev": 4, "status": "blocked", "holder": WORKER},
            WORKER, refs=[tail])
        self.append(
            "work", {"item": WAITER, "title": "Example", "kind": "wait",
                     "rev": 4, "status": "blocked",
                     "body": json.dumps(outside_wait("notices", "Second fact"))},
            WORKER, refs=[reblock["id"]])
        self.notice("Second fact")
        def missing(key):
            return None
        def failing(key):
            raise ConversionError("boom")
        for lookup in (None, missing, failing):
            with self.subTest(lookup=getattr(lookup, "__name__", None)):
                kwargs = {} if lookup is None else {"message_lookup": lookup}
                if lookup is None:
                    # snapshot alone cannot replay the prior outside-fact proof.
                    kwargs["snapshot_lookup"] = self.snapshot_lookup
                with self.assertRaises(ConversionError):
                    observe_outside_fact(self.query, WAITER, SCHEMA, DECLARATIONS,
                                         **kwargs)


class CliTests(unittest.TestCase):
    def test_parser_exposes_liveness_flag(self):
        args = work_view.parser().parse_args(["sample", "--item", WAITER, "--outside-fact-liveness"])
        self.assertTrue(args.outside_fact_liveness)
        self.assertEqual(args.item, WAITER)

    def test_cli_requires_item_and_rejects_combinations(self):
        self.assertEqual(work_view.main(["sample", "--outside-fact-liveness"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-liveness", "--catalog"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-liveness", "--outside-fact-resolution-plan"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-liveness", "--object-wait-resolution-plan"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-liveness", "--object-wait-liveness"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-liveness", "--pages", "2"]), 1)

    def test_cli_liveness_reports_due_without_writing(self):
        store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        seed = store.append("work", {"item": WAITER, "title": "Example", "kind": "item", "rev": 1, "status": "open"}, WORKER)
        transition = store.append("work", {"item": WAITER, "title": "Example", "kind": "transition", **UNBOUND_DELIVERY, "rev": 2, "status": "blocked", "holder": WORKER}, WORKER, refs=[seed["id"]])
        store.append("work", {"item": WAITER, "title": "Example", "kind": "wait", "rev": 2, "status": "blocked", "body": json.dumps(outside_wait("notices", "First fact"))}, WORKER, refs=[transition["id"]])
        first = store.append("notices", {"body": "First fact", "outside_fact_digest": outside_digest("First fact")}, "host")
        fake_project = type("FakeProject", (), {})()
        fake_project.config = type("Config", (), {"queues": DECLARATIONS})()
        fake_project.settings = {}
        fake_project.kernel_queues = store
        fake_project.snapshots = type("Snapshots", (), {"binding": staticmethod(lambda key: (_ for _ in ()).throw(AssertionError("unused")))})()
        def run_cli(extra):
            with patch("mizu.project.Project", return_value=fake_project), \
                 patch("mizu.config.load", return_value=object()), \
                 patch.object(work_view, "declaration", return_value=SCHEMA):
                buf = io.StringIO()
                with redirect_stdout(buf):
                    code = work_view.main(["sample", "--item", WAITER, *extra])
            return code, json.loads(buf.getvalue())
        code, output = run_cli(["--outside-fact-liveness"])
        self.assertEqual(code, 0)
        self.assertEqual(output["outside_fact_liveness"]["candidate"], first["id"])
        # Resolve the first wait, re-block on a second fact, and prove the CLI
        # still reports the second candidate with its authorized lookups.
        query = lambda request, *, actor=OPERATOR: query_queue(store, request["queue"], actor, query=request["query"], cursor=request.get("cursor"))
        message_lookup = lambda key: store.message(key, OPERATOR)
        planned = build_outside_fact_resolution(
            query, WAITER, SCHEMA, DECLARATIONS, message_lookup=message_lookup)
        store.append("work", planned["body"], WORKER, refs=planned["refs"])
        thread = work_view.project_thread(query, WAITER, SCHEMA, message_lookup=message_lookup)
        reblock = store.append("work", {"item": WAITER, "title": "Example", "kind": "transition", **UNBOUND_DELIVERY, "rev": 4, "status": "blocked", "holder": WORKER}, WORKER, refs=[thread["events"][-1][0]["id"]])
        store.append("work", {"item": WAITER, "title": "Example", "kind": "wait", "rev": 4, "status": "blocked", "body": json.dumps(outside_wait("notices", "Second fact"))}, WORKER, refs=[reblock["id"]])
        second = store.append("notices", {"body": "Second fact", "outside_fact_digest": outside_digest("Second fact")}, "host")
        code, output = run_cli(["--outside-fact-liveness"])
        self.assertEqual(code, 0)
        self.assertEqual(output["outside_fact_liveness"],
                         {"status": "due", "reason": "single_due_match", "candidate": second["id"]})


if __name__ == "__main__":
    unittest.main()
