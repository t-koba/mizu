"""Bounded no-write outside-fact resolution plans never append or resolve."""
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
    from work_outside_fact_resolutions import build_outside_fact_resolution
    from convert_work import ConversionError, WAIT_RESOLUTION_REASON, canonical
    from mizu.kernel import QueueStore, parse_queues
    from mizu.kernel.queue_query import query_queue

QUEUES = tomllib.loads((DEVELOPMENT / "queues.toml").read_text(encoding="utf-8"))["queues"]
SCHEMA = QUEUES["work"]["schema"]
DECLARATIONS = parse_queues(QUEUES)
WORKER = "role:worker"
OPERATOR = "operator"
WAITER = "wi_" + "f" * 32
OTHER = "wi_" + "0" * 32


def outside_wait(queue, observation):
    return {"kind": "outside_fact", "queue": queue, "observation": observation}


def outside_digest(observation):
    return hashlib.sha256(observation.encode("utf-8")).hexdigest()


class _OutsideFactResolutionCase(unittest.TestCase):
    def setUp(self):
        self.store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        self.reads = []

    def query(self, request, *, actor=OPERATOR):
        scope = request["query"].get("scope")
        self.reads.append((request["queue"], scope))
        return query_queue(self.store, request["queue"], actor,
                           query=request["query"], cursor=request.get("cursor"))

    def assert_scopes(self, work_reads=1, outside_reads=1):
        work = [r for r in self.reads if r[0] == "work"]
        outside = [r for r in self.reads if r[0] != "work"]
        self.assertEqual(len(work), work_reads)
        self.assertEqual(len(outside), outside_reads)
        self.reads.clear()

    def append(self, queue, body, author, **kwargs):
        return self.store.append(queue, body, author, **kwargs)

    def waiting(self, item, wait, *, status="blocked"):
        seed = self.append("work", {"item": item, "title": "Example", "kind": "item", "rev": 1, "status": "open"}, WORKER)
        transition = self.append("work", {"item": item, "title": "Example", "kind": "transition", "rev": 2, "status": status, "holder": WORKER}, WORKER, refs=[seed["id"]])
        self.append("work", {"item": item, "title": "Example", "kind": "wait", "rev": 2, "status": status, "body": json.dumps(wait)}, WORKER, refs=[transition["id"]])

    def notice(self, observation, *, author="host", with_digest=True, digest=None, **kwargs):
        body = {"body": observation}
        if with_digest:
            body["outside_fact_digest"] = digest if digest is not None else outside_digest(observation)
        return self.append("notices", body, author, **kwargs)

    def build(self, waiter=WAITER):
        return build_outside_fact_resolution(self.query, waiter, SCHEMA, DECLARATIONS)

    def message_lookup(self, key):
        return self.store.message(key, OPERATOR)


class PlanShapeTests(_OutsideFactResolutionCase):
    def test_due_notice_builds_canonical_open_transition_with_two_refs(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        candidate = self.notice("Release installed")
        wait_row = work_view.project_thread(self.query, WAITER, SCHEMA)["events"][-1][0]["id"]
        self.reads.clear()
        planned = self.build()
        body, refs = planned["body"], planned["refs"]
        self.assertEqual(set(planned), {"body", "refs"})
        self.assertEqual(refs, [wait_row, candidate["id"]])
        self.assertEqual(body["kind"], "transition")
        self.assertEqual((body["item"], body["rev"], body["status"]), (WAITER, 3, "open"))
        self.assertEqual((body["title"], body["holder"]), ("Example", WORKER))
        self.assertEqual(body["reason"], WAIT_RESOLUTION_REASON)
        self.assertNotIn("wait", body)
        bundle = json.loads(body["proof_bundle"])
        self.assertEqual(set(bundle), {"wait_rev", "wait_digest", "evidence"})
        self.assertEqual(bundle["wait_rev"], 2)
        self.assertEqual(bundle["wait_digest"], hashlib.sha256(canonical(outside_wait("notices", "Release installed"))).hexdigest())
        self.assertEqual(bundle["evidence"], {"queue": "notices", "message_id": candidate["id"]})
        self.assertEqual(canonical(bundle).decode(), body["proof_bundle"])
        self.assertEqual(hashlib.sha256(canonical(bundle)).hexdigest(), body["proof"])
        # Bounded exact-index reads only: one waiter thread and its digest query.
        work = [r for r in self.reads if r[0] == "work"]
        outside = [r for r in self.reads if r[0] == "notices"]
        self.assertEqual(len(work), 1)
        self.assertEqual(len(outside), 1)
        self.assertTrue(all(scope == {"field": "body.item", "value": WAITER} for _, scope in work))
        self.assertEqual(outside[0][1], {"field": "body.outside_fact_digest", "value": outside_digest("Release installed")})
        self.reads.clear()

    def test_plan_is_no_write_and_replay_validates_open(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        candidate = self.notice("Release installed")
        before_work = [self.store.delivered("work", seq, OPERATOR) for seq in (1, 2, 3)]
        before_notice = self.store.delivered("notices", candidate["seq"], OPERATOR)
        planned = self.build()
        self.reads.clear()
        view = work_view.project_thread(self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)["item"]
        self.assertEqual((view["status"], view["holder"]), ("blocked", WORKER))
        self.assertIn("wait", view)
        self.assertEqual([self.store.delivered("work", seq, OPERATOR) for seq in (1, 2, 3)], before_work)
        self.assertEqual(self.store.delivered("notices", candidate["seq"], OPERATOR), before_notice)
        # Applying the plan validates: open holder wait with bound wait_resolution.
        self.store.append("work", planned["body"], WORKER, refs=planned["refs"])
        after = work_view.project_thread(self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)["item"]
        self.assertEqual((after["status"], after["holder"]), ("open", WORKER))
        self.assertNotIn("wait", after)
        self.assertEqual(after["wait_resolution"]["wait_rev"], 2)
        self.assertEqual(after["wait_resolution"]["evidence"], {"queue": "notices", "message_id": candidate["id"]})
        # A second plan now refuses: the waiter is no longer blocked (replay without
        # a message lookup cannot validate the appended outside-fact proof, so any
        # fail-closed refusal is acceptable and still performs no write).
        self.reads.clear()
        with self.assertRaises(ConversionError):
            self.build()

    def test_scope_is_preserved(self):
        seed = self.append("work", {"item": WAITER, "title": "Example", "kind": "item", "rev": 1, "status": "open", "scope": "team-a"}, WORKER)
        transition = self.append("work", {"item": WAITER, "title": "Example", "kind": "transition", "rev": 2, "status": "blocked", "holder": WORKER, "scope": "team-a", "reason": "Wait"}, WORKER, refs=[seed["id"]])
        self.append("work", {"item": WAITER, "title": "Example", "kind": "wait", "rev": 2, "status": "blocked", "scope": "team-a", "body": json.dumps(outside_wait("notices", "Release installed"))}, WORKER, refs=[transition["id"]])
        candidate = self.notice("Release installed")
        planned = self.build()
        self.assertEqual(planned["body"]["scope"], "team-a")
        self.store.append("work", planned["body"], WORKER, refs=planned["refs"])
        after = work_view.project_thread(self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)["item"]
        self.assertEqual(after["scope"], "team-a")


class RefusalTests(_OutsideFactResolutionCase):
    def test_absent_nonblocked_holderless_and_nonoutside_waiters_refuse(self):
        self.waiting(OTHER, outside_wait("notices", "Release installed"), status="doing")
        self.notice("Release installed")
        with self.assertRaisesRegex(ConversionError, "thread absent"):
            self.build("wi_" + "d" * 32)
        with self.assertRaisesRegex(ConversionError, "not blocked"):
            self.build(OTHER)
        self.reads.clear()
        # A live blocked waiter without a holder cannot replay as a writable
        # worker thread; any fail-closed refusal (holder check or writer policy)
        # is acceptable and must not query the outside index.
        seed = self.append("work", {"item": WAITER, "title": "Example", "kind": "item", "rev": 1, "status": "open"}, "host")
        transition = self.append("work", {"item": WAITER, "title": "Example", "kind": "transition", "rev": 2, "status": "blocked"}, "host", refs=[seed["id"]])
        self.append("work", {"item": WAITER, "title": "Example", "kind": "wait", "rev": 2, "status": "blocked", "body": json.dumps(outside_wait("notices", "Release installed"))}, "host", refs=[transition["id"]])
        with self.assertRaises(ConversionError):
            self.build()
        self.reads.clear()
        self.waiting("wi_" + "1" * 32, {"kind": "code_change"})
        with self.assertRaisesRegex(ConversionError, "exact outside_fact"):
            self.build("wi_" + "1" * 32)

    def test_unknown_liveness_refuses_without_side_effects(self):
        cases = [
            ("no match", lambda: self.notice("Other text"), "no_live_match"),
            ("ambiguous", lambda: (self.notice("Release installed"), self.notice("Release installed")), "ambiguous"),
            ("removed", self._removed_candidate, "no_live_match"),
            ("delayed", lambda: self.notice("Release installed", deliver_at="2099-01-01T00:00:00+00:00"), "no_live_match"),
            ("missing digest", lambda: self.notice("Release installed", with_digest=False), "no_live_match"),
            ("body mismatch", lambda: self.append("notices", {"body": "Other text", "outside_fact_digest": outside_digest("Release installed")}, "host"), "no_live_match"),
            ("role authored", self._role_candidate, "no_live_match"),
            ("unsupported queue", None, "unsupported"),
        ]
        for name, setup, error in cases:
            with self.subTest(name=name):
                self.setUp()
                if name == "unsupported queue":
                    self.waiting(WAITER, outside_wait("questions", "Release installed"))
                    self.notice("Release installed")
                elif name == "role authored":
                    self.waiting(WAITER, outside_wait("proposals", "Ship it"))
                    setup()
                else:
                    self.waiting(WAITER, outside_wait("notices", "Release installed"))
                    setup()
                before = [self.store.delivered("work", seq, OPERATOR) for seq in (1, 2, 3)]
                with self.assertRaisesRegex(ConversionError, error):
                    self.build()
                self.assertEqual([self.store.delivered("work", seq, OPERATOR) for seq in (1, 2, 3)], before)
                view = work_view.project_thread(self.query, WAITER, SCHEMA)["item"]
                self.assertEqual(view["status"], "blocked")

    def _removed_candidate(self):
        live = self.notice("Release installed")
        real = self.query
        def with_tombstone(request, *, actor=OPERATOR):
            page = real(request, actor=actor)
            if request["queue"] == "notices":
                page = dict(page, rows=[dict(row, removed=True,
                                            **{"body.body": None, "body.outside_fact_digest": None}) if row["id"] == live["id"] else row
                                       for row in page["rows"]])
            return page
        self._query_override = with_tombstone
        orig = self.query
        self.query = with_tombstone
        self.addCleanup(setattr, self, "query", orig)

    def _role_candidate(self):
        # proposals allows role writes; only a role-authored row matches, so the
        # waiter has no live host/operator match.
        self.append("proposals", {"title": "Idea", "body": "Ship it", "outside_fact_digest": outside_digest("Ship it")}, "role:worker")

    def test_unsealed_archival_waiter_refuses_before_outside_read(self):
        from convert_work import legacy_chain_message_id as chain_message_id
        bodies = [
            {"kind": "item", "item": WAITER, "rev": 1, "status": "open", "title": "Example"},
            {"kind": "transition", "item": WAITER, "rev": 2, "status": "blocked", "title": "Example", "holder": WORKER, "reason": "Wait"},
            {"kind": "wait", "item": WAITER, "rev": 2, "status": "blocked", "title": "Example", "body": json.dumps(outside_wait("notices", "Release installed"))},
        ]
        events = []
        for body in bodies:
            links = [] if not events else [events[-1]["id"]]
            event_id = chain_message_id(WAITER, body["rev"], body["kind"])
            self.store.append("work", body, "host", refs=links, id=event_id)
            events.append({"id": event_id})
        self.notice("Release installed")
        with self.assertRaisesRegex(ConversionError, "unsealed archival|no complete seal"):
            self.build()
        # Only the waiter thread was read; the digest index was never queried.
        self.assertEqual([queue for queue, _ in self.reads], ["work"])

    def test_unavailable_outside_query_fails_closed(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        self.notice("Release installed")
        def denied(request, *, actor=OPERATOR):
            if request["queue"] == "notices":
                raise ConversionError("boom")
            return query_queue(self.store, request["queue"], actor,
                               query=request["query"], cursor=request.get("cursor"))
        with self.assertRaisesRegex(ConversionError, "boom"):
            build_outside_fact_resolution(denied, WAITER, SCHEMA, DECLARATIONS)


class CliTests(unittest.TestCase):
    def test_parser_exposes_resolution_plan_flag(self):
        args = work_view.parser().parse_args(["sample", "--item", WAITER, "--outside-fact-resolution-plan"])
        self.assertTrue(args.outside_fact_resolution_plan)
        self.assertEqual(args.item, WAITER)

    def test_cli_requires_item_and_rejects_combinations(self):
        self.assertEqual(work_view.main(["sample", "--outside-fact-resolution-plan"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-resolution-plan", "--catalog"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-resolution-plan", "--outside-fact-liveness"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-resolution-plan", "--object-wait-resolution-plan"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-resolution-plan", "--object-wait-liveness"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-resolution-plan", "--pages", "2"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER, "--outside-fact-liveness", "--outside-fact-resolution-plan"]), 1)

    def test_cli_success_reports_policy_and_plan_without_writing(self):
        store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        seed = store.append("work", {"item": WAITER, "title": "Example", "kind": "item", "rev": 1, "status": "open"}, WORKER)
        transition = store.append("work", {"item": WAITER, "title": "Example", "kind": "transition", "rev": 2, "status": "blocked", "holder": WORKER}, WORKER, refs=[seed["id"]])
        store.append("work", {"item": WAITER, "title": "Example", "kind": "wait", "rev": 2, "status": "blocked", "body": json.dumps(outside_wait("notices", "Release installed"))}, WORKER, refs=[transition["id"]])
        candidate = store.append("notices", {"body": "Release installed", "outside_fact_digest": outside_digest("Release installed")}, "host")
        fake_queues = DECLARATIONS
        fake_project = type("FakeProject", (), {})()
        fake_project.config = type("Config", (), {"queues": fake_queues})()
        fake_project.settings = {"work_item_wait_resolution": "manual"}
        fake_project.kernel_queues = store
        fake_project.snapshots = type("Snapshots", (), {"binding": staticmethod(lambda key: (_ for _ in ()).throw(AssertionError("unused")))})()
        with patch("mizu.project.Project", return_value=fake_project), \
             patch("mizu.config.load", return_value=object()), \
             patch.object(work_view, "declaration", return_value=SCHEMA):
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = work_view.main(["sample", "--item", WAITER, "--outside-fact-resolution-plan"])
        self.assertEqual(code, 0)
        output = json.loads(buf.getvalue())
        self.assertEqual(output["project"], "sample")
        self.assertEqual(output["work_item_wait_resolution"], "manual")
        plan = output["outside_fact_resolution_plan"]
        self.assertEqual(plan["refs"][1], candidate["id"])
        self.assertEqual(plan["body"]["reason"], "mizu:wait-resolution-v1")
        # No write: the waiter is still blocked.
        view = work_view.project_thread(
            lambda request, *, actor=OPERATOR: query_queue(store, request["queue"], actor,
                                                           query=request["query"], cursor=request.get("cursor")),
            WAITER, SCHEMA)["item"]
        self.assertEqual(view["status"], "blocked")


if __name__ == "__main__":
    unittest.main()
