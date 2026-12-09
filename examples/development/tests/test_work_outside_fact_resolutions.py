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
    from work_outside_fact_liveness import observe_outside_fact
    from work_outside_fact_resolutions import build_outside_fact_resolution
    from work_resolution_fixtures import append_sealed_waiter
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
        self.declarations = DECLARATIONS
        self.store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())),
                                self.declarations)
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

    def build(self, waiter=WAITER, **kwargs):
        return build_outside_fact_resolution(self.query, waiter, SCHEMA,
                                             self.declarations, **kwargs)

    def message_lookup(self, key):
        return self.store.message(key, OPERATOR)

    def snapshot_lookup(self, key):
        raise AssertionError("snapshot lookup unused for outside-fact")


class PlanShapeTests(_OutsideFactResolutionCase):
    def test_candidate_plan_requires_holder_read_grant(self):
        for readers, can_plan in (([OPERATOR], False),
                                  ([OPERATOR, WORKER], True)):
            with self.subTest(readers=readers):
                queues = {name: dict(spec) for name, spec in QUEUES.items()}
                queues["private_facts"] = {
                    "write": ["host"],
                    "read": readers,
                    "query_indexes": ["outside_fact_digest"],
                    "schema": {
                        "body": {"type": "string", "required": True},
                        "outside_fact_digest": {"type": "digest"},
                    },
                }
                self.declarations = parse_queues(queues)
                self.store = QueueStore(
                    Path(self.enterContext(tempfile.TemporaryDirectory())),
                    self.declarations)
                self.reads.clear()
                self.waiting(WAITER, outside_wait("private_facts", "Release installed"))
                candidate = self.append(
                    "private_facts",
                    {"body": "Release installed",
                     "outside_fact_digest": outside_digest("Release installed")},
                    "host")
                observed = observe_outside_fact(
                    self.query, WAITER, SCHEMA, self.declarations)
                self.assertEqual(
                    observed,
                    {"status": "due", "reason": "single_due_match",
                     "candidate": candidate["id"]})
                before = [self.store.delivered("work", seq, OPERATOR)
                          for seq in (1, 2, 3)]
                if can_plan:
                    planned = self.build()
                    self.assertEqual(planned["refs"][1], candidate["id"])
                else:
                    with self.assertRaisesRegex(
                            ConversionError, "candidate queue is not readable by holder"):
                        self.build()
                self.assertEqual(
                    [self.store.delivered("work", seq, OPERATOR)
                     for seq in (1, 2, 3)], before)
                view = work_view.project_thread(self.query, WAITER, SCHEMA)["item"]
                self.assertEqual(view["status"], "blocked")

    def test_directly_sealed_non_worker_holder_refuses_before_candidate_queue_read(self):
        append_sealed_waiter(self.store, WAITER,
                             outside_wait("notices", "Release installed"),
                             holder="role:auditor")
        self.notice("Release installed")
        self.reads.clear()

        with self.assertRaisesRegex(ConversionError, "holder to be role:worker"):
            self.build()
        self.assertEqual([queue for queue, _ in self.reads], ["work"])
        item = work_view.project_thread(self.query, WAITER, SCHEMA)["item"]
        self.assertEqual((item["status"], item["holder"]), ("blocked", "role:auditor"))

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
        # Applying the plan opens the held waiter; its writer is not self-woken.
        wake = self.store.root / "wake" / "worker"
        wake.unlink(missing_ok=True)
        self.assertFalse(wake.exists())
        resolution = self.store.append("work", planned["body"], WORKER, refs=planned["refs"])
        self.assertIsNone(resolution["deliver_at"])
        self.assertFalse(wake.exists())
        after = work_view.project_thread(self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)["item"]
        self.assertEqual((after["status"], after["holder"]), ("open", WORKER))
        self.assertNotIn("wait", after)
        self.assertEqual(after["wait_resolution"]["wait_rev"], 2)
        self.assertEqual(after["wait_resolution"]["evidence"], {"queue": "notices", "message_id": candidate["id"]})
        # A second plan now refuses: the waiter is no longer blocked. With the
        # authorized lookup the replay validates the prior resolution and reports
        # not blocked; without it the replay fails closed as unavailable. Either
        # way no write occurs.
        self.reads.clear()
        with self.assertRaisesRegex(ConversionError, "not blocked"):
            self.build(message_lookup=self.message_lookup,
                       snapshot_lookup=self.snapshot_lookup)
        self.reads.clear()
        with self.assertRaisesRegex(ConversionError, "fact source is unavailable"):
            self.build()

    def test_replay_rejects_reversed_wait_and_candidate_refs(self):
        self.waiting(WAITER, outside_wait("notices", "Release installed"))
        candidate = self.notice("Release installed")
        planned = self.build()
        self.assertEqual(planned["refs"][1], candidate["id"])

        self.store.append("work", planned["body"], WORKER,
                          refs=list(reversed(planned["refs"])))
        with self.assertRaisesRegex(
                ConversionError, "outside-fact resolution lacks its matching message reference"):
            work_view.project_thread(
                self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)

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


class RecurringOutsideFactResolutionTests(_OutsideFactResolutionCase):
    def test_recurring_outside_fact_plans_and_applies_twice(self):
        self.waiting(WAITER, outside_wait("notices", "First fact"))
        first = self.notice("First fact")
        due_first = observe_outside_fact(
            self.query, WAITER, SCHEMA, DECLARATIONS,
            snapshot_lookup=self.snapshot_lookup, message_lookup=self.message_lookup)
        self.assertEqual(due_first, {"status": "due", "reason": "single_due_match",
                                     "candidate": first["id"]})
        self.reads.clear()
        planned_first = self.build(snapshot_lookup=self.snapshot_lookup,
                                   message_lookup=self.message_lookup)
        self.assertEqual(planned_first["refs"][1], first["id"])
        self.assertEqual((planned_first["body"]["rev"], planned_first["body"]["status"]), (3, "open"))
        self.assertEqual(planned_first["body"]["holder"], WORKER)
        self.store.append("work", planned_first["body"], WORKER, refs=planned_first["refs"])
        after_first = work_view.project_thread(
            self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)["item"]
        self.assertEqual((after_first["status"], after_first["rev"], after_first["holder"]), ("open", 3, WORKER))
        self.assertNotIn("wait", after_first)
        self.assertEqual(after_first["wait_resolution"]["wait_rev"], 2)
        self.assertEqual(after_first["wait_resolution"]["evidence"],
                         {"queue": "notices", "message_id": first["id"]})
        thread = work_view.project_thread(
            self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)
        tail = thread["events"][-1][0]["id"]
        reblock = self.append(
            "work", {"item": WAITER, "title": "Example", "kind": "transition",
                     "rev": 4, "status": "blocked", "holder": WORKER},
            WORKER, refs=[tail])
        self.append(
            "work", {"item": WAITER, "title": "Example", "kind": "wait",
                     "rev": 4, "status": "blocked",
                     "body": json.dumps(outside_wait("notices", "Second fact"))},
            WORKER, refs=[reblock["id"]])
        second = self.notice("Second fact")
        # Without the authorized lookups the prior resolution cannot replay.
        with self.assertRaisesRegex(ConversionError, "fact source is unavailable"):
            self.build()
        with self.assertRaisesRegex(ConversionError, "fact source is unavailable"):
            observe_outside_fact(self.query, WAITER, SCHEMA, DECLARATIONS)
        self.reads.clear()
        due_second = observe_outside_fact(
            self.query, WAITER, SCHEMA, DECLARATIONS,
            snapshot_lookup=self.snapshot_lookup, message_lookup=self.message_lookup)
        self.assertEqual(due_second, {"status": "due", "reason": "single_due_match",
                                      "candidate": second["id"]})
        planned_second = self.build(snapshot_lookup=self.snapshot_lookup,
                                    message_lookup=self.message_lookup)
        wait_row = work_view.project_thread(
            self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)["events"][-1][0]["id"]
        self.assertEqual(planned_second["refs"], [wait_row, second["id"]])
        self.assertEqual((planned_second["body"]["rev"], planned_second["body"]["status"]), (5, "open"))
        self.assertEqual(planned_second["body"]["holder"], WORKER)
        self.assertEqual(planned_second["body"]["reason"], WAIT_RESOLUTION_REASON)
        bundle = json.loads(planned_second["body"]["proof_bundle"])
        self.assertEqual(bundle["wait_rev"], 4)
        self.assertEqual(bundle["evidence"], {"queue": "notices", "message_id": second["id"]})
        self.store.append("work", planned_second["body"], WORKER, refs=planned_second["refs"])
        after_second = work_view.project_thread(
            self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)["item"]
        self.assertEqual((after_second["status"], after_second["rev"], after_second["holder"]), ("open", 5, WORKER))
        self.assertNotIn("wait", after_second)
        self.assertEqual(after_second["wait_resolution"]["wait_rev"], 4)
        self.assertEqual(after_second["wait_resolution"]["evidence"],
                         {"queue": "notices", "message_id": second["id"]})
        # Replay without the authorized lookup still fails closed once proofs exist.
        with self.assertRaisesRegex(ConversionError, "fact source is unavailable"):
            work_view.project_thread(self.query, WAITER, SCHEMA)

    def test_unavailable_message_lookup_refuses_after_first_resolution(self):
        self.waiting(WAITER, outside_wait("notices", "First fact"))
        first = self.notice("First fact")
        planned = self.build(snapshot_lookup=self.snapshot_lookup,
                             message_lookup=self.message_lookup)
        self.assertEqual(planned["refs"][1], first["id"])
        self.store.append("work", planned["body"], WORKER, refs=planned["refs"])
        thread = work_view.project_thread(
            self.query, WAITER, SCHEMA, message_lookup=self.message_lookup)
        tail = thread["events"][-1][0]["id"]
        reblock = self.append(
            "work", {"item": WAITER, "title": "Example", "kind": "transition",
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
                    kwargs["snapshot_lookup"] = self.snapshot_lookup
                with self.assertRaises(ConversionError):
                    build_outside_fact_resolution(self.query, WAITER, SCHEMA, DECLARATIONS, **kwargs)
                with self.assertRaises(ConversionError):
                    observe_outside_fact(self.query, WAITER, SCHEMA, DECLARATIONS, **kwargs)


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

    def test_cli_recurring_plan_uses_authorized_lookups(self):
        store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        seed = store.append("work", {"item": WAITER, "title": "Example", "kind": "item", "rev": 1, "status": "open"}, WORKER)
        transition = store.append("work", {"item": WAITER, "title": "Example", "kind": "transition", "rev": 2, "status": "blocked", "holder": WORKER}, WORKER, refs=[seed["id"]])
        store.append("work", {"item": WAITER, "title": "Example", "kind": "wait", "rev": 2, "status": "blocked", "body": json.dumps(outside_wait("notices", "First fact"))}, WORKER, refs=[transition["id"]])
        first = store.append("notices", {"body": "First fact", "outside_fact_digest": outside_digest("First fact")}, "host")
        fake_project = type("FakeProject", (), {})()
        fake_project.config = type("Config", (), {"queues": DECLARATIONS})()
        fake_project.settings = {"work_item_wait_resolution": "manual"}
        fake_project.kernel_queues = store
        fake_project.snapshots = type("Snapshots", (), {"binding": staticmethod(lambda key: (_ for _ in ()).throw(AssertionError("unused")))})()
        def run_plan():
            with patch("mizu.project.Project", return_value=fake_project), \
                 patch("mizu.config.load", return_value=object()), \
                 patch.object(work_view, "declaration", return_value=SCHEMA):
                buf = io.StringIO()
                with redirect_stdout(buf):
                    code = work_view.main(["sample", "--item", WAITER, "--outside-fact-resolution-plan"])
            self.assertEqual(code, 0)
            return json.loads(buf.getvalue())["outside_fact_resolution_plan"]
        planned_first = run_plan()
        self.assertEqual(planned_first["refs"][1], first["id"])
        store.append("work", planned_first["body"], WORKER, refs=planned_first["refs"])
        query = lambda request, *, actor=OPERATOR: query_queue(store, request["queue"], actor, query=request["query"], cursor=request.get("cursor"))
        message_lookup = lambda key: store.message(key, OPERATOR)
        thread = work_view.project_thread(query, WAITER, SCHEMA, message_lookup=message_lookup)
        reblock = store.append("work", {"item": WAITER, "title": "Example", "kind": "transition", "rev": 4, "status": "blocked", "holder": WORKER}, WORKER, refs=[thread["events"][-1][0]["id"]])
        store.append("work", {"item": WAITER, "title": "Example", "kind": "wait", "rev": 4, "status": "blocked", "body": json.dumps(outside_wait("notices", "Second fact"))}, WORKER, refs=[reblock["id"]])
        second = store.append("notices", {"body": "Second fact", "outside_fact_digest": outside_digest("Second fact")}, "host")
        # The CLI must replay the prior resolution via its authorized lookups.
        planned_second = run_plan()
        self.assertEqual(planned_second["refs"][1], second["id"])
        self.assertEqual((planned_second["body"]["rev"], planned_second["body"]["status"]), (5, "open"))
        store.append("work", planned_second["body"], WORKER, refs=planned_second["refs"])
        after = work_view.project_thread(query, WAITER, SCHEMA, message_lookup=message_lookup)["item"]
        self.assertEqual((after["status"], after["rev"]), ("open", 5))
        self.assertEqual(after["wait_resolution"]["evidence"], {"queue": "notices", "message_id": second["id"]})


if __name__ == "__main__":
    unittest.main()
