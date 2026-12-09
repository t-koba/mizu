"""Bounded no-write code-change resolution plans never append or resolve."""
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
    from work_code_change_resolutions import build_code_change_resolution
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
CURRENT_ID = "c" * 64
OTHER_ID = "d" * 64
DIGEST_OLD = "b" * 64
DIGEST_NEW = "a" * 64


def code_change_wait(digest=DIGEST_OLD, smoke_refs=None):
    wait = {"kind": "code_change", "digest": digest}
    if smoke_refs is not None:
        wait["smoke_refs"] = smoke_refs
    return wait


class _CodeChangeResolutionCase(unittest.TestCase):
    def setUp(self):
        self.store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())),
                                DECLARATIONS)
        self.reads = []

    def query(self, request, *, actor=OPERATOR):
        scope = request["query"].get("scope")
        self.reads.append((request["queue"], scope))
        return query_queue(self.store, request["queue"], actor,
                           query=request["query"], cursor=request.get("cursor"))

    def append(self, queue, body, author, **kwargs):
        return self.store.append(queue, body, author, **kwargs)

    def waiting(self, item, wait, *, status="blocked", holder=WORKER, scope=None):
        seed_body = {"item": item, "title": "Example", "kind": "item", "rev": 1, "status": "open"}
        if scope is not None:
            seed_body["scope"] = scope
        seed = self.append("work", seed_body, WORKER)
        transition_body = {"item": item, "title": "Example", "kind": "transition",
                           "rev": 2, "status": status, "holder": holder}
        if scope is not None:
            transition_body["scope"] = scope
        transition = self.append("work", transition_body, WORKER, refs=[seed["id"]])
        wait_body = {"item": item, "title": "Example", "kind": "wait",
                     "rev": 2, "status": status, "body": json.dumps(wait)}
        if scope is not None:
            wait_body["scope"] = scope
        self.append("work", wait_body, WORKER, refs=[transition["id"]])

    def build(self, waiter=WAITER, current=CURRENT_ID, **kwargs):
        return build_code_change_resolution(self.query, waiter, SCHEMA, current, **kwargs)

    def binding(self, snapshot_id=CURRENT_ID, digest=DIGEST_NEW):
        return {"id": snapshot_id, "code_digest": digest}

    def snapshot_lookup(self, mapping):
        def lookup(key):
            value = mapping.get(key)
            if isinstance(value, Exception):
                raise value
            return value
        return lookup


class PlanShapeTests(_CodeChangeResolutionCase):
    def test_due_builds_canonical_open_transition_with_single_ref(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD))
        wait_row = work_view.project_thread(self.query, WAITER, SCHEMA)["events"][-1][0]["id"]
        self.reads.clear()
        lookup = self.snapshot_lookup({CURRENT_ID: self.binding()})
        planned = self.build(snapshot_lookup=lookup)
        body, refs = planned["body"], planned["refs"]
        self.assertEqual(set(planned), {"body", "refs"})
        self.assertEqual(refs, [wait_row])
        self.assertEqual(len(refs), 1)
        self.assertEqual(body["kind"], "transition")
        self.assertEqual((body["item"], body["rev"], body["status"]), (WAITER, 3, "open"))
        self.assertEqual((body["title"], body["holder"]), ("Example", WORKER))
        self.assertEqual(body["reason"], WAIT_RESOLUTION_REASON)
        self.assertNotIn("wait", body)
        bundle = json.loads(body["proof_bundle"])
        self.assertEqual(set(bundle), {"wait_rev", "wait_digest", "evidence"})
        self.assertEqual(bundle["wait_rev"], 2)
        self.assertEqual(bundle["wait_digest"],
                         hashlib.sha256(canonical(code_change_wait(DIGEST_OLD))).hexdigest())
        self.assertEqual(bundle["evidence"], {"snapshot_id": CURRENT_ID, "code_digest": DIGEST_NEW})
        self.assertEqual(canonical(bundle).decode(), body["proof_bundle"])
        self.assertEqual(hashlib.sha256(canonical(bundle)).hexdigest(), body["proof"])
        # Bounded exact-index read only: one waiter thread, no other queue reads.
        self.assertEqual(len(self.reads), 1)
        self.assertEqual(self.reads[0][0], "work")
        self.assertEqual(self.reads[0][1], {"field": "body.item", "value": WAITER})
        self.reads.clear()

    def test_optional_smoke_refs_are_validated_and_bound(self):
        refs = ["e" * 32]
        wait = code_change_wait(DIGEST_OLD, smoke_refs=refs)
        self.waiting(WAITER, wait)
        planned = self.build(snapshot_lookup=self.snapshot_lookup({CURRENT_ID: self.binding()}))
        bundle = json.loads(planned["body"]["proof_bundle"])
        self.assertEqual(bundle["wait_digest"], hashlib.sha256(canonical(wait)).hexdigest())

    def test_plan_preserves_scope(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD), scope="team-a")
        lookup = self.snapshot_lookup({CURRENT_ID: self.binding()})
        planned = self.build(snapshot_lookup=lookup)
        self.assertEqual(planned["body"].get("scope"), "team-a")

    def test_plan_is_no_write_and_replay_validates_open(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD))
        lookup = self.snapshot_lookup({CURRENT_ID: self.binding()})
        before = [self.store.delivered("work", seq, OPERATOR) for seq in (1, 2, 3)]
        before_tree = sorted(str(p.relative_to(self.store.root)) for p in self.store.root.rglob("*") if p.is_file())
        planned = self.build(snapshot_lookup=lookup)
        self.assertEqual([self.store.delivered("work", seq, OPERATOR) for seq in (1, 2, 3)], before)
        after_tree = sorted(str(p.relative_to(self.store.root)) for p in self.store.root.rglob("*") if p.is_file())
        self.assertEqual(after_tree, before_tree)
        view = work_view.project_thread(self.query, WAITER, SCHEMA)["item"]
        self.assertEqual(view["status"], "blocked")
        self.assertIn("wait", view)
        # Appending the plan replays to open with the bound evidence.
        self.store.append("work", planned["body"], WORKER, refs=planned["refs"])
        after = work_view.project_thread(
            self.query, WAITER, SCHEMA, snapshot_lookup=lookup)["item"]
        self.assertEqual((after["status"], after["rev"], after["holder"]), ("open", 3, WORKER))
        self.assertNotIn("wait", after)
        self.assertEqual(after["wait_resolution"]["wait_rev"], 2)
        self.assertEqual(after["wait_resolution"]["evidence"],
                         {"snapshot_id": CURRENT_ID, "code_digest": DIGEST_NEW})

    def test_equal_digest_is_pending_and_refuses(self):
        self.waiting(WAITER, code_change_wait(DIGEST_NEW))
        lookup = self.snapshot_lookup({CURRENT_ID: self.binding(digest=DIGEST_NEW)})
        with self.assertRaisesRegex(ConversionError, "no new code"):
            self.build(snapshot_lookup=lookup)
        view = work_view.project_thread(self.query, WAITER, SCHEMA)["item"]
        self.assertEqual(view["status"], "blocked")

    def test_second_resolution_refuses_after_append(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD))
        lookup = self.snapshot_lookup({CURRENT_ID: self.binding()})
        planned = self.build(snapshot_lookup=lookup)
        self.store.append("work", planned["body"], WORKER, refs=planned["refs"])
        self.reads.clear()
        with self.assertRaisesRegex(ConversionError, "not blocked"):
            self.build(snapshot_lookup=lookup)

    def test_prior_resolution_replay_needs_authorized_lookup(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD))
        first_lookup = self.snapshot_lookup({CURRENT_ID: self.binding(digest=DIGEST_NEW)})
        planned = self.build(snapshot_lookup=first_lookup)
        self.store.append("work", planned["body"], WORKER, refs=planned["refs"])
        thread = work_view.project_thread(self.query, WAITER, SCHEMA, snapshot_lookup=first_lookup)
        tail = thread["events"][-1][0]["id"]
        reblock = self.append("work", {"item": WAITER, "title": "Example", "kind": "transition",
                                       "rev": 4, "status": "blocked", "holder": WORKER},
                              WORKER, refs=[tail])
        self.append("work", {"item": WAITER, "title": "Example", "kind": "wait",
                             "rev": 4, "status": "blocked",
                             "body": json.dumps(code_change_wait(DIGEST_NEW))},
                    WORKER, refs=[reblock["id"]])
        second_id = "e" * 64
        second_lookup = self.snapshot_lookup({second_id: {"id": second_id, "code_digest": "f" * 64},
                                              CURRENT_ID: self.binding(digest=DIGEST_NEW)})
        # Without the authorized snapshot lookup the prior resolution cannot replay.
        with self.assertRaises(ConversionError):
            self.build(current=second_id)
        with self.assertRaises(ConversionError):
            self.build(current=second_id, snapshot_lookup=lambda key: None)
        planned_second = self.build(current=second_id, snapshot_lookup=second_lookup,
                                    message_lookup=lambda key: None)
        self.assertEqual(planned_second["body"]["rev"], 5)
        self.assertEqual(planned_second["body"]["holder"], WORKER)
        self.assertEqual(planned_second["refs"], [
            work_view.project_thread(self.query, WAITER, SCHEMA,
                                     snapshot_lookup=second_lookup)["events"][-1][0]["id"]])
        self.store.append("work", planned_second["body"], WORKER, refs=planned_second["refs"])
        after = work_view.project_thread(self.query, WAITER, SCHEMA,
                                         snapshot_lookup=second_lookup)["item"]
        self.assertEqual((after["status"], after["rev"]), ("open", 5))


class InvalidBindingTests(_CodeChangeResolutionCase):
    def test_invalid_current_snapshot_ids_refuse_without_lookup(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD))
        calls = []
        def lookup(key):
            calls.append(key)
            return self.binding()
        for bad in (None, "", "bad", "G" * 64, "c" * 63, "c" * 65, 123, b"c" * 64):
            with self.subTest(bad=bad):
                calls.clear()
                with self.assertRaisesRegex(ConversionError, "exact current snapshot"):
                    self.build(current=bad, snapshot_lookup=lookup)
                self.assertEqual(calls, [])

    def test_missing_lookup_refuses(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD))
        with self.assertRaisesRegex(ConversionError, "fact source is unavailable"):
            self.build(snapshot_lookup=None)

    def test_unavailable_lookup_refuses(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD))
        def failing(key):
            raise RuntimeError("unavailable")
        with self.assertRaisesRegex(ConversionError, "fact source is unavailable"):
            self.build(snapshot_lookup=failing)

    def test_absent_binding_refuses(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD))
        with self.assertRaisesRegex(ConversionError, "fact is missing"):
            self.build(snapshot_lookup=lambda key: None)

    def test_mismatched_binding_id_refuses(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD))
        lookup = self.snapshot_lookup({CURRENT_ID: {"id": OTHER_ID, "code_digest": DIGEST_NEW}})
        with self.assertRaisesRegex(ConversionError, "binding mismatch"):
            self.build(snapshot_lookup=lookup)

    def test_invalid_binding_digest_refuses(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD))
        for bad_digest in ("bad", "G" * 64, "a" * 63, 123, None):
            with self.subTest(bad_digest=bad_digest):
                lookup = self.snapshot_lookup(
                    {CURRENT_ID: {"id": CURRENT_ID, "code_digest": bad_digest}})
                with self.assertRaisesRegex(ConversionError, "binding mismatch"):
                    self.build(snapshot_lookup=lookup)

    def test_invalid_smoke_refs_refuse_before_snapshot_binding(self):
        self.waiting(WAITER, code_change_wait(DIGEST_OLD, smoke_refs=["invalid"]))
        calls = []
        def lookup(key):
            calls.append(key)
            return self.binding()
        with self.assertRaisesRegex(ConversionError, "smoke_refs"):
            self.build(snapshot_lookup=lookup)
        self.assertEqual(calls, [])

    def test_malformed_waits_refuse_before_snapshot_binding(self):
        calls = []
        def lookup(key):
            calls.append(key)
            return self.binding()
        bad_waits = [
            {"kind": "code_change"},
            {"kind": "code_change", "digest": "bad"},
            {"kind": "code_change", "digest": "G" * 64},
            {"kind": "code_change", "digest": 123},
            {"kind": "code_change", "digest": DIGEST_OLD, "extra": 1},
            {"kind": "outside_fact", "queue": "notices", "observation": "x"},
            {"kind": "object_resolved", "subject": {"type": "work_item", "id": OTHER}},
        ]
        for bad in bad_waits:
            with self.subTest(bad=bad):
                store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())),
                                   DECLARATIONS)
                old_store, old_reads = self.store, self.reads
                self.store, self.reads = store, []
                try:
                    self.waiting(WAITER, bad)
                    calls.clear()
                    with self.assertRaisesRegex(ConversionError, "exact code_change wait"):
                        self.build(snapshot_lookup=lookup)
                    self.assertEqual(calls, [])
                finally:
                    self.store, self.reads = old_store, old_reads


class WaiterValidationTests(_CodeChangeResolutionCase):
    def test_absent_waiter_refuses(self):
        lookup = self.snapshot_lookup({CURRENT_ID: self.binding()})
        with self.assertRaisesRegex(ConversionError, "waiter thread absent"):
            self.build(waiter="wi_" + "d" * 32, snapshot_lookup=lookup)

    def test_nonblocked_and_unheld_waiters_refuse(self):
        self.waiting(OTHER, code_change_wait(DIGEST_OLD), status="doing")
        lookup = self.snapshot_lookup({CURRENT_ID: self.binding()})
        with self.assertRaisesRegex(ConversionError, "not blocked"):
            self.build(waiter=OTHER, snapshot_lookup=lookup)
        # A live blocked waiter without a holder cannot replay as a writable
        # worker thread; any fail-closed refusal (holder check or writer policy)
        # is acceptable.
        seed = self.append("work", {"item": WAITER, "title": "Example", "kind": "item",
                                    "rev": 1, "status": "open"}, "host")
        transition = self.append("work", {"item": WAITER, "title": "Example", "kind": "transition",
                                          "rev": 2, "status": "blocked"}, "host", refs=[seed["id"]])
        self.append("work", {"item": WAITER, "title": "Example", "kind": "wait",
                             "rev": 2, "status": "blocked",
                             "body": json.dumps(code_change_wait(DIGEST_OLD))},
                    "host", refs=[transition["id"]])
        with self.assertRaises(ConversionError):
            self.build(snapshot_lookup=lookup)

    def test_directly_sealed_non_worker_holder_refuses_before_snapshot_lookup(self):
        append_sealed_waiter(self.store, WAITER, code_change_wait(DIGEST_OLD),
                             holder="role:auditor")
        calls = []

        def lookup(key):
            calls.append(key)
            return self.binding()

        with self.assertRaisesRegex(ConversionError, "holder to be role:worker"):
            self.build(snapshot_lookup=lookup)
        self.assertEqual(calls, [])
        self.assertEqual([queue for queue, _ in self.reads], ["work"])
        item = work_view.project_thread(self.query, WAITER, SCHEMA)["item"]
        self.assertEqual((item["status"], item["holder"]), ("blocked", "role:auditor"))

    def test_non_code_change_wait_refuses(self):
        self.waiting(WAITER, {"kind": "deadline", "at": "2030-01-01T00:00:00+00:00"})
        lookup = self.snapshot_lookup({CURRENT_ID: self.binding()})
        with self.assertRaisesRegex(ConversionError, "exact code_change wait"):
            self.build(snapshot_lookup=lookup)

    def test_unsealed_archival_waiter_refuses(self):
        import convert_work
        bodies = [
            {"kind": "item", "item": WAITER, "rev": 1, "status": "open", "title": "Example"},
            {"kind": "transition", "item": WAITER, "rev": 2, "status": "blocked",
             "title": "Example", "holder": WORKER, "reason": "Wait"},
            {"kind": "wait", "item": WAITER, "rev": 2, "status": "blocked",
             "title": "Example", "body": json.dumps(code_change_wait(DIGEST_OLD))},
        ]
        events = []
        for body in bodies:
            links = [] if not events else [events[-1]["id"]]
            event_id = convert_work.legacy_chain_message_id(body["item"], body["rev"], body["kind"])
            self.store.append("work", body, "host", refs=links, id=event_id)
            events.append({"id": event_id})
        lookup = self.snapshot_lookup({CURRENT_ID: self.binding()})
        with self.assertRaisesRegex(ConversionError, "unsealed archival work view"):
            self.build(snapshot_lookup=lookup)


class CliTests(unittest.TestCase):
    def test_parser_exposes_resolution_plan_flags(self):
        args = work_view.parser().parse_args(
            ["sample", "--item", WAITER, "--code-change-resolution-plan",
             "--current-snapshot", CURRENT_ID])
        self.assertTrue(args.code_change_resolution_plan)
        self.assertEqual(args.item, WAITER)
        self.assertEqual(args.current_snapshot, CURRENT_ID)

    def test_cli_requires_item_snapshot_and_rejects_combinations(self):
        CURRENT = CURRENT_ID
        self.assertEqual(work_view.main(["sample", "--code-change-resolution-plan",
                                         "--current-snapshot", CURRENT]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER,
                                         "--code-change-resolution-plan"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER,
                                         "--code-change-resolution-plan",
                                         "--current-snapshot", CURRENT, "--catalog"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER,
                                         "--code-change-resolution-plan",
                                         "--current-snapshot", CURRENT,
                                         "--object-wait-resolution-plan"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER,
                                         "--code-change-resolution-plan",
                                         "--current-snapshot", CURRENT,
                                         "--outside-fact-resolution-plan"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER,
                                         "--code-change-resolution-plan",
                                         "--current-snapshot", CURRENT,
                                         "--object-wait-liveness"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER,
                                         "--code-change-resolution-plan",
                                         "--current-snapshot", CURRENT,
                                         "--outside-fact-liveness"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER,
                                         "--code-change-resolution-plan",
                                         "--current-snapshot", CURRENT,
                                         "--wait-results"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER,
                                         "--code-change-resolution-plan",
                                         "--current-snapshot", CURRENT,
                                         "--pages", "2"]), 1)
        self.assertEqual(work_view.main(["sample", "--item", WAITER,
                                         "--current-snapshot", CURRENT]), 1)

    def test_cli_success_reports_policy_and_plan_without_writing(self):
        store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        seed = store.append("work", {"item": WAITER, "title": "Example", "kind": "item",
                                     "rev": 1, "status": "open"}, WORKER)
        transition = store.append("work", {"item": WAITER, "title": "Example", "kind": "transition",
                                           "rev": 2, "status": "blocked", "holder": WORKER},
                                  WORKER, refs=[seed["id"]])
        store.append("work", {"item": WAITER, "title": "Example", "kind": "wait",
                              "rev": 2, "status": "blocked",
                              "body": json.dumps(code_change_wait(DIGEST_OLD))},
                     WORKER, refs=[transition["id"]])
        fake_queues = DECLARATIONS
        fake_project = type("FakeProject", (), {})()
        fake_project.config = type("Config", (), {"queues": fake_queues})()
        fake_project.settings = {"work_item_wait_resolution": "manual"}
        fake_project.kernel_queues = store
        fake_project.snapshots = type("Snapshots", (), {
            "get": staticmethod(lambda: {"id": CURRENT_ID}),
            "binding": staticmethod(
                lambda key: {"id": CURRENT_ID, "code_digest": DIGEST_NEW} if key == CURRENT_ID else None),
        })()
        with patch("mizu.project.Project", return_value=fake_project), \
             patch("mizu.config.load", return_value=object()), \
             patch.object(work_view, "declaration", return_value=SCHEMA):
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = work_view.main(["sample", "--item", WAITER,
                                       "--code-change-resolution-plan",
                                       "--current-snapshot", CURRENT_ID])
        self.assertEqual(code, 0)
        output = json.loads(buf.getvalue())
        self.assertEqual(output["project"], "sample")
        self.assertEqual(output["work_item_wait_resolution"], "manual")
        plan = output["code_change_resolution_plan"]
        self.assertEqual(plan["body"]["reason"], "mizu:wait-resolution-v1")
        self.assertEqual(plan["body"]["holder"], WORKER)
        self.assertEqual(plan["body"]["status"], "open")
        self.assertEqual(plan["body"]["rev"], 3)
        bundle = json.loads(plan["body"]["proof_bundle"])
        self.assertEqual(bundle["evidence"], {"snapshot_id": CURRENT_ID, "code_digest": DIGEST_NEW})
        self.assertEqual(len(plan["refs"]), 1)
        # No write: the waiter is still blocked.
        view = work_view.project_thread(
            lambda request, **kwargs: query_queue(store, request["queue"], OPERATOR,
                                                  query=request["query"], cursor=request.get("cursor")),
            WAITER, SCHEMA)["item"]
        self.assertEqual(view["status"], "blocked")

    def test_cli_rejects_snapshot_id_that_is_not_current(self):
        fake_project = type("FakeProject", (), {})()
        fake_project.config = type("Config", (), {"queues": DECLARATIONS})()
        fake_project.settings = {"work_item_wait_resolution": "reopen"}
        fake_project.kernel_queues = None
        fake_project.snapshots = type("Snapshots", (), {
            "get": staticmethod(lambda: {"id": OTHER_ID}),
            "binding": staticmethod(
                lambda key: {"id": CURRENT_ID, "code_digest": DIGEST_NEW}),
        })()
        with patch("mizu.project.Project", return_value=fake_project), \
             patch("mizu.config.load", return_value=object()), \
             patch.object(work_view, "declaration", return_value=SCHEMA):
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = work_view.main(["sample", "--item", WAITER,
                                       "--code-change-resolution-plan",
                                       "--current-snapshot", CURRENT_ID])
        self.assertEqual(code, 1)
        self.assertEqual(buf.getvalue(), "")

    def test_cli_equal_digest_refuses(self):
        store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        seed = store.append("work", {"item": WAITER, "title": "Example", "kind": "item",
                                     "rev": 1, "status": "open"}, WORKER)
        transition = store.append("work", {"item": WAITER, "title": "Example", "kind": "transition",
                                           "rev": 2, "status": "blocked", "holder": WORKER},
                                  WORKER, refs=[seed["id"]])
        store.append("work", {"item": WAITER, "title": "Example", "kind": "wait",
                              "rev": 2, "status": "blocked",
                              "body": json.dumps(code_change_wait(DIGEST_NEW))},
                     WORKER, refs=[transition["id"]])
        fake_project = type("FakeProject", (), {})()
        fake_project.config = type("Config", (), {"queues": DECLARATIONS})()
        fake_project.settings = {}
        fake_project.kernel_queues = store
        fake_project.snapshots = type("Snapshots", (), {
            "get": staticmethod(lambda: {"id": CURRENT_ID}),
            "binding": staticmethod(
                lambda key: {"id": CURRENT_ID, "code_digest": DIGEST_NEW}),
        })()
        with patch("mizu.project.Project", return_value=fake_project), \
             patch("mizu.config.load", return_value=object()), \
             patch.object(work_view, "declaration", return_value=SCHEMA):
            self.assertEqual(work_view.main(["sample", "--item", WAITER,
                                             "--code-change-resolution-plan",
                                             "--current-snapshot", CURRENT_ID]), 1)


if __name__ == "__main__":
    unittest.main()
