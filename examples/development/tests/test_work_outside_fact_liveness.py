"""Bounded exact-index outside-fact liveness never scans queues or delivers."""
import hashlib
import json
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    import work_view
    from work_outside_fact_liveness import observe_outside_fact
    from convert_work import ConversionError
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

    def proposal(self, observation, *, author="host", with_digest=True, digest=None, **kwargs):
        body = {"title": "Idea", "body": observation}
        if with_digest:
            body["outside_fact_digest"] = digest if digest is not None else outside_digest(observation)
        return self.append("proposals", body, author, **kwargs)

    def observe(self, waiter=WAITER):
        return observe_outside_fact(self.query, waiter, SCHEMA, DECLARATIONS)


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
        transition = self.append("work", {"item": OTHER, "title": "Example", "kind": "transition", "rev": 2, "status": "blocked", "holder": WORKER}, WORKER, refs=[seed["id"]])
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


if __name__ == "__main__":
    unittest.main()
