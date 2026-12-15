"""Focused conversion/replay cover for the explicit delivery-binding projection."""
import hashlib
import json
import sys
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
SOURCE = DEVELOPMENT.parents[1] / "src"
with patch.object(sys, "path", [str(SOURCE), str(DEVELOPMENT), *sys.path]):
    import work_view
    import work_writer
    from work_records import ConversionError, canonical, chain_body
    from mizu.kernel.queues import ExpectedReferenceUnavailable
    from mizu.config import completion_evidence_policy

SCHEMA = tomllib.loads((DEVELOPMENT / "queues.toml").read_text(encoding="utf-8"))["queues"]["work"]["schema"]

COMPLETION = completion_evidence_policy(
    tomllib.loads((SOURCE.parent / "config/config.example.toml").read_text(encoding="utf-8"))["completion_evidence"],
    {"worker"})

ITEM = "wi_" + "a" * 32
SNAP_A = "a" * 64
CODE_A = "b" * 64
SCOPE = "team-a"


def scope_digest(scope):
    if scope is None:
        return None
    return hashlib.sha256(canonical(scope)).hexdigest()


def delivery_object(rev, snapshot=SNAP_A, code=CODE_A, scope=SCOPE):
    return {"snapshot_id": snapshot, "code_digest": code,
            "scope_digest": scope_digest(scope), "binding_rev": rev}


def delivery_string(value):
    return canonical(value).decode("utf-8")


def row(seq, body, author="host", ident=None):
    if ident is None:
        ident = "%032x" % seq
    return {"seq": seq, "id": ident, "author": author, "queue": "work",
            "removed": False, "body": body, "refs": []}


def events_for(bodies, author="host"):
    events = []
    for seq, body in enumerate(bodies, start=1):
        events.append((row(seq, body, author=author), body))
    return events


def lookup(mapping):
    def _lookup(key):
        value = mapping.get(key)
        if value is None:
            return None
        if isinstance(value, Exception):
            raise value
        return value
    return _lookup


class WriterQueue:
    """Small append fixture that enforces the queue's live-tail guard."""

    def __init__(self):
        self.messages = []
        self.by_id = {}

    def message(self, ident, principal):
        return self.by_id.get(ident)

    def append(self, queue, body, author, *, refs=None, id=None, now=None,
               **guards):
        if id in self.by_id:
            return self.by_id[id]
        expected_tail = guards.get("_expected_tail")
        if expected_tail is not None:
            tail_queue, tail_id = expected_tail
            previous = self.by_id.get(tail_id)
            if (not self.messages or self.messages[-1] is not previous
                    or tail_queue != queue
                    or any(message["queue"] == queue and tail_id in message["refs"]
                           for message in self.messages)):
                raise ExpectedReferenceUnavailable()
            expected_ref = guards.get("_expected_ref")
            actual_ref = (
                queue,
                hashlib.sha256(canonical(previous["body"])).hexdigest(),
                hashlib.sha256(canonical(previous["refs"])).hexdigest(),
            )
            if expected_ref != actual_ref:
                raise ExpectedReferenceUnavailable()
        message = {
            "id": id,
            "seq": len(self.messages) + 1,
            "queue": queue,
            "author": author,
            "body": body,
            "refs": list(refs or []),
            "removed": False,
            "at": now,
        }
        self.messages.append(message)
        self.by_id[id] = message
        return message

    def events(self):
        return [(message, message["body"]) for message in self.messages]


def item_body(rev=1, status="open", scope=None):
    body = {"kind": "item", "item": ITEM, "rev": rev, "title": "Example", "status": status}
    if scope is not None:
        body["scope"] = scope
    return body


def transition_body(rev, status, scope=None, delivery=None, has_schema=False):
    body = {"kind": "transition", "item": ITEM, "rev": rev, "title": "Example", "status": status}
    if scope is not None:
        body["scope"] = scope
    if has_schema:
        body["delivery_schema"] = 1
        body["delivery"] = delivery_string(delivery)
    return body


class ConversionTests(unittest.TestCase):
    def test_emits_exact_object(self):
        record = {"title": "Example", "status": "doing", "scope": SCOPE,
                  "holder": "worker", "reason": None, "snapshot_id": None,
                  "delivery_schema": 1, "delivery": delivery_object(3)}
        body = chain_body(record, ITEM, 3, "transition", SCHEMA)
        self.assertEqual(body["delivery_schema"], 1)
        decoded = json.loads(body["delivery"])
        self.assertEqual(decoded, delivery_object(3))
        self.assertEqual(body["delivery"], delivery_string(delivery_object(3)))
        # Canonical: re-encoding must match byte for byte.
        self.assertEqual(canonical(decoded).decode("utf-8"), body["delivery"])

    def test_emits_canonical_null_when_no_binding(self):
        record = {"title": "Example", "status": "doing", "scope": SCOPE,
                  "holder": "worker", "reason": None, "snapshot_id": None,
                  "delivery_schema": 1, "delivery": None}
        body = chain_body(record, ITEM, 2, "transition", SCHEMA)
        self.assertEqual(body["delivery_schema"], 1)
        self.assertEqual(body["delivery"], "null\n")
        self.assertIsNone(json.loads(body["delivery"]))

    def test_omits_fields_when_source_has_no_schema(self):
        record = {"title": "Example", "status": "doing", "scope": SCOPE,
                  "holder": "worker", "reason": None, "snapshot_id": None}
        body = chain_body(record, ITEM, 2, "transition", SCHEMA)
        self.assertNotIn("delivery_schema", body)
        self.assertNotIn("delivery", body)

    def test_rejects_malformed_source_shape(self):
        record = {"title": "Example", "status": "doing", "scope": SCOPE,
                  "holder": "worker", "reason": None,
                  "delivery_schema": 1, "delivery": {"snapshot_id": SNAP_A}}
        with self.assertRaises(ConversionError):
            chain_body(record, ITEM, 2, "transition", SCHEMA)
        missing = {"title": "Example", "status": "doing", "scope": SCOPE,
                   "holder": "worker", "reason": None, "delivery_schema": 1}
        with self.assertRaisesRegex(ConversionError, "no binding field"):
            chain_body(missing, ITEM, 2, "transition", SCHEMA)
        old_shape = {"title": "Example", "status": "doing", "scope": SCOPE,
                     "holder": "worker", "reason": None, "delivery_schema": 1,
                     "delivery": {"snapshot_id": SNAP_A, "code_digest": CODE_A,
                                  "binding_rev": 3}}
        with self.assertRaisesRegex(ConversionError, "unexpected shape"):
            chain_body(old_shape, ITEM, 3, "transition", SCHEMA)
        tampered = dict(delivery_object(3))
        tampered["scope_digest"] = "e" * 64
        tampered_shape = {"title": "Example", "status": "doing", "scope": SCOPE,
                          "holder": "worker", "reason": None, "delivery_schema": 1,
                          "delivery": tampered}
        with self.assertRaisesRegex(ConversionError, "scope digest mismatch"):
            chain_body(tampered_shape, ITEM, 3, "transition", SCHEMA)

    def test_preserves_carried_binding_across_scope_change(self):
        old = delivery_object(3)
        record = {"title": "Example", "status": "doing", "scope": "team-b",
                  "holder": "worker", "reason": "Change scope",
                  "snapshot_id": None,
                  "delivery_schema": 1, "delivery": dict(old)}
        body = chain_body(record, ITEM, 4, "transition", SCHEMA)
        self.assertEqual(body["delivery_schema"], 1)
        self.assertEqual(json.loads(body["delivery"]), old)

    def test_accepts_new_binding_with_changed_scope(self):
        new = delivery_object(4, scope="team-b")
        record = {"title": "Example", "status": "doing", "scope": "team-b",
                  "holder": "worker", "reason": None, "snapshot_id": None,
                  "delivery_schema": 1, "delivery": dict(new)}
        previous = {"status": "doing", "scope": SCOPE, "delivery_schema": 1,
                    "delivery": delivery_object(3)}
        body = chain_body(record, ITEM, 4, "transition", SCHEMA, previous=previous)
        self.assertEqual(json.loads(body["delivery"]), new)

    def test_rejects_changed_binding_with_old_revision(self):
        previous = {"status": "doing", "scope": SCOPE, "delivery_schema": 1,
                    "delivery": delivery_object(3)}
        stale = {"snapshot_id": "c" * 64, "code_digest": "d" * 64,
                 "scope_digest": scope_digest("team-b"), "binding_rev": 3}
        changed = {"title": "Example", "status": "doing", "scope": "team-b",
                   "holder": "worker", "reason": None, "snapshot_id": None,
                   "delivery_schema": 1, "delivery": stale}
        with self.assertRaisesRegex(ConversionError, "binding revision"):
            chain_body(changed, ITEM, 4, "transition", SCHEMA, previous=previous)

    def test_accepts_carried_binding_with_changed_scope(self):
        previous = {"status": "doing", "scope": SCOPE, "delivery_schema": 1,
                    "delivery": delivery_object(3)}
        carried = {"title": "Example", "status": "doing", "scope": "team-b",
                   "holder": "worker", "reason": None, "snapshot_id": None,
                   "delivery_schema": 1, "delivery": delivery_object(3)}
        body = chain_body(carried, ITEM, 4, "transition", SCHEMA, previous=previous)
        self.assertEqual(json.loads(body["delivery"]), delivery_object(3))

    def test_verified_done_accepts_carried_binding_across_scope_change(self):
        old = delivery_object(3)
        previous = {"status": "doing", "scope": "team-b", "delivery_schema": 1,
                    "delivery": dict(old)}
        record = {"title": "Example", "status": "done", "scope": "team-b",
                  "holder": None, "reason": "Finished", "snapshot_id": SNAP_A,
                  "completion_rule": None, "completion_policy": "verified_snapshot_v1",
                  "delivery_schema": 1, "delivery": dict(old)}
        body = chain_body(record, ITEM, 5, "transition", SCHEMA, previous=previous)
        self.assertEqual(json.loads(body["delivery"]), old)

    def test_emits_unscoped_binding_without_scope(self):
        delivery = {"snapshot_id": SNAP_A, "code_digest": CODE_A,
                    "scope_digest": None, "binding_rev": 3}
        record = {"title": "Example", "status": "doing", "scope": None,
                  "holder": "worker", "reason": None,
                  "delivery_schema": 1, "delivery": delivery}
        body = chain_body(record, ITEM, 3, "transition", SCHEMA)
        self.assertEqual(json.loads(body["delivery"]), delivery)
        self.assertNotIn("scope", body)


class ReplayBindingTests(unittest.TestCase):
    def test_accepts_real_binding(self):
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE,
                            delivery=delivery_object(3), has_schema=True),
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["rev"], 3)
        self.assertEqual(json.loads(view["delivery"]), delivery_object(3))

    def test_accepts_unscoped_binding_without_scope(self):
        delivery = {"snapshot_id": SNAP_A, "code_digest": CODE_A,
                    "scope_digest": None, "binding_rev": 3}
        bodies = [
            item_body(1, "open"),
            transition_body(2, "doing"),
            transition_body(3, "doing", delivery=delivery, has_schema=True),
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(json.loads(view["delivery"]), delivery)

    def test_rejects_schema_only_noop_doing_transition(self):
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=None, has_schema=True),
        ]
        with self.assertRaisesRegex(ConversionError,
                                    "same-status work transition has no effective state change"):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=None)

    def test_worker_tail_omission_carries_existing_representation(self):
        seed = item_body(1, "open", scope=SCOPE)
        doing = transition_body(2, "doing", scope=SCOPE, delivery=None, has_schema=True)
        doing["holder"] = "role:worker"
        opened = transition_body(3, "open", scope=SCOPE)
        events = [
            (row(1, seed, author="role:worker"), seed),
            (row(2, doing, author="role:worker"), doing),
            (row(3, opened, author="role:worker"), opened),
        ]
        view = work_view.replay_item(events, SCHEMA, set(), snapshot_lookup=None)
        self.assertEqual(view["status"], "open")
        self.assertEqual(view["delivery_schema"], 1)
        self.assertEqual(view["delivery"], "null\n")

    def test_worker_tail_omission_preserves_binding_across_scope_change(self):
        carried = delivery_object(3)
        prefix = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=carried, has_schema=True),
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})

        changed_scope = transition_body(4, "doing", scope="team-b")
        changed_scope.update(holder="role:worker", reason="Change scope")
        changed_events = events_for(prefix + [changed_scope])
        changed_events[-1] = (row(4, changed_scope, author="role:worker"), changed_scope)
        # A historical binding is preserved exactly across a later scope
        # revision.
        view = work_view.replay_item(changed_events, SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["scope"], "team-b")
        self.assertEqual(json.loads(view["delivery"]), carried)

        same_scope = transition_body(4, "doing", scope=SCOPE)
        same_scope.update(holder="role:worker", body="Updated description")
        same_scope_events = events_for(prefix + [same_scope])
        same_scope_events[-1] = (row(4, same_scope, author="role:worker"), same_scope)
        view = work_view.replay_item(same_scope_events, SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["scope"], SCOPE)
        self.assertEqual(json.loads(view["delivery"]), carried)

    def test_represented_carriage_preserves_binding_across_scope_change(self):
        carried = delivery_object(3)
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=carried, has_schema=True),
            transition_body(4, "doing", scope="team-b", delivery=carried, has_schema=True),
        ]
        bodies[-1].update(reason="Change scope")
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["scope"], "team-b")
        self.assertEqual(json.loads(view["delivery"]), carried)

    def test_accepts_carried_binding_across_status_change(self):
        carried = delivery_object(3)
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=carried, has_schema=True),
            # Same delivery carried into an open state is a status change,
            # so it remains effective without a new binding.
            transition_body(4, "open", scope=SCOPE, delivery=carried, has_schema=True),
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["rev"], 4)

    def test_rejects_identical_represented_binding_with_no_other_change(self):
        carried = delivery_object(3)
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=carried, has_schema=True),
            transition_body(4, "doing", scope=SCOPE, delivery=carried, has_schema=True),
        ]
        # Identical represented delivery with no other effective field change
        # is a no-op and must be refused.
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        with self.assertRaises(ConversionError):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)

    def test_binding_change_counts_as_effective(self):
        first = delivery_object(3)
        second = {"snapshot_id": "c" * 64, "code_digest": "d" * 64,
                  "scope_digest": scope_digest(SCOPE), "binding_rev": 4}
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=first, has_schema=True),
            transition_body(4, "doing", scope=SCOPE, delivery=second, has_schema=True),
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A},
                       "c" * 64: {"id": "c" * 64, "code_digest": "d" * 64}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["rev"], 4)

    def test_legacy_doing_to_doing_remains_replayable(self):
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE),
        ]
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=None)
        self.assertEqual(view["rev"], 3)

    def test_rejects_future_binding_rev(self):
        bad = dict(delivery_object(5))
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            # Binding at rev 3 claims rev 5 (future).
            transition_body(3, "doing", scope=SCOPE, delivery=bad, has_schema=True),
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        with self.assertRaises(ConversionError):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)

    def test_rejects_stale_binding_rev(self):
        stale = dict(delivery_object(2))
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            # A newly introduced binding at rev 3 must bind to rev 3, not 2.
            transition_body(3, "doing", scope=SCOPE, delivery=stale, has_schema=True),
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        with self.assertRaisesRegex(ConversionError, "binding revision mismatch"):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)

    def test_rejects_missing_scope_digest_shape(self):
        bad = {"snapshot_id": SNAP_A, "code_digest": CODE_A, "binding_rev": 3}
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=bad, has_schema=True),
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        with self.assertRaises(ConversionError):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)

    def test_rejects_binding_outside_doing_to_doing(self):
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "open", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=delivery_object(3), has_schema=True),
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        with self.assertRaises(ConversionError):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)

    def test_rejects_malformed_noncanonical_object(self):
        good = delivery_string(delivery_object(3))
        # Noncanonical: same object with extra whitespace.
        bad_payload = good.replace(",", ", ")
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
        ]
        tampered = transition_body(3, "doing", scope=SCOPE, delivery=delivery_object(3), has_schema=True)
        tampered["delivery"] = bad_payload
        bodies.append(tampered)
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        with self.assertRaises(ConversionError):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)

    def test_rejects_missing_or_mismatched_snapshot_lookup(self):
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=delivery_object(3), has_schema=True),
        ]
        with self.assertRaises(ConversionError):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=None)
        mismatched = lookup({SNAP_A: {"id": SNAP_A, "code_digest": "f" * 64}})
        with self.assertRaises(ConversionError):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=mismatched)
        missing = lookup({})
        with self.assertRaises(ConversionError):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=missing)

    def test_wait_overlay_can_be_cleared_by_an_effective_transition(self):
        carried = delivery_object(3)
        wait_payload = canonical({"kind": "deadline", "at": "2035-01-01T00:00:00+00:00"}).decode("utf-8")
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=carried, has_schema=True),
            {"kind": "wait", "item": ITEM, "rev": 3, "title": "Example",
             "status": "doing", "scope": SCOPE, "body": wait_payload},
            transition_body(4, "doing", scope=SCOPE, delivery=carried, has_schema=True),
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["rev"], 4)
        self.assertNotIn("wait", view)

    def test_preserves_doing_wait_overlay_with_binding(self):
        wait_payload = "{}"
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            {"kind": "wait", "item": ITEM, "rev": 2, "title": "Example",
             "status": "doing", "scope": SCOPE, "body": wait_payload},
            transition_body(3, "doing", scope=SCOPE, delivery=delivery_object(3), has_schema=True),
            {"kind": "wait", "item": ITEM, "rev": 3, "title": "Example",
             "status": "doing", "scope": SCOPE, "body": wait_payload},
        ]
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["rev"], 3)
        self.assertIn("wait", view)

    def test_rejects_removal_and_non_transition_carriage(self):
        carried = delivery_object(3)
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=carried, has_schema=True),
        ]
        # Removal: rev 4 drops the new fields.
        removed = transition_body(4, "doing", scope=SCOPE)
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        with self.assertRaises(ConversionError):
            work_view.replay_item(events_for(bodies + [removed]), SCHEMA, set(), snapshot_lookup=snap)
        # Delivery on a wait is refused by checked_body.
        wait_body = {"kind": "wait", "item": ITEM, "rev": 3, "title": "Example",
                     "status": "doing", "body": "{}",
                     "delivery_schema": 1, "delivery": delivery_string(carried)}
        with self.assertRaises(ConversionError):
            work_view.checked_body(row(9, wait_body), SCHEMA)


class DeliveryBindingWriterTests(unittest.TestCase):
    SNAP_B = "c" * 64
    CODE_B = "d" * 64
    NOW = "2026-12-10T00:00:00+00:00"

    def setUp(self):
        self.verification_b = {"passed": True, "code_digest": self.CODE_B}
        self.snapshots = {
            SNAP_A: {"id": SNAP_A, "code_digest": CODE_A,
                     "verification": {"passed": True, "code_digest": CODE_A}},
            self.SNAP_B: {"id": self.SNAP_B, "parent": SNAP_A,
                          "code_digest": self.CODE_B,
                          "verification": self.verification_b},
        }
        self.snapshot_lookup = lookup(self.snapshots)
        self.queue = WriterQueue()
        seed = item_body(1, "open", scope=SCOPE)
        self.seed_id = work_writer._message_id(ITEM)
        self.queue.append("work", seed, "role:worker", refs=[], id=self.seed_id,
                          now=self.NOW)

    def view(self, snapshot_lookup=None):
        if snapshot_lookup is None:
            snapshot_lookup = self.snapshot_lookup
        return work_view.replay_item(
            self.queue.events(), SCHEMA, set(), snapshot_lookup=snapshot_lookup)

    def begin_doing(self):
        previous = self.view()
        result = work_writer.append_transition(
            self.queue, SCHEMA, previous=previous,
            previous_event_id=self.seed_id, expected_rev=1,
            status="doing", actor="worker", now=self.NOW)
        return self.view(), result["message"]["id"]

    def bind_original_scope(self):
        previous, event_id = self.begin_doing()
        result = work_writer.append_binding(
            self.queue, SCHEMA, previous=previous,
            previous_event_id=event_id, expected_rev=previous["rev"],
            actor="worker", snapshot={"id": SNAP_A, "code_digest": CODE_A},
            now=self.NOW, snapshot_lookup=self.snapshot_lookup)
        return self.view(), result["message"]["id"]

    def correct_scope(self):
        previous, event_id = self.bind_original_scope()
        result = work_writer.append_transition(
            self.queue, SCHEMA, previous=previous, previous_event_id=event_id,
            expected_rev=previous["rev"], status="doing", actor="worker",
            scope="team-b", reason="Correct the scope", now=self.NOW)
        return self.view(), result["message"]["id"]

    def test_rebind_after_scope_edit_replays_through_verified_completion(self):
        previous, event_id = self.correct_scope()
        historical = delivery_object(3)
        self.assertEqual(json.loads(previous["delivery"]), historical)

        rebound = work_writer.append_binding(
            self.queue, SCHEMA, previous=previous, previous_event_id=event_id,
            expected_rev=previous["rev"], actor="worker",
            snapshot={"id": self.SNAP_B, "code_digest": self.CODE_B},
            now=self.NOW, snapshot_lookup=self.snapshot_lookup)
        current = self.view()
        expected = delivery_object(5, snapshot=self.SNAP_B, code=self.CODE_B,
                                   scope="team-b")
        self.assertEqual(json.loads(current["delivery"]), expected)
        self.assertEqual(rebound["message"]["refs"], [event_id])

        work_writer.append_completion(
            self.queue, SCHEMA, previous=current,
            previous_event_id=rebound["message"]["id"],
            expected_rev=current["rev"], actor="worker",
            snapshot={"id": self.SNAP_B, "code_digest": self.CODE_B,
                      "verification": self.verification_b},
            now=self.NOW, snapshot_lookup=self.snapshot_lookup,
            completion_evidence=COMPLETION)
        completed = self.view()
        self.assertEqual(completed["status"], "done")
        self.assertEqual(completed["scope"], "team-b")
        self.assertEqual(json.loads(completed["delivery"]), expected)

    def test_binding_rebinds_to_new_snapshot_and_completes(self):
        previous, event_id = self.bind_original_scope()
        rebound = work_writer.append_binding(
            self.queue, SCHEMA, previous=previous, previous_event_id=event_id,
            expected_rev=previous["rev"], actor="worker",
            snapshot={"id": self.SNAP_B, "code_digest": self.CODE_B},
            now=self.NOW, snapshot_lookup=self.snapshot_lookup)
        current = self.view()
        expected = delivery_object(4, snapshot=self.SNAP_B, code=self.CODE_B)
        self.assertEqual(json.loads(current["delivery"]), expected)
        self.assertEqual(rebound["message"]["refs"], [event_id])

        work_writer.append_completion(
            self.queue, SCHEMA, previous=current,
            previous_event_id=rebound["message"]["id"],
            expected_rev=current["rev"], actor="worker",
            snapshot={"id": self.SNAP_B, "code_digest": self.CODE_B,
                      "verification": self.verification_b},
            now=self.NOW, snapshot_lookup=self.snapshot_lookup,
            completion_evidence=COMPLETION)
        completed = self.view()
        self.assertEqual(completed["status"], "done")
        self.assertEqual(completed["scope"], SCOPE)
        self.assertEqual(json.loads(completed["delivery"]), expected)

    def test_binding_cannot_reuse_the_existing_snapshot(self):
        previous, event_id = self.bind_original_scope()
        with self.assertRaisesRegex(
                ConversionError, "already has a delivery binding"):
            work_writer.append_binding(
                self.queue, SCHEMA, previous=previous,
                previous_event_id=event_id, expected_rev=previous["rev"],
                actor="worker", snapshot={"id": SNAP_A,
                                           "code_digest": CODE_A},
                now=self.NOW, snapshot_lookup=self.snapshot_lookup)

    def test_rebind_rejects_mismatched_snapshot_facts(self):
        previous, event_id = self.bind_original_scope()
        before = self.queue.events()
        with self.assertRaisesRegex(ConversionError, "snapshot binding mismatch"):
            work_writer.append_binding(
                self.queue, SCHEMA, previous=previous,
                previous_event_id=event_id, expected_rev=previous["rev"],
                actor="worker", snapshot={"id": self.SNAP_B,
                                           "code_digest": "e" * 64},
                now=self.NOW, snapshot_lookup=self.snapshot_lookup)
        self.assertEqual(self.queue.events(), before)

    def test_rebind_requires_holder_snapshot_and_exact_predecessor(self):
        previous, event_id = self.correct_scope()
        snapshot = {"id": self.SNAP_B, "code_digest": self.CODE_B}
        with self.assertRaisesRegex(ConversionError, "current holder"):
            work_writer.append_binding(
                self.queue, SCHEMA, previous=previous,
                previous_event_id=event_id, expected_rev=previous["rev"],
                actor="other", snapshot=snapshot, now=self.NOW,
                snapshot_lookup=self.snapshot_lookup)
        with self.assertRaisesRegex(ConversionError, "snapshot is missing"):
            work_writer.append_binding(
                self.queue, SCHEMA, previous=previous,
                previous_event_id=event_id, expected_rev=previous["rev"],
                actor="worker", snapshot=snapshot, now=self.NOW,
                snapshot_lookup=lookup({}))
        with self.assertRaisesRegex(ConversionError, "previous event does not match"):
            work_writer.append_binding(
                self.queue, SCHEMA, previous=previous,
                previous_event_id="f" * 32, expected_rev=previous["rev"],
                actor="worker", snapshot=snapshot, now=self.NOW,
                snapshot_lookup=self.snapshot_lookup)

    def test_rebind_rejects_predecessor_that_is_no_longer_live_tail(self):
        previous, event_id = self.correct_scope()
        self.queue.append("work", {"kind": "unrelated"}, "role:other",
                          refs=[event_id], id="e" * 32, now=self.NOW)
        with self.assertRaisesRegex(ConversionError, "no longer the live tail"):
            work_writer.append_binding(
                self.queue, SCHEMA, previous=previous,
                previous_event_id=event_id, expected_rev=previous["rev"],
                actor="worker", snapshot={"id": self.SNAP_B,
                                           "code_digest": self.CODE_B},
                now=self.NOW, snapshot_lookup=self.snapshot_lookup)


class CompletionAgreementTests(unittest.TestCase):
    def _done_pair(self, transition_delivery, bundle_delivery):
        carried = transition_delivery
        trans = transition_body(4, "done", scope=SCOPE, delivery=carried, has_schema=True)
        bundle = {"delivery_schema": 1, "delivery": bundle_delivery,
                  "completion_rule": None, "completion_policy": "verified_snapshot_v1"}
        payload = canonical(bundle).decode("utf-8")
        comp = {"kind": "completion", "item": ITEM, "rev": 4, "title": "Example",
                "status": "done", "scope": SCOPE,
                "proof": hashlib.sha256(canonical(bundle)).hexdigest(),
                "proof_bundle": payload}
        return trans, comp

    def test_bundle_agreement_accepted(self):
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=delivery_object(3), has_schema=True),
        ]
        trans, comp = self._done_pair(delivery_object(3), delivery_object(3))
        bodies.append(trans)
        bodies.append(comp)
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["status"], "done")

    def test_new_representation_requires_delivery_schema_in_completion_bundle(self):
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=delivery_object(3), has_schema=True),
        ]
        trans, comp = self._done_pair(delivery_object(3), delivery_object(3))
        bodies.append(trans)
        bundle = {"completion_rule": None, "completion_policy": "verified_snapshot_v1",
                  "delivery": delivery_object(3)}
        comp["proof_bundle"] = canonical(bundle).decode("utf-8")
        comp["proof"] = hashlib.sha256(canonical(bundle)).hexdigest()
        bodies.append(comp)
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        with self.assertRaisesRegex(ConversionError, "completion delivery schema"):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)

    def test_new_representation_requires_delivery_in_completion_bundle(self):
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=delivery_object(3), has_schema=True),
        ]
        trans, comp = self._done_pair(delivery_object(3), delivery_object(3))
        bodies.append(trans)
        bundle = {"completion_rule": None, "completion_policy": "verified_snapshot_v1"}
        comp["proof_bundle"] = canonical(bundle).decode("utf-8")
        comp["proof"] = hashlib.sha256(canonical(bundle)).hexdigest()
        bodies.append(comp)
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        with self.assertRaisesRegex(ConversionError, "completion delivery schema"):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)

    def test_bundle_mismatch_refused(self):
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=delivery_object(3), has_schema=True),
        ]
        other = {"snapshot_id": "c" * 64, "code_digest": "d" * 64,
                 "scope_digest": scope_digest(SCOPE), "binding_rev": 3}
        trans, comp = self._done_pair(delivery_object(3), other)
        bodies.append(trans)
        bodies.append(comp)
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A},
                       "c" * 64: {"id": "c" * 64, "code_digest": "d" * 64}})
        with self.assertRaises(ConversionError):
            work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)

    def test_verified_done_accepts_carried_binding_across_scope_edit(self):
        carried = delivery_object(3)
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=carried, has_schema=True),
        ]
        scoped = transition_body(4, "doing", scope="team-b",
                                 delivery=carried, has_schema=True)
        scoped.update(reason="Change scope")
        bodies.append(scoped)
        trans = transition_body(5, "done", scope="team-b",
                                delivery=carried, has_schema=True)
        bundle = {"delivery_schema": 1, "delivery": carried,
                  "completion_rule": None, "completion_policy": "verified_snapshot_v1"}
        payload = canonical(bundle).decode("utf-8")
        comp = {"kind": "completion", "item": ITEM, "rev": 5, "title": "Example",
                "status": "done", "scope": "team-b",
                "proof": hashlib.sha256(canonical(bundle)).hexdigest(),
                "proof_bundle": payload}
        bodies.extend([trans, comp])
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["status"], "done")
        self.assertEqual(json.loads(view["delivery"]), carried)

    def test_attested_done_uses_its_own_contract_with_stale_history(self):
        carried = delivery_object(3)
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=carried, has_schema=True),
        ]
        scoped = transition_body(4, "doing", scope="team-b",
                                 delivery=carried, has_schema=True)
        scoped.update(reason="Change scope")
        bodies.append(scoped)
        trans = transition_body(5, "done", scope="team-b",
                                delivery=carried, has_schema=True)
        bundle = {"delivery_schema": 1, "delivery": carried,
                  "completion_rule": None, "completion_policy": "holder_attestation_v1",
                  "completion_evidence": {"statement": "Finished"}}
        payload = canonical(bundle).decode("utf-8")
        comp = {"kind": "completion", "item": ITEM, "rev": 5, "title": "Example",
                "status": "done", "scope": "team-b",
                "proof": hashlib.sha256(canonical(bundle)).hexdigest(),
                "proof_bundle": payload}
        bodies.extend([trans, comp])
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["status"], "done")
        self.assertEqual(json.loads(view["delivery"]), carried)

    def test_verified_done_accepts_rebound_scope_binding(self):
        carried = delivery_object(3)
        rebound = delivery_object(5, scope="team-b")
        bodies = [
            item_body(1, "open", scope=SCOPE),
            transition_body(2, "doing", scope=SCOPE),
            transition_body(3, "doing", scope=SCOPE, delivery=carried, has_schema=True),
        ]
        scoped = transition_body(4, "doing", scope="team-b",
                                 delivery=carried, has_schema=True)
        scoped.update(reason="Change scope")
        bodies.append(scoped)
        bodies.append(transition_body(5, "doing", scope="team-b",
                                      delivery=rebound, has_schema=True))
        trans = transition_body(6, "done", scope="team-b",
                                delivery=rebound, has_schema=True)
        bundle = {"delivery_schema": 1, "delivery": rebound,
                  "completion_rule": None, "completion_policy": "verified_snapshot_v1"}
        payload = canonical(bundle).decode("utf-8")
        comp = {"kind": "completion", "item": ITEM, "rev": 6, "title": "Example",
                "status": "done", "scope": "team-b",
                "proof": hashlib.sha256(canonical(bundle)).hexdigest(),
                "proof_bundle": payload}
        bodies.extend([trans, comp])
        snap = lookup({SNAP_A: {"id": SNAP_A, "code_digest": CODE_A}})
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=snap)
        self.assertEqual(view["status"], "done")
        self.assertEqual(json.loads(view["delivery"]), rebound)

    def test_legacy_bundle_without_transition_fields_stays_replayable(self):
        # Old chain: transition has no new fields, completion bundle carries delivery.
        trans = transition_body(2, "done", scope=SCOPE)
        bundle = {"delivery_schema": 1, "delivery": delivery_object(2),
                  "completion_rule": None, "completion_policy": "verified_snapshot_v1"}
        payload = canonical(bundle).decode("utf-8")
        comp = {"kind": "completion", "item": ITEM, "rev": 2, "title": "Example",
                "status": "done", "scope": SCOPE,
                "proof": hashlib.sha256(canonical(bundle)).hexdigest(),
                "proof_bundle": payload}
        bodies = [item_body(1, "open", scope=SCOPE), trans, comp]
        with self.assertRaisesRegex(ConversionError, "unexpected shape"):
            work_view.checked_completion_delivery(trans, {
                **bundle, "delivery": {"snapshot_id": SNAP_A, "code_digest": CODE_A,
                                       "binding_rev": 2}})
        # No snapshot lookup needed because the transition is unrepresented.
        view = work_view.replay_item(events_for(bodies), SCHEMA, set(), snapshot_lookup=None)
        self.assertEqual(view["status"], "done")


if __name__ == "__main__":
    unittest.main()
