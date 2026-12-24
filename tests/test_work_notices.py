"""Producer-only terminal notices over declared native queues."""
from dataclasses import replace
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from support import completion_table, HOLDER_ATTESTATION
from mizu.config import completion_evidence_policy
from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical
from mizu.kernel.queues import QueueStore, parse_queues
from mizu.message_acks import Source
from mizu_development.work_history import HISTORY_QUEUE, _HISTORY_DECL
from mizu_development.work_queue_store import QueueWorkStore
from support import work_store_project
from mizu_development import lifecycle
from mizu_development import work_notices as notices
from mizu_development import notices as policy


def _attestation():
    return completion_evidence_policy(dict(completion_table(), default=HOLDER_ATTESTATION), {})


def message_for(store, queue, item):
    queues = QueueStore(store.root, store.queues)
    return notices.bind(queues, item, policy.messages(store, item)).get(queue)


ACK_SCHEMA = {
    "source_queue": {"type": "string", "required": True},
    "source_id": {"type": "id", "required": True},
    "source_digest": {"type": "digest", "required": True},
    "source_refs_digest": {"type": "digest", "required": True},
    "ack_token": {"type": "digest", "required": True},
    "principal": {"type": "principal", "required": True},
}

def queues_for(extra=None, bad=None):
    schema = {
        "item": {"type": "string", "required": True},
        "rev": {"type": "integer", "required": True},
        "work_terminal": {"type": "string", "required": True, "values": ["done", "dropped"]},
        "creator": {"type": "string", "required": True},
        "detail": {"type": "string", "required": True, "max": 65536},
    }
    if extra:
        schema.update(extra)
    spec = {"write": ["host"], "read": ["role:worker", "host"], "wake": ["role:worker"],
            "retain_days": 0, "replace": [], "remove": ["host"],
            "until_ack": True, "ack_queue": "nack", "schema": schema}
    if bad:
        spec.update(bad)
    raw = {"nq": spec,
           "nack": {"write": ["host"], "read": ["host", "role:worker"],
                    "retain_days": 0, "remove": ["host"], "schema": ACK_SCHEMA}}
    return {HISTORY_QUEUE: _HISTORY_DECL, **parse_queues(raw)}


class NoticeTests(unittest.TestCase):
    def make_store(self, queues, evidence=None):
        tmp = tempfile.TemporaryDirectory(prefix="mizu-notices-")
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        (root / "locks").mkdir(parents=True, exist_ok=True)
        project = work_store_project(root, queues, completion_evidence=evidence)
        return QueueWorkStore(project, queues=queues)

    def test_publish_and_deterministic_helper(self):
        store = self.make_store(queues_for())
        seed = store.create(idempotency_key="k1", title="T", actor="worker")["record"]["work_item"]
        item = store.transition(seed["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
        qs = QueueStore(store.root, store.queues)
        mid = notices.message_id("nq", item["id"], item["rev"])
        self.assertIsNotNone(qs._message_by_id(mid))
        built = message_for(store, "nq", item)
        self.assertEqual(built[0], mid)
        body = built[1]
        self.assertEqual((body["item"], body["rev"], body["work_terminal"], body["creator"]),
                         (item["id"], item["rev"], "dropped", "worker"))
        detail = json.loads(body["detail"])
        self.assertEqual(detail["event"], f"work_item:{item['id']}:{item['rev']}")
        self.assertEqual(detail["creator"], "worker")
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_filtered_queue_skips(self):
        only_done = queues_for(extra={"work_terminal": {"type": "string", "required": True, "values": ["done"]}})
        store = self.make_store(only_done)
        seed = store.create(idempotency_key="k1", title="T", actor="worker")["record"]["work_item"]
        item = store.transition(seed["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
        qs = QueueStore(store.root, store.queues)
        self.assertIsNone(message_for(store, "nq", item))
        self.assertIsNone(qs._message_by_id(notices.message_id("nq", item["id"], item["rev"])))
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_drop_to_done_removes_superseded(self):
        evidence = _attestation()
        store = self.make_store(queues_for(), evidence=evidence)
        qs = QueueStore(store.root, store.queues)
        seed = store.create(idempotency_key="k1", title="T", actor="worker")["record"]["work_item"]
        # holder attestation needs the holder to close; claim first.
        claimed = store.transition(seed["id"], expected_rev=1, status="doing", actor="worker")
        dropped = store.transition(claimed["id"], expected_rev=2, status="dropped", actor="worker", reason="bye")
        first = notices.message_id("nq", dropped["id"], dropped["rev"])
        self.assertIsNotNone(qs._message_by_id(first))
        done = store.transition(dropped["id"], expected_rev=3, status="done", actor="worker",
                                reason="fix", evidence={"statement": "verified"})
        self.assertIsNotNone(qs._message_by_id(notices.message_id("nq", done["id"], done["rev"])))
        self.assertIsNone(qs._message_by_id(first))
        reopened = store.append_successor(done["id"], expected_rev=done["rev"],
            build=lambda current: lifecycle.reopen(current, "worker", "challenge"))
        self.assertEqual(reopened["status"], "open")
        self.assertIsNone(qs._message_by_id(notices.message_id("nq", done["id"], done["rev"])))
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_crash_restart_replays_and_clears(self):
        store = self.make_store(queues_for())
        seed = store.create(idempotency_key="k1", title="T", actor="worker")["record"]["work_item"]
        real_append = QueueStore.append
        def crash_once(self, queue, body, actor, **kwargs):
            if queue == "nq":
                raise Denied("simulated crash before publish")
            return real_append(self, queue, body, actor, **kwargs)
        with patch.object(QueueStore, "append", crash_once):
            with self.assertRaises(Denied):
                store.transition(seed["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
        # Record committed despite the crash; intent remains.
        self.assertEqual(store.current(seed["id"])["status"], "dropped")
        self.assertTrue((store.root / notices.INTENT_NAME).exists())
        mid = notices.message_id("nq", seed["id"], 2)
        self.assertIsNone(QueueStore(store.root, store.queues)._message_by_id(mid))
        routes, store.queues = store.queues, {HISTORY_QUEUE: _HISTORY_DECL}
        with self.assertRaises(Denied):
            notices.recover(store)
        self.assertTrue((store.root / notices.INTENT_NAME).exists())
        store.queues = routes
        notices.recover(store)
        self.assertIsNotNone(QueueStore(store.root, store.queues)._message_by_id(mid))
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_idle_and_uncommitted_recovery(self):
        store = self.make_store(queues_for())
        with patch.object(notices, "record_lock", side_effect=AssertionError):
            notices.recover(store)
        seed = store.create(idempotency_key="k", title="T", actor="worker")["record"]["work_item"]
        with patch("mizu_development.work_queue_store.QueueWorkStore._append_history", side_effect=OSError), self.assertRaises(OSError):
            store.transition(seed["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
        with patch.object(QueueStore, "append", side_effect=AssertionError), \
                patch.object(notices, "sync_dir", side_effect=OSError), self.assertRaises(OSError):
            notices.recover(store)
        self.assertEqual(store.current(seed["id"])["rev"], 1)

    def test_preflight_before_commit(self):
        required = {"type": "string", "required": True}
        for queues in (queues_for(bad={"write": ["role:worker", "host"]}),
                       queues_for(bad={"schema": {"work_terminal": required}}),
                       queues_for({"extra": required}),
                       queues_for({"creator": {**required, "max": 2}})):
            store = self.make_store(queues)
            seed = store.create(idempotency_key="k", title="T", actor="worker")["record"]["work_item"]
            with self.assertRaises(Denied):
                store.transition(seed["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
            self.assertEqual(store.current(seed["id"])["rev"], 1)
            self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_import_is_not_role_unknown(self):
        store = self.make_store(queues_for())
        seed = store.create(idempotency_key="k", title="T", actor="unknown")["record"]["work_item"]
        item = store.transition(seed["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
        self.assertEqual(message_for(store, "nq", item)[1]["creator"], "unknown")
        with patch.object(store, "_creation_record", return_value={"kind": "imported"}):
            self.assertEqual(message_for(store, "nq", item)[1]["creator"], ":unknown")
            store.queues = queues_for({"creator": {"type": "string", "required": True, "values": ["unknown"]}})
            self.assertIsNone(message_for(store, "nq", item))

    def test_supersession_never_removes_a_caller_id_collision(self):
        other = parse_queues({"other": {"write": ["role:worker"], "read": ["host"], "remove": ["host"]}})
        for queue, author in (("other", "role:worker"), ("nq", "host")):
            store = self.make_store({HISTORY_QUEUE: _HISTORY_DECL}, _attestation())
            seed = store.create(idempotency_key="k", title="T", actor="worker")["record"]["work_item"]
            dropped = store.transition(seed["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
            store.queues = {**queues_for(), **other}
            qs = QueueStore(store.root, store.queues)
            mid, body = message_for(store, "nq", dropped)
            qs.append(queue, {**body, "detail": "unrelated"}, actor=author, id=mid)
            with self.assertRaisesRegex(Denied, "expected append request"):
                store.transition(seed["id"], expected_rev=2, status="done", actor="worker",
                                 reason="fix", evidence={"statement": "verified"})
            self.assertEqual(qs._message_by_id(mid)["body"]["detail"], "unrelated")
            self.assertEqual(store.current(seed["id"])["rev"], 2)

    def test_retirement_recovery_uses_retirement_message_not_previous_revision(self):
        store = self.make_store(queues_for())
        seed = store.create(idempotency_key="k", title="T", actor="worker")["record"]["work_item"]
        store.transition(seed["id"], expected_rev=1, status="doing", actor="worker")
        with patch("mizu_development.work_history.MAX_REVISIONS", 2), \
            patch("mizu_development.work_queue_store.MAX_REVISIONS", 2):
            append = QueueStore.append
            def interrupt(qs, queue, *args, **kwargs):
                if queue == "nq":
                    raise Denied("stop")
                return append(qs, queue, *args, **kwargs)
            with patch.object(QueueStore, "append", interrupt), self.assertRaisesRegex(Denied, "stop"):
                store.transition(seed["id"], expected_rev=2, status="dropped", actor="worker", reason="bye")
            with patch.object(QueueStore, "remove", side_effect=AssertionError):
                notices.recover(store)
            mid = notices.message_id("nq", seed["id"], 2)
            self.assertEqual(QueueStore(store.root, store.queues)._message_by_id(mid)["body"]["rev"], 2)

    def test_unconfigured_store_is_noop(self):
        store = self.make_store({HISTORY_QUEUE: _HISTORY_DECL})
        seed = store.create(idempotency_key="k1", title="T", actor="worker")["record"]["work_item"]
        item = store.transition(seed["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
        self.assertEqual(item["status"], "dropped")
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def _ack(self, qs, mid):
        source = Source.bind(qs._message_by_id(mid), "nack")
        token = source.token("worker")
        self.assertTrue(source.append(qs, "worker", token))
        self.assertIsNotNone(qs._message_by_id(token[:32]))
        return token[:32]

    def test_ack_cleanup_survives_interruption_and_preserves_unrelated_refs(self):
        other = parse_queues({"other": {"write": ["host"], "read": ["host"]}})
        store = self.make_store({**queues_for(), **other}, _attestation())
        key = store.create(idempotency_key="k", title="T", actor="worker")["record"]["work_item"]["id"]
        store.transition(key, expected_rev=1, status="dropped", actor="worker", reason="bye")
        qs = QueueStore(store.root, store.queues)
        old = notices.message_id("nq", key, 2)
        ack = self._ack(qs, old)
        unrelated = qs.append("other", {"note": "unrelated"}, "host", refs=[old])
        forged = qs.append("nack", {"source_queue": "nq", "source_id": old,
                                      "source_digest": "0" * 64, "source_refs_digest": "0" * 64,
                                      "ack_token": "0" * 64, "principal": "role:worker"},
                           "host", refs=[old])
        remove = QueueStore.remove

        def interrupted(queues, message_id, **kwargs):
            if message_id == ack:
                raise OSError("interrupted receipt withdrawal")
            return remove(queues, message_id, **kwargs)

        with patch.object(QueueStore, "remove", interrupted), self.assertRaises(OSError):
            store.transition(key, expected_rev=2, status="done", actor="worker",
                             reason="fix", evidence={"statement": "verified"})
        self.assertIsNone(qs._message_by_id(old))
        self.assertIsNotNone(qs._message_by_id(ack))
        new = notices.message_id("nq", key, 3)
        current = self._ack(qs, new)
        notices.recover(store)
        self.assertIsNone(qs._message_by_id(ack))
        self.assertIsNotNone(qs._message_by_id(current))
        self.assertIsNotNone(qs._message_by_id(unrelated["id"]))
        self.assertIsNotNone(qs._message_by_id(forged["id"]))
        store.append_successor(key, expected_rev=3,
            build=lambda current: lifecycle.reopen(current, "worker", "why"))
        self.assertIsNone(qs._message_by_id(current))
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_finish_loses_race_to_withdrawal(self):
        store = self.make_store(queues_for(), _attestation())
        key = store.create(idempotency_key="k", title="T", actor="worker")["record"]["work_item"]["id"]
        store.transition(key, expected_rev=1, status="dropped", actor="worker", reason="bye")
        qs = QueueStore(store.root, store.queues)
        source = Source.bind(qs._message_by_id(notices.message_id("nq", key, 2)), "nack")
        store.transition(key, expected_rev=2, status="done", actor="worker",
                         reason="fix", evidence={"statement": "verified"})
        token = source.token("worker")
        self.assertFalse(source.append(qs, "worker", token))
        self.assertIsNone(qs._message_by_id(token[:32]))

    def test_requires_host_ack_removal(self):
        queues = dict(queues_for())
        queues["nack"] = replace(queues["nack"], remove=())
        store = self.make_store(queues)
        seed = store.create(idempotency_key="k", title="T", actor="worker")["record"]["work_item"]
        with self.assertRaises(Denied):
            store.transition(seed["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

class ResolutionNoticeTests(unittest.TestCase):
    def make_store(self, queues):
        from types import SimpleNamespace
        tmp = tempfile.TemporaryDirectory(prefix="mizu-resolutions-")
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        (root / "locks").mkdir(parents=True, exist_ok=True)
        project = work_store_project(root, queues, snapshots=SimpleNamespace(root=root))
        return QueueWorkStore(project, queues=queues)

    def res_queues(self, holder="worker", qname="rq", aname="rack", extra=None, bad=None):
        schema = {
            "item": {"type": "string", "required": True},
            "rev": {"type": "integer", "required": True},
            "work_resolution": {"type": "string", "required": True, "max": 8192},
            "holder": {"type": "string", "required": True, "values": [holder]},
        }
        if extra:
            schema.update(extra)
        spec = {"write": ["host"], "read": ["host", f"role:{holder}"], "wake": [f"role:{holder}"],
                "retain_days": 0, "replace": [], "remove": ["host"],
                "until_ack": True, "ack_queue": aname, "schema": schema}
        if bad:
            spec.update(bad)
        raw = {qname: spec,
               aname: {"write": ["host"], "read": ["host", f"role:{holder}"],
                        "retain_days": 0, "remove": ["host"], "schema": ACK_SCHEMA}}
        return {HISTORY_QUEUE: _HISTORY_DECL, **parse_queues(raw)}

    def block_object_wait(self, store, key, subject_id, actor="worker"):
        waiter = store.create(idempotency_key=key, title="W", actor=actor)["record"]["work_item"]
        return store.transition(waiter["id"], expected_rev=1, status="blocked", actor=actor,
                                wait={"kind": "object_resolved",
                                      "subject": {"type": "work_item", "id": subject_id}})

    def drop_subject(self, store, key="subj"):
        subj = store.create(idempotency_key=key, title="S", actor="worker")["record"]["work_item"]
        return store.transition(subj["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")

    def auto_resolve(self, store, blocked):
        from mizu_development.wait_resolutions import EVALUATORS, resolve_locked
        return resolve_locked(store, blocked["id"], blocked["rev"], blocked["holder"],
                                  lambda: EVALUATORS)

    def test_publish_and_deterministic_helper(self):
        store = self.make_store(self.res_queues())
        subj = self.drop_subject(store)
        blocked = self.block_object_wait(store, "w1", subj["id"])
        with self.assertRaisesRegex(Denied, "positive integer"):
            self.auto_resolve(store, {**blocked, "rev": float(blocked["rev"])})
        with patch("mizu_development.work_history.MAX_EVENT_BYTES", len(canonical(blocked))), \
                self.assertRaisesRegex(LimitExceeded, "event exceeds byte bound"):
            self.auto_resolve(store, blocked)
        self.assertEqual(store.current(blocked["id"]), blocked)
        self.assertFalse((store.root / notices.INTENT_NAME).exists())
        opened = self.auto_resolve(store, blocked)
        self.assertEqual(opened["status"], "open")
        self.assertIn("wait_resolution", opened)
        qs = QueueStore(store.root, store.queues)
        mid = notices.message_id("rq", opened["id"], opened["rev"])
        self.assertIsNotNone(qs._message_by_id(mid))
        body = qs._message_by_id(mid)["body"]
        self.assertEqual((body["item"], body["rev"], body["holder"]),
                         (opened["id"], opened["rev"], "worker"))
        self.assertEqual(body["work_resolution"], canonical(opened["wait_resolution"]).decode())
        self.assertEqual(json.loads(body["work_resolution"]), opened["wait_resolution"])
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_fail_closed_without_matching_route(self):
        # No routes at all: automatic resolution must fail, record stays blocked.
        store = self.make_store({HISTORY_QUEUE: _HISTORY_DECL})
        subj = self.drop_subject(store)
        blocked = self.block_object_wait(store, "w1", subj["id"])
        with self.assertRaises(Denied):
            self.auto_resolve(store, blocked)
        self.assertEqual(store.current(blocked["id"])["rev"], blocked["rev"])
        self.assertFalse((store.root / notices.INTENT_NAME).exists())
        # Wrong holder route: no match for the resolving holder.
        store = self.make_store(self.res_queues(holder="reviewer"))
        subj = self.drop_subject(store, key="s2")
        blocked = self.block_object_wait(store, "w2", subj["id"], actor="worker")
        with self.assertRaises(Denied):
            self.auto_resolve(store, blocked)
        self.assertEqual(store.current(blocked["id"])["rev"], blocked["rev"])
        self.assertFalse((store.root / notices.INTENT_NAME).exists())
        # Unrelated terminal transition without a proof never fails.
        item = store.create(idempotency_key="u1", title="U", actor="worker")["record"]["work_item"]
        dropped = store.transition(item["id"], expected_rev=1, status="dropped", actor="worker", reason="bye")
        self.assertEqual(dropped["status"], "dropped")
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_withdrawn_on_next_transition(self):
        store = self.make_store(self.res_queues())
        subj = self.drop_subject(store)
        blocked = self.block_object_wait(store, "w1", subj["id"])
        opened = self.auto_resolve(store, blocked)
        qs = QueueStore(store.root, store.queues)
        mid = notices.message_id("rq", opened["id"], opened["rev"])
        self.assertIsNotNone(qs._message_by_id(mid))
        doing = store.transition(opened["id"], expected_rev=opened["rev"], status="doing", actor="worker")
        self.assertEqual(doing["status"], "doing")
        self.assertIsNone(qs._message_by_id(mid))
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_crash_restart_replays_and_clears(self):
        store = self.make_store(self.res_queues())
        subj = self.drop_subject(store)
        blocked = self.block_object_wait(store, "w1", subj["id"])
        real_append = QueueStore.append
        def crash_once(self, queue, body, actor, **kwargs):
            if queue == "rq":
                raise Denied("simulated crash before publish")
            return real_append(self, queue, body, actor, **kwargs)
        with patch.object(QueueStore, "append", crash_once):
            with self.assertRaises(Denied):
                self.auto_resolve(store, blocked)
        opened = store.current(blocked["id"])
        self.assertEqual(opened["status"], "open")
        self.assertIn("wait_resolution", opened)
        self.assertTrue((store.root / notices.INTENT_NAME).exists())
        mid = notices.message_id("rq", opened["id"], opened["rev"])
        self.assertIsNone(QueueStore(store.root, store.queues)._message_by_id(mid))
        notices.recover(store)
        self.assertIsNotNone(QueueStore(store.root, store.queues)._message_by_id(mid))
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_preflight_before_commit(self):
        bad_queues = [
            self.res_queues(bad={"write": ["role:worker", "host"]}),
            self.res_queues(extra={"work_resolution": {"type": "string", "required": True, "max": 100}}),
            self.res_queues(extra={"holder": {"type": "string", "required": True}}),
            self.res_queues(extra={"holder": {"type": "string", "required": True,
                                              "values": ["worker", "reviewer"]}}),
            self.res_queues(bad={"read": ["host", "role:worker", "role:reviewer"]}),
            self.res_queues(bad={"retain_days": 1}),
        ]
        for queues in bad_queues:
            store = self.make_store(self.res_queues())
            subj = self.drop_subject(store)
            blocked = self.block_object_wait(store, "k", subj["id"])
            store.queues = queues
            with self.assertRaises(Denied):
                self.auto_resolve(store, blocked)
            self.assertEqual(store.current(blocked["id"])["rev"], blocked["rev"])
            self.assertFalse((store.root / notices.INTENT_NAME).exists())
        # Duplicate holder routes are rejected together.
        dup = {**self.res_queues(qname="rq1", aname="rack1"),
               **self.res_queues(qname="rq2", aname="rack2")}
        store = self.make_store(self.res_queues())
        subj = self.drop_subject(store)
        blocked = self.block_object_wait(store, "k", subj["id"])
        store.queues = dup
        with self.assertRaises(Denied):
            self.auto_resolve(store, blocked)
        self.assertFalse((store.root / notices.INTENT_NAME).exists())

    def test_no_seed_read_when_only_resolutions(self):
        store = self.make_store(self.res_queues())
        subj = self.drop_subject(store)
        blocked = self.block_object_wait(store, "w1", subj["id"])
        with patch.object(policy, "_creator", side_effect=AssertionError):
            opened = self.auto_resolve(store, blocked)
        self.assertIn("wait_resolution", opened)
        qs = QueueStore(store.root, store.queues)
        self.assertIsNotNone(qs._message_by_id(notices.message_id("rq", opened["id"], opened["rev"])))

    def test_retirement_withdraws_resolution(self):
        from mizu_development import work_history as wi
        store = self.make_store(self.res_queues())
        subj = self.drop_subject(store)
        blocked = self.block_object_wait(store, "w1", subj["id"])
        from mizu_development import work_queue_store
        with patch.object(wi, "MAX_REVISIONS", 3), patch.object(work_queue_store, "MAX_REVISIONS", 3):
            resealed = self.auto_resolve(store, blocked)
            self.assertEqual(resealed["rev"], 3)
            qs = QueueStore(store.root, store.queues)
            mid = notices.message_id("rq", resealed["id"], resealed["rev"])
            self.assertIsNotNone(qs._message_by_id(mid))
            retired = store.transition(resealed["id"], expected_rev=3, status="dropped",
                                       actor="worker", reason="exhausted")
            self.assertEqual(retired["status"], "dropped")
            self.assertIsNone(qs._message_by_id(mid))
            self.assertFalse((store.root / notices.INTENT_NAME).exists())




if __name__ == "__main__":
    unittest.main()
