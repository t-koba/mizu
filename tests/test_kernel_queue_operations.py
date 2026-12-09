"""Operation facts, identity lifetimes, and bounded replay independent of bodies."""
import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import support  # noqa: F401
from mizu.errors import Busy, ConfigError, Denied
from mizu.fs import atomic_write, canonical, digest
from mizu.kernel import QueueStore, parse_queues
from mizu.kernel import queues as kernel
from mizu.kernel.queue_query import query_queue


def at(day):
    return f"2026-04-{day:02d}T00:00:00+00:00"


def ident(number):
    return f"{number:032x}"


class QueueOperations(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.configure()

    def configure(self, **options):
        spec = {"write": ["host"], "read": ["host", "role:*"], "remove": ["host"],
                "operation_retain_days": 2}
        self.store = QueueStore(self.root, parse_queues({"notes": spec | options, "counted": {
            **spec, "retain_last": 1,
        }}))

    def append(self, number, day=1, *, queue="notes", body=None, **options):
        return self.store.append(queue, {"n": number} if body is None else body, "host",
                                 id=ident(number), now=at(day), **options)

    def read(self, day, queue="notes"):
        return self.store.read(queue, "host", cursor=0, now=at(day))["messages"]

    def remove(self, number, day=1):
        return self.store.remove(ident(number), "host", now=at(day))

    def path(self, *parts):
        return self.root.joinpath("queues", *parts)

    def reopen(self):
        self.store = QueueStore(self.root, self.store.queues)

    def test_removal_binding_declaration_requires_a_boolean(self):
        self.assertIs(self.store.queues["notes"].removal_binding, False)
        for enabled in (True, False):
            self.configure(removal_binding=enabled)
            self.assertIs(self.store.queues["notes"].removal_binding, enabled)
        for invalid in (0, 1, "true", None):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ConfigError, "removal_binding"):
                self.configure(removal_binding=invalid)

    def test_removal_binding_preserves_exact_source_and_delivery(self):
        self.configure(removal_binding=True, write=["host", "role:writer"])
        self.append(1)
        self.append(2)
        body = {"z": "猫", "a": [True, 1]}
        refs = [ident(2), ident(1)]
        target = self.store.append("notes", body, "role:writer", id=ident(3), refs=refs,
                                   deliver_at=at(2), now=at(1))
        reply = self.append(4, refs=[target["id"]])
        binding = {"author": "role:writer", "body_digest": digest(canonical(body)),
                   "refs_digest": digest(canonical(refs)), "deliver_at": at(2)}
        fact = {"by": "host", "at": at(1), "id": ident(3), "binding": binding}
        expected = {"id": ident(3), "seq": target["seq"], "queue": "notes", "removed": fact}
        self.assertEqual(self.remove(3), expected)
        self.assertEqual(self.store.message(ident(3), "role:reader", now=at(1)), expected)
        self.assertIn(expected, self.read(1))
        self.assertEqual(self.store.refs(reply["id"], "from", "host", now=at(1))["messages"], [expected])
        with self.assertRaises(Denied):
            self.store.message(ident(3), "operator", now=at(1))

        fact_path = self.path("notes", "removed", f"{target['seq']:020d}.json")
        self.assertEqual(json.loads(fact_path.read_bytes()), fact)
        legacy_binding = {key: value for key, value in binding.items() if key != "deliver_at"}
        legacy_fact = fact | {"binding": legacy_binding}
        atomic_write(fact_path, canonical(legacy_fact))
        self.assertEqual(self.store.message(ident(3), "role:reader", now=at(1)),
                         {"id": ident(3), "seq": target["seq"], "queue": "notes",
                          "removed": legacy_fact})
        for invalid in (None, binding | {"author": "role:*"}, binding | {"refs_digest": "A" * 64},
                        binding | {"deliver_at": "not-an-instant"}, binding | {"extra": "field"}):
            with self.subTest(invalid=invalid):
                atomic_write(fact_path, canonical(fact | {"binding": invalid}))
                with self.assertRaises(Denied):
                    self.store.message(ident(3), "host", now=at(1))

    def test_bound_removal_replay_rejects_tampering_after_body_unlink(self):
        self.configure(removal_binding=True)
        message = self.append(1)
        with (patch.object(self.store, "_remove_delivery", side_effect=OSError("after unlink")),
              self.assertRaisesRegex(OSError, "after unlink")):
            self.remove(1)
        seq = message["seq"]
        self.assertFalse(self.path("notes", "messages", f"{seq:020d}.json").exists())
        intent_path = self.path("intent.json")
        raw = intent_path.read_bytes()
        intent = json.loads(raw)
        fact = intent["removed"]
        binding = fact["binding"]
        other_body = {"n": 2}
        changed_fact = fact | {"binding": binding | {"body_digest": digest(canonical(other_body))}}
        changed_delivery = fact | {"binding": binding | {"deliver_at": at(2)}}
        cases = (
            (intent | {"removed": fact | {"binding": None}}, "Corrupt queue removal binding"),
            (intent | {"removed": changed_fact}, "invalid binding"),
            (intent | {"removed": changed_delivery}, "invalid binding"),
            ({key: value for key, value in intent.items() if key != "operation"}, "invalid binding"),
            (intent | {"removed": {key: value for key, value in fact.items() if key != "binding"}},
             "Operation record does not match its intent"),
            (intent | {"removed": changed_fact, "message": message | {"body": other_body}},
             "Operation record does not match its intent"),
        )
        # Replay uses the committed intent, even if the queue no longer opts in.
        self.configure(removal_binding=False)
        for tampered, error in cases:
            with self.subTest(error=error):
                atomic_write(intent_path, canonical(tampered))
                with self.assertRaisesRegex(Denied, error):
                    self.store.message(ident(1), "host", now=at(1))
        atomic_write(intent_path, raw)
        self.assertEqual(self.store.message(ident(1), "host", now=at(1))["removed"], fact)
        self.assertFalse(intent_path.exists())
        self.assertEqual(self.store._operation_state("notes")["head"], 2)

    def test_legacy_removals_do_not_acquire_a_binding_on_replay(self):
        for number, has_operation in enumerate((True, False), 1):
            with self.subTest(has_operation=has_operation):
                self.configure(removal_binding=False)
                message = self.append(number)
                with (patch.object(self.store, "_recover_remove", side_effect=OSError("after intent")),
                      self.assertRaisesRegex(OSError, "after intent")):
                    self.remove(number)
                intent_path = self.path("intent.json")
                if not has_operation:
                    intent = json.loads(intent_path.read_bytes())
                    del intent["operation"]
                    atomic_write(intent_path, canonical(intent))
                self.configure(removal_binding=True)
                fact = {"by": "host", "at": at(1), "id": message["id"]}
                self.assertEqual(self.store.message(message["id"], "host", now=at(1))["removed"], fact)
                self.assertFalse(intent_path.exists())

    def test_independent_policy_and_exact_receipt_after_count_prune(self):
        spec = {"write": ["host"], "read": ["host"], "retain_last": 1}
        self.assertEqual(parse_queues({"notes": spec})["notes"].operation_retain_days, 30)
        for invalid in (True, 0, -1, 10**10):
            with self.subTest(invalid=invalid), self.assertRaises(ConfigError):
                parse_queues({"notes": {**spec, "operation_retain_days": invalid}})
        original = self.append(1, queue="counted", body={"v": 1, "other": []})
        self.append(2, queue="counted")
        self.assertIsNone(self.store._message("counted", original["seq"]))
        receipt = self.append(1, day=2, queue="counted", body={"other": [], "v": 1})
        self.assertEqual(receipt, {"operation": 1, "kind": "append", "id": ident(1),
                                  "queue": "counted", "seq": 1, "at": at(1)})
        with self.assertRaisesRegex(Denied, "different content"):
            self.append(1, day=2, queue="counted", body={"other": [], "v": True})
        self.assertEqual(self.append(1, day=3, queue="counted")["seq"], 3)
        self.assertFalse(self.path("counted", "operations", f"{1:020d}.json").exists())

    def test_operation_expires_first_with_live_body_and_monotonic_head(self):
        original = self.append(1, day=2)
        newer = self.append(2, day=1, replaces=ident(1))
        facts = [self.store._operation_fact("notes", seq) for seq in (1, 2)]
        self.assertEqual([(f["operation"], f["kind"], f["at"]) for f in facts],
                         [(1, "append", at(2)), (2, "replace", at(2))])
        self.assertTrue(all("body" not in f and len(f["fingerprint"]) == 64 for f in facts))
        self.assertEqual([m["id"] for m in self.read(4)], [ident(1), ident(2)])
        self.assertEqual(list(self.path("notes", "operations").iterdir()), [])
        self.assertEqual(self.append(1, day=4), {**original, "replaced_by": newer["id"]})
        with self.assertRaisesRegex(Denied, "different content"):
            self.append(1, day=4, body={"n": 2})
        self.remove(2, day=1)
        removal = self.store._operation_fact("notes", 3)
        self.assertEqual((removal["kind"], removal["at"], removal["seq"]), ("remove", at(2), 2))

    def test_retry_after_ref_and_replacement_target_loss_and_exact_conflict(self):
        self.append(1)
        self.append(2)
        request = {"replaces": ident(1), "refs": [ident(2)]}
        original = self.append(3, **request)
        self.remove(1)
        self.remove(2)
        self.assertEqual(self.append(3, **request), original)
        self.remove(3)
        receipt = self.append(3, **request)
        self.assertEqual((receipt["operation"], receipt["kind"], receipt["seq"]), (3, "replace", 3))
        self.assertEqual((receipt["predecessor_id"], receipt["predecessor_seq"]),
                         (ident(1), 1))
        with self.assertRaisesRegex(Denied, "different content"):
            self.append(3, replaces=ident(2), refs=[ident(1)])
        self.assertEqual(self.store._operation_state("notes")["head"], 6)

    def test_replacement_operation_retains_predecessor_after_body_and_index_cleanup(self):
        marker = "operation-target-body-marker"
        predecessor = self.append(1, body={"payload": marker})
        replacement = self.append(2, replaces=predecessor["id"])
        operation = self.store._id_pointer(replacement["id"])["operation"]
        self.remove(1)
        self.remove(2)

        fact = self.store._operation_fact("notes", operation)
        self.assertEqual((fact["version"], fact["kind"], fact["predecessor_id"],
                          fact["predecessor_seq"]),
                         (1, "replace", predecessor["id"], predecessor["seq"]))
        self.assertIsNone(self.store._message_by_id(predecessor["id"]))
        self.assertIsNone(self.store._message_by_id(replacement["id"]))
        self.assertIsNone(self.store._message("notes", predecessor["seq"]))
        self.assertIsNone(self.store._message("notes", replacement["seq"]))
        self.assertIsNone(self.store._replaced_by("notes", predecessor["seq"]))
        self.assertFalse(self.store._replacement_holds(predecessor["id"]))
        self.assertFalse(self.store._replacement_holds(replacement["id"]))
        self.assertNotIn("body", fact)
        self.assertNotIn(marker, repr(fact))
        receipt = self.append(2, replaces=predecessor["id"])
        self.assertEqual((receipt["predecessor_id"], receipt["predecessor_seq"]),
                         (predecessor["id"], predecessor["seq"]))
        self.assertFalse(any(marker.encode() in path.read_bytes()
                             for path in self.root.rglob("*") if path.is_file()))

    def test_legacy_replacement_operation_does_not_infer_missing_predecessor(self):
        predecessor = self.append(1)
        replacement = self.append(2, replaces=predecessor["id"])
        path = self.path("notes", "operations", f"{replacement['seq']:020d}.json")
        fact = json.loads(path.read_text(encoding="utf-8"))
        for key in ("version", "predecessor_id", "predecessor_seq"):
            fact.pop(key, None)
        atomic_write(path, canonical(fact))

        self.remove(1)
        self.remove(2)
        retained = self.store._operation_fact("notes", replacement["seq"])
        self.assertNotIn("predecessor_id", retained)
        self.assertNotIn("predecessor_seq", retained)
        self.assertNotIn("version", retained)
        self.assertIsNone(self.store._message_by_id(predecessor["id"]))
        self.assertFalse(self.store._replacement_holds(predecessor["id"]))
        receipt = self.append(2, replaces=predecessor["id"])
        self.assertNotIn("predecessor_id", receipt)
        self.assertNotIn("predecessor_seq", receipt)

    def test_retained_retry_rejects_predecessor_identity_not_matching_request(self):
        predecessor = self.append(1)
        replacement = self.append(2, replaces=predecessor["id"])
        self.remove(1)
        self.remove(2)
        path = self.path("notes", "operations", f"{replacement['seq']:020d}.json")
        fact = json.loads(path.read_text(encoding="utf-8"))
        fact["predecessor_id"] = ident(9)
        atomic_write(path, canonical(fact))

        with self.assertRaisesRegex(Denied, "does not match its request"):
            self.append(2, replaces=predecessor["id"])

    def test_replacement_operation_rejects_partial_predecessor_metadata(self):
        predecessor = self.append(1)
        replacement = self.append(2, replaces=predecessor["id"])
        path = self.path("notes", "operations", f"{replacement['seq']:020d}.json")
        fact = json.loads(path.read_text(encoding="utf-8"))
        fact.pop("predecessor_seq")
        atomic_write(path, canonical(fact))
        with self.assertRaisesRegex(Denied, "Corrupt queue operation record"):
            self.store._operation_fact("notes", replacement["seq"])

    def test_replacement_replay_rejects_a_different_predecessor_sequence(self):
        self.append(0)
        predecessor = self.append(1)
        write = kernel.atomic_write

        def interrupt(path, *args, **kwargs):
            write(path, *args, **kwargs)
            if path.parent.name == "operations":
                raise OSError("after operation record")

        with (patch.object(kernel, "atomic_write", side_effect=interrupt),
              self.assertRaisesRegex(OSError, "after operation record")):
            self.append(2, replaces=predecessor["id"])
        intent_path = self.path("intent.json")
        intent = json.loads(intent_path.read_text(encoding="utf-8"))
        intent["operation"]["predecessor_seq"] = 1
        atomic_write(intent_path, canonical(intent))
        self.reopen()
        with self.assertRaisesRegex(Denied, "does not match its predecessor"):
            self.read(1)

    def test_ref_and_replacement_dependencies_hold_both_ends_until_body_goes(self):
        self.append(1)
        self.append(2, refs=[ident(1)])
        self.remove(1)
        self.read(3)
        self.assertEqual(self.store.refs(ident(1), "to", "host", now=at(3))["messages"][0]["id"], ident(2))
        self.assertEqual(self.store.refs(ident(2), "from", "host", now=at(3))["messages"][0]["id"], ident(1))
        with self.assertRaisesRegex(Denied, "reserved"):
            self.append(1, day=3)
        self.remove(2, day=3)
        self.assertGreater(self.append(1, day=3)["seq"], 2)
        self.assertEqual(self.store._refs_to(ident(1)), [])

        for first, second, victim, day in ((10, 11, 10, 4), (20, 21, 21, 7)):
            with self.subTest(victim=victim):
                old = self.append(first, day=day)
                new = self.append(second, day=day, replaces=old["id"])
                survivor = first + second - victim
                self.remove(victim, day=day)
                self.read(day + 2)
                view = self.store.message(ident(survivor), "host", now=at(day + 2))
                self.assertEqual(view["replaces" if victim == first else "replaced_by"], ident(victim))
                with self.assertRaisesRegex(Denied, "reserved"):
                    self.append(victim, day=day + 2)
                self.remove(survivor, day=day + 2)
                self.assertGreater(self.append(victim, day=day + 2)["seq"], new["seq"])

    def test_generated_replacement_id_stays_reserved_after_ordinary_body_prune(self):
        self.store = QueueStore(self.root, parse_queues({
            "notes": {"write": ["host"], "read": ["host"], "retain_days": 1,
                      "operation_retain_days": 2},
            "refs": {"write": ["host"], "read": ["host"], "remove": ["host"]},
        }))
        self.append(1)
        referrer = self.append(2, queue="refs", refs=[ident(1)])
        child = self.store.append("notes", {}, "host", replaces=ident(1), now=at(1))
        self.read(2)  # ref pins the old body but does not prevent pruning the new one
        self.assertIsNone(self.store._message("notes", child["seq"]))
        self.assertEqual(self.read(3)[0]["replaced_by"], child["id"])
        with self.assertRaisesRegex(Denied, "reserved"):
            self.store.append("notes", {}, "host", id=child["id"], now=at(3))
        self.remove(2, day=3)
        self.assertEqual(self.store._refs_to(referrer["refs"][0]), [])
        self.read(3)  # retire the old body and thus its exact replaced_by dependency
        self.assertEqual(self.store.append("notes", {}, "host", id=child["id"], now=at(3))["seq"], 3)

    def test_removed_reference_pin_does_not_follow_reused_message_id(self):
        target = self.append(1)
        removed = self.append(2, refs=[target["id"]])
        self.remove(2)
        self.remove(1)
        pointer = self.store._id_pointer(removed["id"])
        self.assertEqual(pointer["retained_refs"], [[target["id"], "notes", target["seq"]]])

        state = self.store._operation_state("notes")
        state["floor"] = state["head"]  # Model elapsed operation retention.
        stamp = dt.datetime.fromisoformat(at(5))
        age = dt.timedelta(days=2)
        self.assertTrue(self.store._retire_tombstone(
            "notes", target["seq"], target["id"], state, stamp, age))
        self.assertIsNone(self.store._id_pointer(target["id"]))

        # A new queue slot reuses the id. The old removal pin names the prior
        # slot, so it cannot keep the removed message or its fact alive.
        replacement_seq = target["seq"] + 2
        atomic_write(self.path("ids", target["id"] + ".json"), canonical({
            "queue": "notes", "seq": replacement_seq,
        }))
        self.assertTrue(self.store._retire_tombstone(
            "notes", removed["seq"], removed["id"], state, stamp, age))
        self.assertIsNone(self.store._removed("notes", removed["seq"]))
        self.assertEqual(self.store._id_pointer(target["id"]), {
            "queue": "notes", "seq": replacement_seq,
        })

    def test_tombstone_sweep_is_bounded_and_visits_eligible_ids_behind_holds(self):
        for number in range(1, 5):
            self.append(number)
        self.append(9, refs=[ident(n) for n in range(1, 4)])
        for number in range(1, 5):
            self.remove(number)
        with (patch.object(kernel, "MAX_RETENTION_SCAN", 4),
              patch.object(self.store, "_retire_tombstone", wraps=self.store._retire_tombstone) as sweep,
              patch.object(self.store, "_operation_fact", wraps=self.store._operation_fact) as facts):
            # First expire the nine facts in order, then visit every tombstone
            # even if filesystem order always presents the pinned ids first.
            for _ in range(13):
                sweep.reset_mock()
                facts.reset_mock()
                self.read(3)
                self.assertLessEqual(sweep.call_count, 1)
                # One expiry candidate and up to two pointer facts for that slot.
                self.assertLessEqual(facts.call_count, 3)
        self.assertIsNone(self.store._id_pointer(ident(4)))
        self.assertTrue(all(self.store._id_pointer(ident(n)) is not None for n in range(1, 4)))

    def test_expired_removal_writes_exact_proof_and_stales_query_on_replay(self):
        self.append(1)
        self.append(2)
        self.remove(2)
        self.append(3, day=2)
        query = {"select": ["seq", "removed"], "limit": 1, "count": True}
        with patch("mizu.kernel.queue_query.now", return_value=at(2)):
            first = query_queue(self.store, "notes", "host", query=query)
        self.assertEqual(first["rows"], [{"seq": 3, "removed": False}])
        self.assertIsNotNone(first["next"])
        real = self.store._record_pruned

        def crash_after_proof(queue, seq):
            real(queue, seq)
            raise OSError("after exact proof")

        with (patch.object(self.store, "_record_pruned", side_effect=crash_after_proof),
              self.assertRaisesRegex(OSError, "after exact proof")):
            self.read(3)
        self.assertTrue(self.store._pruned("notes", 2))
        self.assertIsNotNone(self.store._removed("notes", 2))
        self.reopen()
        with patch("mizu.kernel.queue_query.now", return_value=at(3)):
            with self.assertRaisesRegex(Denied, "stale"):
                query_queue(self.store, "notes", "host", query=query, cursor=first["next"])
            final = query_queue(self.store, "notes", "host", query={**query, "limit": 5})
            self.assertEqual((final["rows"], final["count"]),
                             ([{"seq": 3, "removed": False}, {"seq": 1, "removed": False}], 2))
            # A nearby undocumented hole is not licensed by that proof.
            self.path("notes", "messages", f"{1:020d}.json").unlink()
            with self.assertRaisesRegex(Denied, "sequence gap at 1"):
                query_queue(self.store, "notes", "host", query=query | {"limit": 5})

    def test_append_and_remove_replay_once_after_operation_record_write(self):
        write = kernel.atomic_write

        def interrupt(path, *args, **kwargs):
            write(path, *args, **kwargs)
            if path.parent.name == "operations":
                raise OSError("after operation record")

        self.append(1)
        with patch.object(kernel, "atomic_write", side_effect=interrupt):
            with self.assertRaisesRegex(OSError, "after operation record"):
                self.append(2, replaces=ident(1), refs=[ident(1)])
        self.reopen()
        rows = self.read(1)
        self.assertEqual(rows[0]["replaced_by"], ident(2))
        self.assertEqual([entry["id"] for entry in self.store._refs_to(ident(1))], [ident(2)])
        self.assertTrue(self.store.delivered("notes", 2, "host"))
        self.assertEqual(self.store._operation_state("notes")["head"], 2)
        with patch.object(kernel, "atomic_write", side_effect=interrupt):
            with self.assertRaisesRegex(OSError, "after operation record"):
                self.remove(2)
        self.reopen()
        removed = self.store.message(ident(2), "host", now=at(1))
        self.assertIn("removed", removed)
        self.assertNotIn("body", removed)
        self.assertEqual(self.store._refs_to(ident(1)), [])
        self.assertFalse(self.store.delivered("notes", 2, "host"))
        self.assertEqual(self.store._operation_state("notes")["head"], 3)
        self.assertFalse(self.path("intent.json").exists())

    def test_operation_range_replays_unlink_and_missing_unlicensed_fact_fails(self):
        self.append(1)
        self.append(2)
        self.append(3, day=2)
        unlink = Path.unlink
        second = self.path("notes", "operations", f"{2:020d}.json")

        def interrupt(path, *args, **kwargs):
            if path == second:
                raise OSError("during operation compaction")
            return unlink(path, *args, **kwargs)

        with (patch.object(Path, "unlink", interrupt),
              self.assertRaisesRegex(OSError, "during operation compaction")):
            self.read(3)
        self.assertEqual(self.store._operation_state("notes")["compact_from"], 1)
        self.reopen()
        self.read(3)
        self.assertFalse(second.exists())
        self.assertNotIn("compact_from", self.store._operation_state("notes"))
        self.path("notes", "operations", f"{3:020d}.json").unlink()
        with self.assertRaisesRegex(Denied, "Corrupt queue operation record"):
            self.read(4)
        self.assertEqual(self.store._operation_state("notes")["floor"], 2)

    def test_idle_identity_migration_owner_creates_no_queue_state(self):
        root = self.root / "idle-migration"
        store = QueueStore(root, self.store.queues)
        self.assertTrue(store.maintain_identity_migration(now=at(1)))
        self.assertFalse((root / "queues").exists())
        self.assertFalse((root / "locks").exists())

    def test_identity_migration_owner_rejects_unsafe_queue_root(self):
        root = self.root / "unsafe-queue-root"
        root.mkdir()
        marker = root / "queues"
        marker.write_text("leave unchanged", encoding="utf-8")
        store = QueueStore(root, self.store.queues)
        with self.assertRaisesRegex(Denied, "Unsafe queue metadata directory"):
            store.maintain_identity_migration(now=at(1))
        self.assertEqual(marker.read_text(encoding="utf-8"), "leave unchanged")

    def test_identity_migration_owner_progresses_without_queue_traffic(self):
        self.legacy()
        status = self.store.identity_migration_status()
        self.assertEqual(status["status"], "pending")
        self.assertEqual(status["progress"]["phase"], "not_started")

        with patch.object(kernel, "MAX_RETENTION_SCAN", 8):
            done = False
            for steps in range(1, 13):
                done = self.store.maintain_identity_migration(now=at(2))
                status = self.store.identity_migration_status()
                if done:
                    break
                self.assertEqual(status["status"], "pending")
                self.assertIn("next_sequence_by_queue", status["progress"])
        self.assertTrue(done)
        self.assertGreater(steps, 1)
        self.assertEqual(status, {"status": "complete", "progress": None})
        self.assertFalse(self.store._is_migration_pending())

    def test_completed_identity_migration_does_not_bind_queue_set(self):
        root = self.root / "removed-declaration"
        spec = {"write": ["host"], "read": ["host"]}
        original = QueueStore(root, parse_queues({"active": spec, "unused": spec}))
        original.append("active", {"n": 1}, "host", id=ident(1), now=at(1))
        marker = root / "queues" / "identity-migration.json"
        state = json.loads(marker.read_text())
        self.assertTrue(state["done"])
        # Model a completed marker written by the previous format, which kept
        # the roster after discovery finished.
        state["scan"] = {"active": 1, "unused": 1}
        atomic_write(marker, canonical(state))

        reopened = QueueStore(root, parse_queues({"active": spec}))
        self.assertEqual([row["id"] for row in reopened.read("active", "host", cursor=0, now=at(1))["messages"]],
                         [ident(1)])
        self.assertEqual(reopened.append("active", {"n": 2}, "host", id=ident(2), now=at(1))["seq"], 2)
        with self.assertRaisesRegex(Denied, "Undeclared queue"):
            reopened.read("unused", "host", now=at(1))
        self.assertEqual(json.loads(marker.read_text()), {"at": at(1), "done": True})
        self.assertFalse((root / "queues" / "unused").exists())

    def test_unfinished_identity_migration_rejects_removed_declaration(self):
        root = self.root / "unfinished-declaration"
        spec = {"write": ["host"], "read": ["host"]}
        original = QueueStore(root, parse_queues({"active": spec, "unused": spec}))
        original.append("active", {"n": 1}, "host", id=ident(1), now=at(1))
        marker = root / "queues" / "identity-migration.json"
        state = json.loads(marker.read_text())
        atomic_write(marker, canonical({"at": state["at"], "done": False,
                                        "scan": {"active": 1, "unused": 1}}))

        reopened = QueueStore(root, parse_queues({"active": spec}))
        with self.assertRaisesRegex(Denied, "Corrupt queue identity migration"):
            reopened.append("active", {"n": 2}, "host", id=ident(2), now=at(1))
        self.assertEqual(reopened._head("active"), 1)
        self.assertEqual(reopened._message("active", 1)["id"], ident(1))

    def test_live_reference_to_removed_queue_stays_fail_closed(self):
        root = self.root / "referenced-declaration"
        spec = {"write": ["host"], "read": ["host"]}
        original = QueueStore(root, parse_queues({"active": spec, "unused": spec}))
        original.append("unused", {"n": 1}, "host", id=ident(1), now=at(1))
        original.append("active", {"n": 2}, "host", id=ident(2), refs=[ident(1)], now=at(1))

        reopened = QueueStore(root, parse_queues({"active": spec}))
        reopened.append("active", {"n": 3}, "host", id=ident(3), now=at(1))
        with self.assertRaisesRegex(Denied, "Undeclared queue"):
            reopened.append("active", {"n": 4}, "host", id=ident(4), refs=[ident(1)], now=at(1))
        self.assertEqual(reopened._head("active"), 2)

    def test_legacy_retirement_bounds_undeclared_intents_per_pass(self):
        root = self.root / "legacy-retirement"
        spec = {"write": ["host"], "read": ["host"]}
        original = QueueStore(root, parse_queues({"notes": spec, "removed": spec}))
        note = original.append("notes", {"n": 1}, "host", id=ident(1), now=at(1))
        target = original.append("removed", {"n": 2}, "host", id=ident(2), now=at(1))
        target_pointer = original._id_pointer(target["id"])
        store = QueueStore(root, parse_queues({"notes": spec}))
        legacy = root / "queues" / "retire"
        legacy.mkdir(parents=True)
        ordinary = legacy / "head.json"
        ordinary.write_bytes(b"ordinary queue data")
        expected = {}
        for number in range(100):
            message_id = target["id"] if number == 0 else ident(1000 + number)
            seq = target["seq"] if number == 0 else number + 1
            record = {"id": message_id, "queue": "removed", "seq": seq,
                      "id_generated": number != 0, "refs": [], "pruned": False}
            raw = canonical(record)
            (legacy / f"{message_id}.json").write_bytes(raw)
            expected[f"{message_id}.json"] = raw

        for remaining in range(100, 0, -1):
            with patch.object(store, "_read_retire_intent",
                              wraps=store._read_retire_intent) as read:
                self.assertEqual(store._reconcile_retirements(limit=1), 1)
                self.assertEqual(read.call_count, 1)
            candidates = [path for path in legacy.iterdir()
                          if path.suffix == ".json" and path.stem != "head"]
            self.assertEqual(len(candidates), remaining - 1)

        self.assertEqual(ordinary.read_bytes(), b"ordinary queue data")
        first, second, _ = store._retire_directories()
        moved = {path.name: path.read_bytes() for directory in (first, second) if directory.exists()
                 for path in directory.iterdir() if path.is_file()}
        self.assertEqual(moved, expected)
        self.assertEqual(store._message("notes", note["seq"])["id"], ident(1))
        self.assertEqual(store._message("removed", target["seq"])["id"], target["id"])
        self.assertEqual(store._id_pointer(target["id"]), target_pointer)
        self.assertTrue(store._retire_pending(target["id"]))
        with patch.object(store, "_read_retire_intent",
                          wraps=store._read_retire_intent) as read:
            self.assertEqual(store._reconcile_retirements(limit=1), 1)
            self.assertEqual(read.call_count, 1)
        self.assertEqual(ordinary.read_bytes(), b"ordinary queue data")
        self.assertEqual(store._message("notes", note["seq"])["id"], ident(1))
        self.assertEqual(store._message("removed", target["seq"])["id"], target["id"])

    def test_malformed_legacy_retirement_is_preserved_without_cleanup(self):
        root = self.root / "malformed-legacy-retirement"
        spec = {"write": ["host"], "read": ["host"]}
        original = QueueStore(root, parse_queues({"notes": spec, "removed": spec}))
        target = original.append("removed", {"n": 1}, "host", id=ident(1), now=at(1))
        pointer = original._id_pointer(target["id"])
        store = QueueStore(root, parse_queues({"notes": spec}))
        legacy = root / "queues" / "retire"
        legacy.mkdir(parents=True)
        intent_path = legacy / f"{target['id']}.json"
        raw = canonical({"id": target["id"], "queue": "removed", "seq": target["seq"],
                         "id_generated": False, "refs": ["not-an-id"], "pruned": False})
        intent_path.write_bytes(raw)

        self.assertEqual(store._reconcile_retirements(limit=1), 1)
        evidence = root / "queues" / "retire-conflicts.d" / intent_path.name
        self.assertFalse(intent_path.exists())
        self.assertEqual(evidence.read_bytes(), raw)
        self.assertEqual(store._message("removed", target["seq"])["id"], target["id"])
        self.assertEqual(store._id_pointer(target["id"]), pointer)
        self.assertFalse(any((root / "queues" / bucket / intent_path.name).exists()
                             for bucket in kernel._RETIRE_BUCKETS))

    def test_legacy_migration_grace_and_missing_replacement_pointer(self):
        self.legacy()
        unlink = self.store._unlink_synced

        def interrupt(path):
            if path.parent.name == "ids-legacy":
                raise OSError("during legacy migration")
            return unlink(path)

        with (patch.object(self.store, "_unlink_synced", side_effect=interrupt),
              self.assertRaisesRegex(OSError, "during legacy migration")):
            self.read(1)
        self.reopen()
        with patch.object(kernel, "MAX_RETENTION_SCAN", 4):
            with self.assertRaises(Busy):
                self.append(3, day=1)
            self.read(1)
            # Drain plus message high-water discovery needs bounded passes;
            # drive them all before proving completion.
            for _ in range(4):
                self.read(1)
            # The batches have drained the directory and discovered every
            # captured sequence; the next pass proves this and still honors
            # the grace stamped before the interruption.
            with self.assertRaisesRegex(Denied, "reserved"):
                self.append(2, day=2)
            with self.assertRaisesRegex(Denied, "already exists"):
                self.append(3, day=3)  # a live legacy parent exposes this exact id
            self.assertIsNone(self.store._id_pointer(ident(2)))
        self.remove(1, day=3)
        self.assertEqual(self.append(3, day=3)["seq"], 4)

    def test_inline_legacy_removal_tombstone_enrollment_replays_across_crashes(self):
        message_id = ident(1)
        sequence = f"{1:020d}.json"

        def seed(label):
            root = self.root / label
            store = QueueStore(root, self.store.queues)
            atomic_write(root / "queues" / "notes" / "head.json", canonical({"seq": 1}))
            atomic_write(root / "queues" / "notes" / "removed" / sequence, canonical({
                "by": "host", "at": at(1), "id": message_id,
            }))
            return root, store

        def tombstones(store):
            return [store._dead_directory("notes", slot) / sequence for slot in (0, 1)
                    if (store._dead_directory("notes", slot) / sequence).exists()]

        def read(store, day):
            return store.read("notes", "host", cursor=0, now=at(day))["messages"]

        _, control = seed("legacy-remove-control")
        removed_view = [{"id": message_id, "seq": 1, "queue": "notes", "removed": {
            "by": "host", "at": at(1), "id": message_id,
        }}]
        self.assertEqual(read(control, 1), removed_view)
        self.assertEqual(len(tombstones(control)), 1)
        self.assertEqual(read(control, 2), removed_view)
        control_pointer = control._id_pointer(message_id)
        self.assertEqual(control_pointer, {"queue": "notes", "seq": 1, "legacy_at": at(1)})
        with self.assertRaisesRegex(Denied, "reserved"):
            control.append("notes", {"n": 1}, "host", id=message_id, now=at(2))
        self.assertEqual(read(control, 4), [])
        self.assertIsNone(control._id_pointer(message_id))
        self.assertIsNone(control._removed("notes", 1))
        self.assertEqual(control._retention("notes").seq, 1)
        self.assertEqual(control._head("notes"), 1)
        control_reused = control.append("notes", {"n": 1}, "host", id=message_id, now=at(4))
        self.assertEqual(control_reused["seq"], 2)

        for stage in ("before", "after"):
            with self.subTest(interruption=stage):
                root, store = seed(f"legacy-remove-{stage}")
                queue_tombstone = store._queue_tombstone

                def interrupt(*args):
                    if stage == "after":
                        queue_tombstone(*args)
                    raise OSError("interrupted legacy tombstone enrollment")

                with (patch.object(store, "_queue_tombstone", side_effect=interrupt),
                      self.assertRaisesRegex(OSError, "interrupted legacy tombstone")):
                    read(store, 1)
                pointer_path = root / "queues" / "ids" / f"{message_id}.json"
                self.assertTrue(pointer_path.exists())
                self.assertEqual(store._id_pointer(message_id), control_pointer)
                self.assertEqual(len(tombstones(store)), 1 if stage == "after" else 0)

                reopened = QueueStore(root, self.store.queues)
                self.assertEqual(read(reopened, 2), removed_view)
                self.assertFalse(reopened._is_migration_pending())
                self.assertEqual(reopened._id_pointer(message_id), control_pointer)
                self.assertEqual(len(tombstones(reopened)), 1)
                self.assertEqual({path.read_bytes() for path in tombstones(reopened)},
                                 {canonical({"id": message_id})})
                self.assertEqual(reopened._removed("notes", 1), {
                    "by": "host", "at": at(1), "id": message_id,
                })
                with self.assertRaisesRegex(Denied, "reserved"):
                    reopened.append("notes", {"n": 1}, "host", id=message_id, now=at(2))

                self.assertEqual(read(reopened, 4), [])
                self.assertIsNone(reopened._id_pointer(message_id))
                self.assertIsNone(reopened._removed("notes", 1))
                self.assertEqual(reopened._retention("notes").seq, 1)
                self.assertEqual(reopened._head("notes"), 1)
                self.assertEqual(tombstones(reopened), [])
                reused = reopened.append("notes", {"n": 1}, "host", id=message_id, now=at(4))
                self.assertEqual(reused["seq"], 2)
                self.assertEqual(reused, control_reused)

    def test_old_pending_remove_recovers_without_returning_a_body(self):
        self.legacy()
        live = self.store._message("notes", 1)
        removed = {"by": "host", "at": at(1), "id": ident(1)}
        atomic_write(self.path("intent.json"), canonical({
            "kind": "remove", "message": live, "removed": removed, "woken": [],
        }))
        with patch.object(kernel, "clock", return_value=at(2)):
            view = self.store.message(ident(1), "host", now=at(2))
        self.assertEqual(view, {"id": ident(1), "seq": 1, "queue": "notes", "removed": removed})
        record = self.store._operation_fact("notes", 1)
        self.assertEqual((record["kind"], record["at"]), ("remove", at(2)))
        self.assertFalse(self.path("intent.json").exists())
        with self.assertRaisesRegex(Denied, "reserved"):
            self.append(1, day=2)  # no historical append to prove a matching receipt

    def test_corrupt_legacy_id_blocks_discovery_and_release(self):
        self.legacy()
        path = self.path("ids", ident(3) + ".json")
        atomic_write(path, b'{"queue":"notes","seq":false}\n')
        with self.assertRaisesRegex(Denied, "Corrupt message id index"):
            self.read(1)
        self.reopen()
        with self.assertRaisesRegex(Denied, "Corrupt message id index"):
            self.append(2, day=4)
        self.assertIsNotNone(self.store._id_pointer(ident(2)))
        self.assertTrue(self.path("ids-legacy", path.name).exists())

    def test_body_retention_waits_for_legacy_identity_discovery(self):
        ids = [ident(number) for number in range(1, 7)]
        for seq, message_id in enumerate(ids, 1):
            atomic_write(self.path("notes", "messages", f"{seq:020d}.json"), canonical({
                "id": message_id, "queue": "notes", "seq": seq, "author": "host",
                "at": at(1), "deliver_at": None, "refs": [], "body": {"n": seq},
            }))
        atomic_write(self.path("notes", "head.json"), canonical({"seq": len(ids)}))
        self.store = QueueStore(self.root, parse_queues({"notes": {
            "write": ["host"], "read": ["host"], "retain_last": 1,
            "operation_retain_days": 2,
        }}))

        with patch.object(kernel, "MAX_RETENTION_SCAN", 8):
            self.store.read("notes", "host", cursor=0, now=at(3))
            # The first migration pass discovers only sequence 1. Count
            # retention must not prune the as-yet undiscovered identities.
            self.assertIsNone(self.store._id_pointer(ids[1]))
            self.assertTrue(all(self.store._message("notes", seq) is not None
                                for seq in range(1, len(ids) + 1)))
            for _ in range(10):
                self.store.read("notes", "host", cursor=0, now=at(3))
            self.assertFalse(self.store._is_migration_pending())
            self.assertEqual(self.store._id_pointer(ids[1]), {
                "queue": "notes", "seq": 2, "legacy_at": at(3),
            })
            with self.assertRaisesRegex(Denied, "reserved"):
                self.store.append("notes", {"n": 99}, "host", id=ids[1], now=at(3))

    def test_legacy_live_message_without_pointer_blocks_duplicate(self):
        mid = "a" * 32
        atomic_write(self.path("notes", "messages", f"{1:020d}.json"), canonical({
            "id": mid, "queue": "notes", "seq": 1, "author": "host", "at": at(1),
            "deliver_at": None, "refs": [], "body": {"n": 1},
        }))
        atomic_write(self.path("notes", "head.json"), canonical({"seq": 1}))
        self.assertIsNone(self.store._id_pointer(mid))
        res = self.store.append("notes", {"n": 1}, "host", id=mid, now=at(1))
        self.assertEqual(res["seq"], 1)
        self.assertFalse(self.path("notes", "messages", f"{2:020d}.json").exists())
        with self.assertRaisesRegex(Denied, "different content"):
            self.store.append("notes", {"n": 2}, "host", id=mid, now=at(1))
        self.assertFalse(self.path("notes", "messages", f"{2:020d}.json").exists())
        with patch.object(kernel, "MAX_RETENTION_SCAN", 4):
            for _ in range(6):
                self.store.read("notes", "host", cursor=0, now=at(1))
            res = self.store.append("notes", {"n": 1}, "host", id=mid, now=at(1))
            self.assertEqual(res["seq"], 1)

    def test_legacy_message_scan_interruption_and_corruption(self):
        mid = "b" * 32
        atomic_write(self.path("notes", "messages", f"{1:020d}.json"), canonical({
            "id": mid, "queue": "notes", "seq": 1, "author": "host", "at": at(1),
            "deliver_at": None, "refs": [], "body": {"n": 1},
        }))
        atomic_write(self.path("notes", "head.json"), canonical({"seq": 1}))
        orig = self.store._write_once

        def interrupt(path, value):
            if path.name == mid + ".json":
                raise OSError("during message discovery")
            return orig(path, value)

        with patch.object(self.store, "_write_once", side_effect=interrupt):
            with self.assertRaisesRegex(OSError, "during message discovery"):
                self.store.append("notes", {"n": 1}, "host", id=mid, now=at(1))
        self.reopen()
        res = self.store.append("notes", {"n": 1}, "host", id=mid, now=at(1))
        self.assertEqual(res["seq"], 1)
        self.assertFalse(self.path("notes", "messages", f"{2:020d}.json").exists())
        # Force re-discovery so the corrupt captured sequence must fail closed.
        self.path("identity-migration.json").unlink()
        atomic_write(self.path("notes", "messages", f"{2:020d}.json"), canonical({
            "id": "c" * 32, "queue": "notes", "seq": 2, "author": "host", "at": at(1),
            "deliver_at": None, "refs": "bad", "body": {"n": 2},
        }))
        atomic_write(self.path("notes", "head.json"), canonical({"seq": 2}))
        with self.assertRaisesRegex(Denied, "Corrupt"):
            self.store.append("notes", {"n": 9}, "host", id=ident(9), now=at(1))
        self.assertFalse(self.path("notes", "messages", f"{3:020d}.json").exists())

    def test_removed_legacy_slot_history_has_no_partial_row(self):
        self.legacy()
        with patch.object(kernel, "MAX_RETENTION_SCAN", 4):
            try:
                rows = self.read(1)
            except Busy:
                pass
            else:
                for row in rows:
                    if "removed" in row:
                        self.assertIn("id", row["removed"])
                        self.assertEqual(row["removed"]["id"], row["id"])
            for _ in range(6):
                try:
                    self.read(1)
                except Busy:
                    continue
            rows = self.read(1)
            removed = [r for r in rows if r.get("seq") == 2]
            self.assertEqual(len(removed), 1)
            self.assertEqual(removed[0]["id"], ident(2))
            self.assertEqual(removed[0]["removed"], {"by": "host", "at": at(1), "id": ident(2)})

    def test_combined_cleanup_shares_single_scan_budget(self):
        for number in range(1, 6):
            self.append(number, day=1)
        self.append(6, day=1, refs=[ident(1), ident(2), ident(3)])
        for number in range(1, 4):
            self.remove(number, day=1)
        import datetime as dt
        with patch.object(kernel, "MAX_RETENTION_SCAN", 8):
            decl = self.store.queues["notes"]
            stamp = dt.datetime.fromisoformat(at(3))
            done, remaining = self.store._maintain_operations(decl, stamp, allowance=8)
            used_maintain = 8 - remaining
            self.assertLessEqual(used_maintain, 8)
            state, body_budget = self.store._prepare_retention("notes", self.store._head("notes"),
                                                              allowance=remaining)
            self.assertLessEqual(body_budget, remaining)
            self.assertLessEqual(used_maintain + (remaining - body_budget), 8)
            with patch.object(self.store, "_refs_to", wraps=self.store._refs_to) as refs:
                self.read(3)
                # No nested scan proportional to MAX_REFS*MAX_REFS: three outgoing
                # refs must not multiply into dozens of index reads.
                self.assertLessEqual(refs.call_count, 8)

    def legacy(self):
        atomic_write(self.path("notes", "messages", f"{1:020d}.json"), canonical({
            "id": ident(1), "queue": "notes", "seq": 1, "author": "host", "at": at(1),
            "deliver_at": None, "refs": [], "body": {"n": 1},
        }))
        atomic_write(self.path("notes", "head.json"), canonical({"seq": 3}))
        atomic_write(self.path("notes", "replaced", f"{1:020d}.json"), canonical({"by": ident(3)}))
        atomic_write(self.path("notes", "removed", f"{2:020d}.json"), canonical({"by": "host", "at": at(1)}))
        for number in (1, 2):
            atomic_write(self.path("ids", ident(number) + ".json"), canonical({"queue": "notes", "seq": number}))
