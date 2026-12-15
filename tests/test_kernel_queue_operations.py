"""Operation facts, identity lifetimes, and bounded replay independent of bodies."""
import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import support  # noqa: F401
from mizu.errors import ConfigError, Denied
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
        for invalid in (None, {k: v for k, v in binding.items() if k != "deliver_at"},
                        binding | {"author": "role:*"}, binding | {"refs_digest": "A" * 64},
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
            ({key: value for key, value in intent.items() if key != "operation"}, "Corrupt queue operation intent"),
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

    def test_removals_do_not_acquire_a_binding_on_replay(self):
        # A removal committed without a binding never gains one on replay,
        # even if the queue later opts into bindings.
        self.configure(removal_binding=False)
        message = self.append(1)
        with (patch.object(self.store, "_recover_remove", side_effect=OSError("after intent")),
              self.assertRaisesRegex(OSError, "after intent")):
            self.remove(1)
        intent_path = self.path("intent.json")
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
        for missing in ({"predecessor_seq"}, {"version", "predecessor_seq", "predecessor_id"}):
            with self.subTest(missing=missing):
                atomic_write(path, canonical({k: v for k, v in fact.items() if k not in missing}))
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
        self.assertTrue(self.store._retire_tombstone(
            "notes", target["seq"], target["id"], state))
        self.assertIsNone(self.store._id_pointer(target["id"]))

        # A new queue slot reuses the id. The old removal pin names the prior
        # slot, so it cannot keep the removed message or its fact alive.
        replacement_seq = target["seq"] + 2
        atomic_write(self.path("ids", target["id"] + ".json"), canonical({
            "queue": "notes", "seq": replacement_seq, "operation": state["head"] + 1,
        }))
        self.assertTrue(self.store._retire_tombstone(
            "notes", removed["seq"], removed["id"], state))
        self.assertIsNone(self.store._removed("notes", removed["seq"]))
        self.assertEqual(self.store._id_pointer(target["id"]), {
            "queue": "notes", "seq": replacement_seq, "operation": state["head"] + 1,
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

    def test_combined_cleanup_shares_single_scan_budget(self):
        for number in range(1, 6):
            self.append(number, day=1)
        self.append(6, day=1, refs=[ident(1), ident(2), ident(3)])
        for number in range(1, 4):
            self.remove(number, day=1)
        with patch.object(kernel, "MAX_RETENTION_SCAN", 8):
            decl = self.store.queues["notes"]
            stamp = dt.datetime.fromisoformat(at(3))
            remaining = self.store._maintain_operations(decl, stamp, allowance=8)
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
