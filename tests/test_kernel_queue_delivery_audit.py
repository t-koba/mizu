"""Per-queue delivery_audit for queue_query's deliveries relation."""
import dataclasses
from pathlib import Path
from unittest.mock import patch
import unittest

import support  # noqa: F401
from support import Fixture
from mizu.errors import ConfigError, Denied
from mizu.kernel import QueueStore, parse_queues
from mizu.kernel.queue_query import query_queue


BASE = {
    "notes": {
        "write": ["operator", "role:worker"],
        "read": ["role:worker", "role:searcher", "operator"],
        "remove": ["operator"],
        "retain_days": 0,
    },
}

STAMP = "2026-01-01T00:00:00+00:00"
QUERY_AT = "2026-01-02T00:00:00+00:00"


def store_with(extra_notes):
    queues = {**BASE, "notes": {**BASE["notes"], **extra_notes}}
    return parse_queues(queues)


class DeliveryAudit(Fixture):
    def make_store(self, declarations):
        return QueueStore(self.project.root, declarations)

    def append_and_deliver(self, store, actor="role:worker"):
        with patch("mizu.kernel.queues.clock", return_value=STAMP):
            message = store.append("notes", {}, actor if actor != "operator" else "operator", now=STAMP)
        with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
            store.record_delivery("notes", message["seq"], actor, "test-unit", now=QUERY_AT)
        return message

    def test_default_is_self_only_denial(self):
        """Without audit, another principal's fact never appears."""
        store = self.make_store(store_with({}))
        message = self.append_and_deliver(store, "role:worker")
        with patch("mizu.kernel.queue_query.now", return_value=QUERY_AT):
            with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
                # Searcher has no fact: exists is false, not_exists is true.
                exists = query_queue(store, "notes", "role:searcher", query={
                    "where": {"op": "exists", "relation": "deliveries", "on": {"id": "msg_id"},
                              "where": {"op": "eq", "field": "principal", "value": "role:worker"}},
                    "select": ["seq"]})
                self.assertEqual(exists["rows"], [])
                missing = query_queue(store, "notes", "role:searcher", query={
                    "where": {"op": "not_exists", "relation": "deliveries", "on": {"id": "msg_id"}},
                    "select": ["seq"]})
                self.assertEqual([row["seq"] for row in missing["rows"]], [message["seq"]])
                # Worker's own fact still resolves.
                own = query_queue(store, "notes", "role:worker", query={
                    "where": {"op": "exists", "relation": "deliveries", "on": {"id": "msg_id"}},
                    "select": ["seq"]})
                self.assertEqual([row["seq"] for row in own["rows"]], [message["seq"]])

    def test_audit_grant_does_not_widen_unqualified_delivery_joins(self):
        """Audited facts participate only when the query selects that principal."""
        plain = self.make_store(store_with({}))
        message = self.append_and_deliver(plain, "role:worker")
        unqualified = {"op": "not_exists", "relation": "deliveries",
                       "on": {"id": "msg_id"}}
        args = {"where": unqualified, "select": ["seq"]}
        with patch("mizu.kernel.queue_query.now", return_value=QUERY_AT):
            with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
                before_grant = query_queue(plain, "notes", "operator", query=args)

        audited = self.make_store(store_with({
            "delivery_audit": {"operator": ["role:worker"]},
        }))
        target = {"op": "eq", "field": "principal", "value": "role:worker"}
        selected_exists = {"op": "exists", "relation": "deliveries",
                           "on": {"id": "msg_id"}, "where": target}
        selected_missing = {"op": "not_exists", "relation": "deliveries",
                            "on": {"id": "msg_id"}, "where": target}
        selected_by_on = {"op": "exists", "relation": "deliveries",
                          "on": {"id": "msg_id", "author": "principal"}}
        conflicting_on = {"op": "exists", "relation": "deliveries",
                          "on": {"id": "msg_id", "author": "principal",
                                 "removed_by": "principal"}}
        selected_in = {"op": "exists", "relation": "deliveries",
                       "on": {"id": "msg_id"},
                       "where": {"op": "in", "field": "principal",
                                 "values": ["role:worker"]}}
        selected_and = {"op": "exists", "relation": "deliveries",
                        "on": {"id": "msg_id"}, "where": {
                            "op": "and", "args": [target, {
                                "op": "eq", "field": "unit", "value": "append"}]}}
        selected_or = {"op": "exists", "relation": "deliveries",
                       "on": {"id": "msg_id"}, "where": {
                           "op": "or", "args": [target, {
                               "op": "eq", "field": "principal", "value": "operator"}]}}
        broad_or = {"op": "exists", "relation": "deliveries",
                    "on": {"id": "msg_id"}, "where": {
                        "op": "or", "args": [target, {
                            "op": "eq", "field": "unit", "value": "append"}]}}
        delivery_dir = self.project.root / "queues" / "notes" / "delivery"
        before = {path.relative_to(delivery_dir): path.read_bytes()
                  for path in delivery_dir.rglob("*.json")}
        with patch("mizu.kernel.queue_query.now", return_value=QUERY_AT):
            with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
                after_grant = query_queue(audited, "notes", "operator", query=args)
                own_exists = query_queue(audited, "notes", "operator", query={
                    "where": {"op": "exists", "relation": "deliveries",
                              "on": {"id": "msg_id"}}, "select": ["seq"]})
                with patch.object(audited, "_delivery", wraps=audited._delivery) as lookup:
                    worker_exists = query_queue(audited, "notes", "operator", query={
                        "where": selected_exists, "select": ["seq"]})
                worker_read_principals = [call.args[2] for call in lookup.call_args_list]
                worker_missing = query_queue(audited, "notes", "operator", query={
                    "where": selected_missing, "select": ["seq"]})
                author_selected = query_queue(audited, "notes", "operator", query={
                    "where": selected_by_on, "select": ["seq"]})
                with patch.object(audited, "_delivery", wraps=audited._delivery) as lookup:
                    inconsistent_on = query_queue(audited, "notes", "operator", query={
                        "where": conflicting_on, "select": ["seq"]})
                inconsistent_read_principals = [call.args[2] for call in lookup.call_args_list]
                worker_in = query_queue(audited, "notes", "operator", query={
                    "where": selected_in, "select": ["seq"]})
                worker_and = query_queue(audited, "notes", "operator", query={
                    "where": selected_and, "select": ["seq"]})
                worker_or = query_queue(audited, "notes", "operator", query={
                    "where": selected_or, "select": ["seq"]})
                with patch.object(audited, "_delivery", wraps=audited._delivery) as lookup:
                    unselected_or = query_queue(audited, "notes", "operator", query={
                        "where": broad_or, "select": ["seq"]})
                broad_read_principals = [call.args[2] for call in lookup.call_args_list]
        after = {path.relative_to(delivery_dir): path.read_bytes()
                 for path in delivery_dir.rglob("*.json")}

        self.assertEqual([row["seq"] for row in before_grant["rows"]], [message["seq"]])
        self.assertEqual([row["seq"] for row in after_grant["rows"]], [message["seq"]])
        self.assertEqual(own_exists["rows"], [])
        self.assertEqual([row["seq"] for row in worker_exists["rows"]], [message["seq"]])
        self.assertEqual(worker_read_principals, ["role:worker"])
        self.assertEqual(worker_missing["rows"], [])
        self.assertEqual([row["seq"] for row in author_selected["rows"]], [message["seq"]])
        self.assertEqual(inconsistent_on["rows"], [])
        self.assertEqual(inconsistent_read_principals, [])
        self.assertEqual([row["seq"] for row in worker_in["rows"]], [message["seq"]])
        self.assertEqual([row["seq"] for row in worker_and["rows"]], [message["seq"]])
        self.assertEqual([row["seq"] for row in worker_or["rows"]], [message["seq"]])
        self.assertEqual(unselected_or["rows"], [])
        self.assertEqual(broad_read_principals, ["operator"])
        self.assertEqual(before, after)

    def test_allowed_exact_cross_principal_lookup(self):
        """An auditor with delivery_audit reads the exact target fact read-only."""
        decl = store_with({"delivery_audit": {"role:searcher": ["role:worker"]}})
        store = self.make_store(decl)
        message = self.append_and_deliver(store, "role:worker")
        with patch("mizu.kernel.queue_query.now", return_value=QUERY_AT):
            with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
                page = query_queue(store, "notes", "role:searcher", query={
                    "where": {"op": "exists", "relation": "deliveries", "on": {"id": "msg_id"},
                              "where": {"op": "eq", "field": "principal", "value": "role:worker"}},
                    "select": ["seq"]})
                self.assertEqual([row["seq"] for row in page["rows"]], [message["seq"]])
                # Seq anchor works the same way.
                seq_page = query_queue(store, "notes", "role:searcher", query={
                    "where": {"op": "exists", "relation": "deliveries", "on": {"seq": "seq"},
                              "where": {"op": "eq", "field": "principal", "value": "role:worker"}},
                    "select": ["seq"]})
                self.assertEqual([row["seq"] for row in seq_page["rows"]], [message["seq"]])
                # An unaudited principal still resolves to nothing.
                other = query_queue(store, "notes", "role:searcher", query={
                    "where": {"op": "exists", "relation": "deliveries", "on": {"id": "msg_id"},
                              "where": {"op": "eq", "field": "principal", "value": "operator"}},
                    "select": ["seq"]})
                self.assertEqual(other["rows"], [])

    def test_delivery_audit_change_stales_joined_cursor(self):
        """A changed audit view cannot continue a previously authorized page."""
        audited = store_with({"delivery_audit": {"role:searcher": ["role:worker"]}})
        store = self.make_store(audited)
        self.append_and_deliver(store, "role:worker")
        second = self.append_and_deliver(store, "role:worker")
        query = {
            "where": {"op": "exists", "relation": "deliveries", "on": {"id": "msg_id"},
                      "where": {"op": "eq", "field": "principal", "value": "role:worker"}},
            "select": ["seq"], "limit": 1,
        }
        with patch("mizu.kernel.queue_query.now", return_value=QUERY_AT):
            with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
                page = query_queue(store, "notes", "role:searcher", query=query)
        self.assertEqual([row["seq"] for row in page["rows"]], [second["seq"]])
        self.assertIsNotNone(page["next"])

        revoked = self.make_store(store_with({}))
        with patch("mizu.kernel.queue_query.now", return_value=QUERY_AT):
            with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
                with self.assertRaisesRegex(Denied, "stale"):
                    query_queue(revoked, "notes", "role:searcher", query=query,
                                cursor=page["next"])

    def test_large_explicit_audit_policy_has_no_mechanism_count_cap(self):
        """Auditor and target counts are explicit policy, not fixed code limits."""
        auditors = [f"role:auditor{n}" for n in range(32)] + ["operator"]
        targets = [f"role:target{n}" for n in range(17)]
        declarations = parse_queues({
            "notes": {
                "write": ["operator"],
                "read": [*auditors, *targets],
                "retain_days": 0,
                "delivery_audit": {auditor: targets for auditor in auditors},
            },
        })
        self.assertEqual(len(declarations["notes"].delivery_audit), 33)
        self.assertEqual(len(declarations["notes"].delivery_audit["operator"]), 17)

        store = self.make_store(declarations)
        with patch("mizu.kernel.queues.clock", return_value=STAMP):
            message = store.append("notes", {}, "operator", now=STAMP)
        with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
            store.record_delivery("notes", message["seq"], "role:target16", "test-unit", now=QUERY_AT)
        with patch("mizu.kernel.queue_query.now", return_value=QUERY_AT):
            with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
                page = query_queue(store, "notes", "operator", query={
                    "where": {"op": "exists", "relation": "deliveries", "on": {"id": "msg_id"},
                              "where": {"op": "eq", "field": "principal", "value": "role:target16"}},
                    "select": ["seq"],
                })
        self.assertEqual([row["seq"] for row in page["rows"]], [message["seq"]])

    def test_operator_audits_worker_on_example_work_shape(self):
        """The development work shape lets operator inspect role:worker facts."""
        decl = parse_queues({
            "work": {
                "write": ["role:worker", "host", "operator"],
                "read": ["role:*", "operator", "host"],
                "retain_days": 0,
                "delivery_audit": {"operator": ["role:worker"]},
            },
        })
        self.assertEqual(dict(decl["work"].delivery_audit), {"operator": ("role:worker",)})
        store = QueueStore(self.project.root, decl)
        with patch("mizu.kernel.queues.clock", return_value=STAMP):
            message = store.append("work", {}, "role:worker", now=STAMP)
        with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
            store.record_delivery("work", message["seq"], "role:worker", "test-unit", now=QUERY_AT)
        with patch("mizu.kernel.queue_query.now", return_value=QUERY_AT):
            with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
                page = query_queue(store, "work", "operator", query={
                    "where": {"op": "exists", "relation": "deliveries", "on": {"id": "msg_id"},
                              "where": {"op": "eq", "field": "principal", "value": "role:worker"}},
                    "select": ["seq"]})
                self.assertEqual([row["seq"] for row in page["rows"]], [message["seq"]])

    def test_invalid_or_unreadable_configuration_is_refused(self):
        # Wildcard auditor or target.
        with self.assertRaisesRegex(ConfigError, "auditor"):
            store_with({"delivery_audit": {"role:*": ["role:worker"]}})
        with self.assertRaisesRegex(ConfigError, "auditor"):
            store_with({"delivery_audit": {"role:searcher": ["role:*"]}})
        # Self listing is cross-principal only.
        with self.assertRaisesRegex(ConfigError, "itself"):
            store_with({"delivery_audit": {"role:searcher": ["role:searcher"]}})
        # Duplicates and empty lists.
        with self.assertRaisesRegex(ConfigError, "duplicates"):
            store_with({"delivery_audit": {"role:searcher": ["role:worker", "role:worker"]}})
        with self.assertRaisesRegex(ConfigError, "non-empty"):
            store_with({"delivery_audit": {"role:searcher": []}})
        # Auditor without queue read.
        with self.assertRaisesRegex(ConfigError, "read"):
            parse_queues({
                "notes": {**BASE["notes"], "read": ["role:worker", "operator"],
                          "delivery_audit": {"role:searcher": ["role:worker"]}},
            })
        # Target without queue read.
        with self.assertRaisesRegex(ConfigError, "read"):
            parse_queues({
                "notes": {**BASE["notes"], "read": ["role:searcher", "operator"],
                          "delivery_audit": {"role:searcher": ["role:worker"]}},
            })
        # Not a table.
        with self.assertRaisesRegex(ConfigError, "table"):
            store_with({"delivery_audit": ["role:worker"]})
        # Unknown principal shape.
        with self.assertRaisesRegex(ConfigError, "auditor"):
            store_with({"delivery_audit": {"nobody": ["role:worker"]}})

    def test_audited_lookups_write_no_delivery_facts(self):
        decl = store_with({"delivery_audit": {"role:searcher": ["role:worker"]}})
        store = self.make_store(decl)
        message = self.append_and_deliver(store, "role:worker")
        delivery_dir = self.project.root / "queues" / "notes" / "delivery"
        before = {path.relative_to(delivery_dir): path.read_bytes()
                  for path in delivery_dir.rglob("*.json")}
        with patch("mizu.kernel.queue_query.now", return_value=QUERY_AT):
            with patch("mizu.kernel.queues.clock", return_value=QUERY_AT):
                query_queue(store, "notes", "role:searcher", query={
                    "where": {"op": "exists", "relation": "deliveries", "on": {"id": "msg_id"},
                              "where": {"op": "eq", "field": "principal", "value": "role:worker"}},
                    "select": ["seq"]})
                query_queue(store, "notes", "role:searcher", query={
                    "where": {"op": "not_exists", "relation": "deliveries", "on": {"id": "msg_id"}},
                    "select": ["seq"]})
        after = {path.relative_to(delivery_dir): path.read_bytes()
                 for path in delivery_dir.rglob("*.json")}
        self.assertEqual(before, after)
        self.assertTrue(store.delivered("notes", message["seq"], "role:worker"))
        self.assertFalse(store.delivered("notes", message["seq"], "role:searcher"))


if __name__ == "__main__":
    unittest.main()
