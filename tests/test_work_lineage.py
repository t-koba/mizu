"""Continuation edge identity and single-page projection over the example queue."""
import importlib.util
import tempfile
import tomllib
from dataclasses import replace
import unittest
from pathlib import Path
from unittest.mock import Mock

import support  # noqa: F401  (puts src on the path)
from mizu.errors import Denied
from mizu.kernel import parse_queues
from mizu.kernel.queue_query import query_queue
from mizu.kernel.queues import QueueStore

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "development"
SPEC = importlib.util.spec_from_file_location("work_lineage", EXAMPLE / "work_lineage.py")
LINEAGE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(LINEAGE)
A, B, C = ("wi_" + digit * 32 for digit in "abc")
SOURCE, TARGET = "1" * 32, "2" * 32
EDGE = {"kind": "continuation", "source_item": A, "source_event": SOURCE, "source_rev": 256,
        "target_item": B, "target_event": TARGET, "target_rev": 1}
EDGE_ID = "9925b72d9518ab0e03372b9faaedf857"


def row(**changes):
    return {"seq": 1, "queue": "work_lineage", "author": "role:worker", "removed": False,
            "id": EDGE_ID, "message": {"body": {**EDGE, **changes}, "refs": []}}


def page(rows=(), **changes):
    return {"rows": list(rows), "view_at": "2030-01-01T00:00:00+00:00", "next": None,
            "pending": False, "more": False, **changes}


class EdgeValidation(unittest.TestCase):
    def test_identity_binds_source_item_source_event_and_target_item(self):
        self.assertEqual(LINEAGE.edge_id(A, SOURCE, B), EDGE_ID)
        self.assertEqual(LINEAGE.validate_edge(row()), {"id": EDGE_ID, **EDGE})
        self.assertEqual(LINEAGE.validate_edge(row(target_event="3" * 32, target_rev=2))["id"], EDGE_ID)
        for changed in (row(source_item=C), row(source_event=TARGET), row(target_item=C),
                        {**row(), "id": "0" * 32}, {**row(), "id": "malformed"}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ValueError, "id does not match"):
                LINEAGE.validate_edge(changed)

    def test_refuses_malformed_fields_refs_and_authorship(self):
        cases = [row(kind="transition"), row(extra=True), row(source_item=A.upper()),
                 row(target_item=A), row(target_item="wi_short"), row(source_event="short"),
                 row(target_event="A" * 32),
                 row(source_rev=True), row(target_rev=0), row(target_rev=257), row(target_rev="1")]
        missing = row()
        del missing["message"]["body"]["source_rev"]
        cases.append(missing)
        for refs in ([SOURCE], (), None):
            invalid = row()
            invalid["message"]["refs"] = refs
            cases.append(invalid)
        for author in ("operator", "host", "role:reviewer", None):
            cases.append({**row(), "author": author})
        cases.extend(({**row(), "message": None}, {**row(), "queue": "work"}))
        for invalid in cases:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                LINEAGE.validate_edge(invalid)


class LineagePages(unittest.TestCase):
    def test_indexes_page_direct_edges_and_pin_cursor_to_endpoint(self):
        declarations = parse_queues(tomllib.loads((EXAMPLE / "queues.toml").read_text())["queues"])
        declaration = declarations["work_lineage"]
        self.assertEqual(declaration.query_indexes, ("source_item", "target_item"))
        self.assertEqual(declaration.retain_days, 0)
        self.assertEqual(declaration.write, ("role:worker",))
        self.assertEqual(declaration.remove, ())
        self.assertEqual(declaration.replace, ())
        self.assertEqual(declaration.wake, ())

        # Simulate an older/misconfigured declaration only to test fail-closed
        # tombstone handling and stale cursor rejection.
        mutable_declarations = dict(declarations)
        mutable_declarations["work_lineage"] = replace(declaration, remove=("host", "operator"))
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), mutable_declarations)

            def append(body):
                identifier = LINEAGE.edge_id(body["source_item"], body["source_event"], body["target_item"])
                store.append("work_lineage", body, "role:worker", id=identifier, refs=[])
                return {"id": identifier, **body}

            def query(args):
                return query_queue(store, args["queue"], "role:worker", query=args["query"], cursor=args.get("cursor"))

            ab = append(EDGE)
            self.assertEqual(append(EDGE), ab)
            with self.assertRaises(Denied):
                append({**EDGE, "target_rev": 2})
            ca = append({**EDGE, "source_item": C, "target_item": A})
            ac = append({**EDGE, "target_item": C})
            append({**EDGE, "source_item": B, "target_item": C})
            delivery = Path(root) / "queues" / "work_lineage" / "delivery"
            before = set(delivery.rglob("*.json"))
            read = Mock(side_effect=query)
            first = LINEAGE.project_page(read, A, "outgoing", limit=1)
            self.assertEqual(first["edges"], [ac])
            read.assert_called_once()
            self.assertEqual(read.call_args.args[0]["query"]["scope"], {"field": "body.source_item", "value": A})
            self.assertIsInstance(first["next"], str)
            last = LINEAGE.project_page(query, A, "outgoing", limit=1, cursor=first["next"])
            self.assertEqual(last, {"edges": [ab], "next": None, "view_at": first["view_at"]})
            self.assertEqual(LINEAGE.project_page(query, A, "incoming")["edges"], [ca])
            self.assertEqual(LINEAGE.project_page(query, B, "incoming")["edges"], [ab])
            self.assertEqual(LINEAGE.project_page(query, "wi_" + "d" * 32, "outgoing")["edges"], [])
            for item, direction in ((A, "incoming"), (B, "outgoing")):
                with self.subTest(item=item, direction=direction), self.assertRaises(Denied):
                    LINEAGE.project_page(query, item, direction, limit=1, cursor=first["next"])
            self.assertEqual(set(delivery.rglob("*.json")), before)
            with self.assertRaises(Denied):
                store.remove(ac["id"], "role:worker")
            store.remove(ac["id"], "operator")
            with self.assertRaises(Denied):
                LINEAGE.project_page(query, A, "outgoing", limit=1, cursor=first["next"])
            with self.assertRaisesRegex(ValueError, "removed lineage row"):
                LINEAGE.project_page(query, A, "outgoing")

    def test_shipped_lineage_edges_cannot_be_removed(self):
        declarations = parse_queues(tomllib.loads((EXAMPLE / "queues.toml").read_text())["queues"])
        body = EDGE
        identifier = LINEAGE.edge_id(body["source_item"], body["source_event"], body["target_item"])
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), declarations)
            store.append("work_lineage", body, "role:worker", id=identifier, refs=[])
            for actor in ("host", "operator"):
                with self.subTest(actor=actor), self.assertRaises(Denied):
                    store.remove(identifier, actor)

    def test_refuses_invalid_requests_before_query(self):
        query = Mock()
        for item, direction, options in (("bad", "incoming", {}), (A, "both", {}),
                                         (A, "incoming", {"limit": 65}), (A, "incoming", {"limit": True}),
                                         (A, "incoming", {"cursor": " "}),
                                         (A, "incoming", {"cursor": "x" * 513})):
            with self.subTest(options=options), self.assertRaises(ValueError):
                LINEAGE.project_page(query, item, direction, **options)
        query.assert_not_called()

    def test_refuses_wrong_scope_invalid_cursor_or_inconsistent_page(self):
        with self.assertRaisesRegex(ValueError, "outside requested scope"):
            LINEAGE.project_page(lambda _: page([row()]), A, "incoming")
        for response in (page(pending=True), page(next="token", pending=True, more=None),
                         page(next="", pending=True, more=None), page(next="other", pending=True, more=False),
                         page(view_at="invalid"), page([row(), row()])):
            with self.subTest(response=response), self.assertRaises(ValueError):
                LINEAGE.project_page(lambda _: response, A, "outgoing", limit=1, cursor="token")
