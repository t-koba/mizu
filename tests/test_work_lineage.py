"""Continuation edge identity and single-page projection over the example queue."""
import datetime as dt
import importlib.util
import sys
import tempfile
import tomllib
from dataclasses import replace
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import support  # noqa: F401  (puts src on the path)
from mizu.errors import Denied
from mizu.kernel import parse_queues
from mizu.kernel.queue_query import MAX_CURSOR_CHARS, MAX_ROWS, query_queue
from mizu.kernel.queues import QueueStore

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "development"
SPEC = importlib.util.spec_from_file_location("work_lineage", EXAMPLE / "work_lineage.py")
LINEAGE = importlib.util.module_from_spec(SPEC)
with patch.object(sys, "path", [str(EXAMPLE), *sys.path]):
    SPEC.loader.exec_module(LINEAGE)
A, B, C = ("wi_" + digit * 32 for digit in "abc")
SOURCE, TARGET = "1" * 32, "2" * 32
EDGE = {"kind": "continuation", "source_item": A, "source_event": SOURCE, "source_rev": 256,
        "target_item": B, "target_event": TARGET, "target_rev": 1}
EDGE_ID = "9925b72d9518ab0e03372b9faaedf857"


def row(**changes):
    refs = changes.pop("refs", [SOURCE, TARGET])
    return {"seq": 1, "queue": "work_lineage", "author": "role:worker", "removed": False,
            "id": EDGE_ID, "message": {"body": {**EDGE, **changes}, "refs": refs}}


def page(rows=(), **changes):
    return {"rows": list(rows), "view_at": "2030-01-01T00:00:00+00:00", "next": None,
            "pending": False, "more": False, **changes}


class RevisionCeilingTests(unittest.TestCase):
    def test_revision_ceiling_matches_work_records(self):
        from mizu_development import work_records
        self.assertEqual(work_records.MAX_REVISIONS, 256)
        self.assertEqual(LINEAGE.MAX_REVISIONS, work_records.MAX_REVISIONS)
        for field in ("source_rev", "target_rev"):
            with self.subTest(field=field):
                accepted = row(**{field: work_records.MAX_REVISIONS})
                self.assertEqual(LINEAGE.validate_edge(accepted)[field], work_records.MAX_REVISIONS)
                with self.assertRaises(ValueError):
                    LINEAGE.validate_edge(row(**{field: work_records.MAX_REVISIONS + 1}))


class QueueQueryBoundsTests(unittest.TestCase):
    def test_lineage_uses_shared_page_and_cursor_bounds(self):
        self.assertEqual(LINEAGE.MAX_PAGE, MAX_ROWS)
        self.assertEqual(LINEAGE.MAX_CURSOR, MAX_CURSOR_CHARS)
        self.assertTrue(LINEAGE._valid_cursor("x" * MAX_CURSOR_CHARS))
        self.assertFalse(LINEAGE._valid_cursor("x" * (MAX_CURSOR_CHARS + 1)))
        calls = []

        def query(args):
            calls.append(args)
            return page()

        self.assertEqual(LINEAGE.project_page(query, A, "outgoing", limit=MAX_ROWS),
                         {"edges": [], "next": None, "view_at": "2030-01-01T00:00:00+00:00"})
        self.assertEqual(calls[0]["query"]["limit"], MAX_ROWS)
        with self.assertRaisesRegex(ValueError, "invalid lineage page limit"):
            LINEAGE.project_page(query, A, "outgoing", limit=MAX_ROWS + 1)
        self.assertEqual(len(calls), 1)


class EdgeValidation(unittest.TestCase):
    def test_identity_binds_source_item_source_event_and_target_item(self):
        self.assertEqual(LINEAGE.edge_id(A, SOURCE, B), EDGE_ID)
        self.assertEqual(LINEAGE.validate_edge(row()), {"id": EDGE_ID, **EDGE})
        changed_target = row(target_event="3" * 32, target_rev=2, refs=[SOURCE, "3" * 32])
        self.assertEqual(LINEAGE.validate_edge(changed_target)["id"], EDGE_ID)
        changed_source = row(source_event="3" * 32, refs=["3" * 32, TARGET])
        for changed in (row(source_item=C), changed_source, row(target_item=C),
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
        for refs in ([SOURCE], [TARGET, SOURCE], [SOURCE, SOURCE], [], (), None):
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
        self.assertEqual(declaration.query_indexes, ("source_event", "source_item", "target_item"))
        self.assertEqual(declaration.retain_days, 0)
        self.assertEqual(declaration.write, ("role:worker",))
        self.assertEqual(declaration.remove, ("host", "operator"))
        self.assertEqual(declaration.replace, ())
        self.assertEqual(declaration.wake, ())

        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), declarations)
            event_for = {A: SOURCE, B: TARGET, C: "3" * 32}
            for item, event in event_for.items():
                store.append("work", {"kind": "item", "item": item, "rev": 1},
                             "role:worker", id=event, refs=[])

            def append(body):
                body = {**body, "source_event": event_for[body["source_item"]],
                        "target_event": event_for[body["target_item"]]}
                identifier = LINEAGE.edge_id(body["source_item"], body["source_event"], body["target_item"])
                refs = [body["source_event"], body["target_event"]]
                store.append("work_lineage", body, "role:worker", id=identifier, refs=refs)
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

    def test_source_event_lookup_uses_exact_index_and_one_page(self):
        declarations = parse_queues(tomllib.loads((EXAMPLE / "queues.toml").read_text())["queues"])
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), declarations)
            other_event = "3" * 32
            for item, event in ((A, SOURCE), (B, TARGET), (C, other_event)):
                store.append("work", {"kind": "item", "item": item, "rev": 1,
                                       "title": "Title", "status": "open"},
                             "role:worker", id=event, refs=[])

            for target, target_event in ((B, TARGET), (C, other_event)):
                body = {**EDGE, "target_item": target, "target_event": target_event}
                identifier = LINEAGE.edge_id(A, SOURCE, target)
                store.append("work_lineage", body, "role:worker", id=identifier,
                             refs=[SOURCE, target_event])

            def query(args):
                return query_queue(store, args["queue"], "role:worker",
                                   query=args["query"], cursor=args.get("cursor"))

            read = Mock(side_effect=query)
            result = LINEAGE.project_source_event(read, SOURCE)
            read.assert_called_once()
            self.assertEqual(read.call_args.args[0]["query"]["scope"],
                             {"field": "body.source_event", "value": SOURCE})
            self.assertEqual(read.call_args.args[0]["query"]["limit"], 1)
            self.assertEqual(len(result["edges"]), 1)
            self.assertEqual(result["edges"][0]["source_event"], SOURCE)
            self.assertIsInstance(result["next"], str)
            self.assertEqual(LINEAGE.project_source_event(query, "4" * 32)["edges"], [])

        incomplete = Mock(return_value=page(next="more", pending=True, more=None))
        with self.assertRaisesRegex(ValueError, "source-event lineage query is incomplete"):
            LINEAGE.project_source_event(incomplete, SOURCE)
        incomplete.assert_called_once()

    def test_removed_edge_lifetime_tracks_exact_endpoint_history(self):
        declarations = dict(parse_queues(tomllib.loads((EXAMPLE / "queues.toml").read_text())["queues"]))
        declarations["work"] = replace(declarations["work"], operation_retain_days=1)
        declarations["work_lineage"] = replace(declarations["work_lineage"], operation_retain_days=1)
        body = {**EDGE, "source_rev": 2}
        identifier = LINEAGE.edge_id(body["source_item"], body["source_event"], body["target_item"])
        seed, receipt, other_target = "a" * 32, "b" * 32, "3" * 32
        base = dt.datetime(2035, 1, 1, tzinfo=dt.timezone.utc)
        created = base.isoformat()
        removed = (base + dt.timedelta(seconds=1)).isoformat()
        endpoint_expiry = (base + dt.timedelta(days=2)).isoformat()
        sibling_removal = (base + dt.timedelta(days=3)).isoformat()
        edge_expiry = (base + dt.timedelta(days=5)).isoformat()
        with tempfile.TemporaryDirectory() as root:
            store = QueueStore(Path(root), declarations)
            events = (
                (seed, {"kind": "item", "item": A, "rev": 1, "status": "open"}, []),
                (SOURCE, {"kind": "transition", "item": A, "rev": 2, "status": "continued",
                         "delivery_schema": 1, "delivery": "null\n"}, [seed]),
                (receipt, {"kind": "completion", "item": A, "rev": 2, "status": "continued"}, [SOURCE]),
                (TARGET, {"kind": "item", "item": B, "rev": 1, "status": "open"}, []),
                (other_target, {"kind": "item", "item": C, "rev": 1, "status": "open"}, []),
            )
            for event, event_body, refs in events:
                store.append("work", event_body, "role:worker", id=event, refs=refs, now=created)
            sibling = {**body, "target_item": C, "target_event": other_target}
            sibling_id = LINEAGE.edge_id(A, SOURCE, C)
            for edge, edge_id in ((body, identifier), (sibling, sibling_id)):
                store.append("work_lineage", edge, "role:worker", id=edge_id,
                             refs=[edge["source_event"], edge["target_event"]], now=created)
            with self.assertRaises(Denied):
                store.remove(identifier, "role:worker", now=removed)
            store.remove(identifier, "operator", now=removed)

            def query(args):
                return query_queue(store, args["queue"], "role:worker",
                                   query=args["query"], cursor=args.get("cursor"))

            with patch("mizu.kernel.queue_query.now", return_value=endpoint_expiry):
                with self.assertRaisesRegex(ValueError, "removed lineage row"):
                    LINEAGE.project_page(query, A, "outgoing", limit=2)

            # A sibling edge shares the source event and keeps the removed
            # edge's tombstone visible after the B endpoint itself retires.
            store.remove(TARGET, "operator", now=removed)
            with self.assertRaisesRegex(Denied, "No message"):
                store.message(TARGET, "role:worker", now=endpoint_expiry)
            with patch("mizu.kernel.queue_query.now", return_value=endpoint_expiry):
                with self.assertRaisesRegex(ValueError, "removed lineage row"):
                    LINEAGE.project_page(query, A, "outgoing", limit=2)

            store.remove(sibling_id, "operator", now=sibling_removal)
            for event, _event_body, _refs in events:
                if event != TARGET:
                    store.remove(event, "operator", now=sibling_removal)
            for event, _event_body, _refs in events:
                if event != TARGET:
                    with self.assertRaisesRegex(Denied, "No message"):
                        store.message(event, "role:worker", now=edge_expiry)
            with patch("mizu.kernel.queue_query.now", return_value=edge_expiry):
                self.assertEqual(LINEAGE.project_page(query, A, "outgoing", limit=2)["edges"], [])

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
