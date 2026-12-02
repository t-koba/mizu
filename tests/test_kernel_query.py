"""Declarative queries over typed relations: grammar, bounds and row visibility."""
import copy
import datetime as dt
import functools
import json
import unittest

import support  # noqa: F401 -- puts src on sys.path for the standalone unittest run

from mizu.errors import Denied, LimitExceeded
from mizu.kernel.query import (
    MAX_ARGS, MAX_DEPTH, MAX_IN_VALUES, MAX_ORDER, MAX_PATTERN_CHARS,
    MAX_VALUE_CHARS, Relation, evaluate,
)

UTC = dt.timezone.utc


def at(hour):
    return dt.datetime(2026, 1, 1, hour, tzinfo=UTC)


# Schemas and field names belong to the caller, not to the kernel.
M = Relation("m", {"id": "str", "queue": "str", "seq": "int", "author": "str",
                   "at": "datetime", "deliver_at": "datetime", "body_kind": "str"}, key="id")
R = Relation("r", {"from_id": "str", "to_id": "str", "ref_author": "str"}, key="from_id")
D = Relation("d", {"msg_id": "str", "principal": "str", "unit": "str", "at": "datetime"},
             key="msg_id")
SCHEMAS = {"m": M, "r": R, "d": D}

MESSAGES = [
    {"id": "m1", "queue": "Q", "seq": 1, "author": "alice", "at": at(1),
     "deliver_at": at(2), "body_kind": "alpha-1"},
    {"id": "m2", "queue": "Q", "seq": 2, "author": "bob", "at": at(2),
     "deliver_at": at(3), "body_kind": "beta-1"},
    {"id": "m3", "queue": "Q", "seq": 3, "author": "carol", "at": at(3),
     "deliver_at": at(4), "body_kind": "alpha-2"},
    {"id": "m4", "queue": "OTHER", "seq": 4, "author": "dave", "at": at(4),
     "deliver_at": at(5), "body_kind": "beta-2"},
    {"id": "m5", "queue": "Q", "seq": 5, "author": "erin", "at": at(5),
     "deliver_at": at(6), "body_kind": "alpha-3"},
]
REFS = [
    {"from_id": "m2", "to_id": "m1", "ref_author": "alice"},
    {"from_id": "m3", "to_id": "m1", "ref_author": "bob"},
    {"from_id": "m4", "to_id": "m3", "ref_author": "alice"},
    {"from_id": "m5", "to_id": "m2", "ref_author": "carol"},
]
FACTS = [
    {"msg_id": "m2", "principal": "p", "unit": "u2", "at": at(6)},
    {"msg_id": "m1", "principal": "p", "unit": "u1", "at": at(5)},
    {"msg_id": "m3", "principal": "q", "unit": "u3", "at": at(4)},
]


def all_fields(name, row):
    return dict(row)


class MemoryKeysetSource:
    """Immutable ordered fixture; a real source owns a maintained index."""

    relation = "r"
    key = "id"
    order = (("rank", False), ("id", False))
    revision = "fixture-v1"
    visibility_id = "reader-1"

    def __init__(self, rows, revision="fixture-v1", order=None, *, relation="r"):
        self.relation = relation
        self.revision = revision
        if order is not None:
            self.order = order
        self._rows = tuple(sorted((dict(row) for row in rows),
                                  key=functools.cmp_to_key(self._compare_rows)))
        self._keys = tuple(self._order_key(row) for row in self._rows)
        if len(set(row[self.key] for row in self._rows)) != len(self._rows):
            raise ValueError("fixture key must be unique")
        self.calls = []

    def _order_key(self, row):
        return tuple(row[field] for field, _ in self.order)

    def _compare_values(self, left, right):
        for (field, desc), a, b in zip(self.order, left, right, strict=True):
            if a != b:
                return (-1 if a > b else 1) if desc else (-1 if a < b else 1)
        return 0

    def _compare_rows(self, left, right):
        return self._compare_values(self._order_key(left), self._order_key(right))

    def _upper_bound(self, key):
        low, high = 0, len(self._keys)
        while low < high:
            middle = (low + high) // 2
            if self._compare_values(self._keys[middle], key) <= 0:
                low = middle + 1
            else:
                high = middle
        return low

    def iter_after(self, key):
        start = 0 if key is None else self._upper_bound(key)
        call = {"after": key, "visited": []}
        self.calls.append(call)
        for index in range(start, len(self._rows)):
            row = self._rows[index]
            call["visited"].append(self._order_key(row))
            yield dict(row)

    def has_after(self, key):
        return bool(self._keys) if key is None else self._upper_bound(key) < len(self._keys)


class MemoryLookupSource:
    visibility_id = "reader-1"

    def __init__(self, relation, buckets, revision="fixture-v1"):
        self.relation = relation
        self.revision = revision
        self.buckets = buckets
        self.calls = []

    def lookup(self, pairs, outer, predicate):
        key = tuple(outer[left] for left, _ in pairs)
        self.calls.append((pairs, key, predicate))
        for row in self.buckets.get(key, ()):
            yield dict(row)


class KernelQueryTests(unittest.TestCase):
    def setUp(self):
        self.relations = {"m": copy.deepcopy(MESSAGES), "r": copy.deepcopy(REFS),
                          "d": copy.deepcopy(FACTS)}

    def run_query(self, query, *, visible=all_fields, max_rows=1000, max_bytes=1 << 20,
                  cursor=0, relations=None, schemas=SCHEMAS):
        return evaluate(relations if relations is not None else self.relations, schemas,
                        query, visible=visible, max_rows=max_rows,
                        max_bytes=max_bytes, cursor=cursor)

    def base_ids(self, where, **kwargs):
        query = {"relation": "m", "where": where, "select": ["id"],
                 "order": [{"field": "seq", "desc": False}], "limit": 20}
        result = self.run_query(query, **kwargs)
        return [row["id"] for row in result["rows"]]

    def test_keyset_source_pages_unindexed_filter_in_global_key_order(self):
        schema = Relation("r", {"id": "str", "rank": "int", "kind": "str"}, key="id")
        source = MemoryKeysetSource([
            {"id": "m30", "rank": 30, "kind": "miss"},
            {"id": "m20", "rank": 20, "kind": "match"},
            {"id": "m10", "rank": 10, "kind": "match"},
        ])
        query = {"relation": "r", "where": {"op": "eq", "field": "kind",
                                                "value": "match"},
                 "select": ["rank"], "order": [{"field": "rank", "desc": False}],
                 "limit": 1}

        def page(cursor=0, *, current_query=query, visibility="reader-1", max_rows=2,
                 current_source=source, visible=all_fields):
            return evaluate({"r": current_source}, {"r": schema}, current_query,
                            visible=visible, max_rows=max_rows, max_bytes=1024,
                            cursor=cursor, visibility_id=visibility)

        first = page()
        self.assertEqual(first["rows"], [{"rank": 10}])
        self.assertTrue(first["pending"])
        self.assertIsNone(first["more"])
        self.assertEqual(first["next"]["after"], [10, "m10"])
        self.assertEqual(set(first["next"]), {"kind", "revision", "binding", "after"})
        self.assertEqual(source.calls[0]["visited"], [(10, "m10")])

        second = page(first["next"])
        self.assertEqual(second["rows"], [{"rank": 20}])
        self.assertTrue(second["pending"])
        self.assertEqual(source.calls[1]["visited"], [(20, "m20")])
        replay = page(first["next"])
        self.assertEqual(replay, second)
        self.assertEqual(source.calls[2]["visited"], [(20, "m20")])

        final = page(second["next"])
        self.assertEqual(final["rows"], [])
        self.assertFalse(final["pending"])
        self.assertFalse(final["more"])
        self.assertEqual([row["rank"] for row in first["rows"] + second["rows"]],
                         [10, 20])
        self.assertTrue(all(len(call["visited"]) <= 2 for call in source.calls))

        with self.assertRaises(Denied):
            page(first["next"], current_query={**query, "limit": 2})
        with self.assertRaises(Denied):
            page(first["next"], visibility="reader-2")
        with self.assertRaises(Denied):
            page(first["next"], max_rows=1)
        # A count-enabled query has its own cursor state and cannot resume a
        # continuation created without count.
        with self.assertRaises(Denied):
            page(first["next"], current_query={**query, "count": True})
        changed_source = MemoryKeysetSource(
            [{"id": "m10", "rank": 10, "kind": "match"},
             {"id": "m20", "rank": 20, "kind": "match"}],
            revision="fixture-v2")
        with self.assertRaises(Denied):
            page(first["next"], current_source=changed_source)
        with self.assertRaises(Denied):
            page(first["next"], visible=lambda name, row: None)
        with self.assertRaises(Denied):
            page(first["next"], visible=lambda name, row: {})


    def test_keyset_count_accumulates_across_sparse_pages_and_replays(self):
        schema = Relation("r", {"id": "str", "rank": "int", "kind": "str"}, key="id")
        rows = [
            {"id": "m1", "rank": 1, "kind": "miss"},
            {"id": "m2", "rank": 2, "kind": "miss"},
            {"id": "m3", "rank": 3, "kind": "match"},
            {"id": "m4", "rank": 4, "kind": "match"},
        ]
        source = MemoryKeysetSource(rows)
        query = {"relation": "r", "where": {"op": "eq", "field": "kind",
                                                "value": "match"},
                 "select": ["id"], "order": [{"field": "rank", "desc": False}],
                 "limit": 1, "count": True}

        def page(cursor=0, current_source=source):
            return evaluate({"r": current_source}, {"r": schema}, query,
                            visible=all_fields, max_rows=2, max_bytes=1024,
                            cursor=cursor, visibility_id="reader-1")

        first = page()
        self.assertEqual(first["rows"], [])
        self.assertTrue(first["pending"])
        self.assertIsNone(first["count"])
        self.assertEqual(first["next"]["after"], [2, "m2"])
        self.assertEqual(first["next"]["count"], 0)

        second = page(first["next"])
        self.assertEqual(second["rows"], [{"id": "m3"}])
        self.assertTrue(second["pending"])
        self.assertIsNone(second["count"])
        self.assertEqual(second["next"]["count"], 1)
        self.assertEqual(page(first["next"]), second)

        final = page(second["next"])
        self.assertEqual(final["rows"], [{"id": "m4"}])
        self.assertFalse(final["pending"])
        self.assertIsNone(final["next"])
        self.assertEqual(final["count"], 2)

        changed = MemoryKeysetSource(rows, revision="fixture-v2")
        with self.assertRaises(Denied):
            page(first["next"], current_source=changed)

    def test_keyset_count_retries_byte_limited_projection_without_double_counting(self):
        schema = Relation("r", {"id": "str", "rank": "int", "kind": "str"}, key="id",
                          select_only=frozenset({"payload"}))
        payload = {"items": ["é", "\n"], "refs": ["b", "a", "b"]}
        source = MemoryKeysetSource([
            {"id": "m1", "rank": 1, "kind": "match", "payload": payload},
            {"id": "m2", "rank": 2, "kind": "match", "payload": payload},
        ])
        query = {"relation": "r", "where": {"op": "eq", "field": "kind", "value": "match"},
                 "select": ["id", "payload"], "order": [{"field": "rank", "desc": False}],
                 "limit": 10, "count": True}
        projected = {"id": "m1", "payload": payload}
        one_row = len(json.dumps(projected, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))

        def page(cursor=0, *, max_bytes=one_row):
            return evaluate({"r": source}, {"r": schema}, query, visible=all_fields,
                            max_rows=10, max_bytes=max_bytes, cursor=cursor,
                            visibility_id="reader-1")

        with self.assertRaisesRegex(LimitExceeded, "cannot hold one row"):
            page(max_bytes=one_row - 1)
        first = page()
        self.assertEqual(first["rows"], [projected])
        self.assertTrue(first["pending"])
        self.assertIsNone(first["more"])
        self.assertIsNone(first["count"])
        self.assertEqual(first["next"]["after"], [1, "m1"])
        self.assertEqual(first["next"]["count"], 1)

        final = page(first["next"])
        self.assertEqual(final["rows"], [{**projected, "id": "m2"}])
        self.assertFalse(final["pending"])
        self.assertIsNone(final["next"])
        self.assertEqual(final["count"], 2)

    def test_keyset_source_advances_over_sparse_unindexed_predicate(self):
        schema = Relation("r", {"id": "str", "rank": "int", "kind": "str"}, key="id")
        source = MemoryKeysetSource([
            {"id": "m1", "rank": 1, "kind": "miss"},
            {"id": "m2", "rank": 2, "kind": "miss"},
            {"id": "m3", "rank": 3, "kind": "match"},
        ])
        query = {"relation": "r", "where": {"op": "eq", "field": "kind",
                                                "value": "match"},
                 "select": ["rank"], "order": [{"field": "rank", "desc": False}],
                 "limit": 1}
        first = evaluate({"r": source}, {"r": schema}, query, visible=all_fields,
                         max_rows=2, max_bytes=1024, visibility_id="reader-1")
        self.assertEqual(first["rows"], [])
        self.assertTrue(first["pending"])
        self.assertEqual(first["next"]["after"], [2, "m2"])

        second = evaluate({"r": source}, {"r": schema}, query, visible=all_fields,
                          max_rows=2, max_bytes=1024, cursor=first["next"],
                          visibility_id="reader-1")
        self.assertEqual(second["rows"], [{"rank": 3}])
        self.assertFalse(second["pending"])
        self.assertEqual(source.calls[0]["visited"], [(1, "m1"), (2, "m2")])
        self.assertEqual(source.calls[1]["visited"], [(3, "m3")])

    def test_keyset_source_allows_unique_tie_beyond_explicit_order_limit(self):
        ordered = [f"f{index}" for index in range(MAX_ORDER)]
        fields = {"id": "str", **{field: "int" for field in ordered}}
        schema = Relation("r", fields, key="id")
        rows = [
            {"id": "b", **{field: 1 for field in ordered}},
            {"id": "a", **{field: 1 for field in ordered}},
        ]
        source_order = tuple((field, False) for field in ordered) + (("id", False),)
        source = MemoryKeysetSource(rows, order=source_order)
        query = {"relation": "r", "select": ["id"],
                 "order": [{"field": field, "desc": False} for field in ordered],
                 "limit": 1}

        plain_first = evaluate({"r": rows}, {"r": schema}, query, visible=all_fields,
                               max_rows=2, max_bytes=1024, cursor=0)
        plain_second = evaluate({"r": rows}, {"r": schema}, query, visible=all_fields,
                                max_rows=2, max_bytes=1024, cursor=plain_first["next"])
        keyed_first = evaluate({"r": source}, {"r": schema}, query, visible=all_fields,
                               max_rows=2, max_bytes=1024, visibility_id="reader-1")
        keyed_second = evaluate({"r": source}, {"r": schema}, query, visible=all_fields,
                                max_rows=2, max_bytes=1024, cursor=keyed_first["next"],
                                visibility_id="reader-1")

        self.assertEqual(plain_first["rows"], [{"id": "a"}])
        self.assertEqual(keyed_first["rows"], plain_first["rows"])
        self.assertEqual(keyed_second["rows"], plain_second["rows"])
        self.assertFalse(keyed_second["pending"])
        self.assertEqual(keyed_first["next"]["after"], [1] * MAX_ORDER + ["a"])

    def test_keyset_source_preserves_descending_order_and_unique_ties(self):
        schema = Relation("r", {"id": "str", "rank": "int", "kind": "str"}, key="id")
        source = MemoryKeysetSource([
            {"id": "b", "rank": 2, "kind": "match"},
            {"id": "a", "rank": 2, "kind": "match"},
            {"id": "c", "rank": 1, "kind": "match"},
        ], order=(("rank", True), ("id", False)))
        query = {"relation": "r", "select": ["id"],
                 "order": [{"field": "rank", "desc": True}], "limit": 1}

        first = evaluate({"r": source}, {"r": schema}, query, visible=all_fields,
                         max_rows=3, max_bytes=1024, visibility_id="reader-1")
        second = evaluate({"r": source}, {"r": schema}, query, visible=all_fields,
                          max_rows=3, max_bytes=1024, cursor=first["next"],
                          visibility_id="reader-1")
        third = evaluate({"r": source}, {"r": schema}, query, visible=all_fields,
                         max_rows=3, max_bytes=1024, cursor=second["next"],
                         visibility_id="reader-1")

        self.assertEqual(first["rows"], [{"id": "a"}])
        self.assertEqual(second["rows"], [{"id": "b"}])
        self.assertEqual(third["rows"], [{"id": "c"}])
        self.assertFalse(third["pending"])
        self.assertEqual([first["next"]["after"], second["next"]["after"]],
                         [[2, "a"], [2, "b"]])
        self.assertEqual([key for call in source.calls for key in call["visited"]],
                         [(2, "a"), (2, "b"), (1, "c")])

    def keyset_join_page(self, where, sources, *, cursor=0, limit=20, max_rows=100,
                         visible=all_fields, count=False):
        query = {"relation": "m", "where": where, "select": ["id"], "limit": limit,
                 "order": [{"field": "seq", "desc": False}]}
        if count:
            query["count"] = True
        return evaluate(sources, SCHEMAS, query, visible=visible, visibility_id="reader-1",
                        max_rows=max_rows, max_bytes=1024, cursor=cursor)

    def message_index(self, rows=MESSAGES):
        return MemoryKeysetSource(rows, order=(("seq", False), ("id", False)), relation="m")

    def test_keyset_correlated_exists_and_not_exists_recheck_lookup_candidates(self):
        # Each candidate for m2 fails a different part of the join.
        refs = MemoryLookupSource("r", {("m1",): [REFS[1], REFS[0]],
                                        ("m2",): [REFS[0], REFS[3]], ("m3",): [REFS[2]]})
        sources = {"m": self.message_index(), "r": refs}
        for op, expected in (("exists", ["m1", "m3"]), ("not_exists", ["m2", "m4", "m5"])):
            with self.subTest(op=op):
                refs.calls.clear()
                where = {"op": op, "relation": "r", "on": {"id": "to_id"},
                         "where": {"op": "eq", "field": "ref_author", "value": "alice"}}
                result = self.keyset_join_page(where, sources)
                self.assertEqual([row["id"] for row in result["rows"]], expected)
                self.assertEqual(self.base_ids(where), expected)
                self.assertFalse(result["pending"])
                self.assertEqual(refs.calls, [((("id", "to_id"),), (row["id"],),
                                               ("eq", "ref_author", "alice")) for row in MESSAGES])


    def test_keyset_joined_anti_join_count_is_resumable(self):
        where = {"op": "not_exists", "relation": "r", "on": {"id": "to_id"},
                 "where": {"op": "eq", "field": "ref_author", "value": "alice"}}
        refs = MemoryLookupSource("r", {
            ("m1",): [{"from_id": "r1", "to_id": "m1", "ref_author": "alice"}],
            ("m3",): [{"from_id": "r3", "to_id": "m3", "ref_author": "bob"}],
        })
        sources = {"m": self.message_index(MESSAGES[:3]), "r": refs}

        first = self.keyset_join_page(where, sources, limit=1, max_rows=2, count=True)
        self.assertEqual(first["rows"], [])
        self.assertTrue(first["pending"])
        self.assertIsNone(first["count"])
        self.assertEqual(first["next"]["count"], 0)

        second = self.keyset_join_page(where, sources, cursor=first["next"],
                                       limit=1, max_rows=2, count=True)
        self.assertEqual(second["rows"], [{"id": "m2"}])
        self.assertTrue(second["pending"])
        self.assertIsNone(second["count"])
        self.assertEqual(second["next"]["count"], 1)
        self.assertEqual(self.keyset_join_page(where, sources, cursor=first["next"],
                                               limit=1, max_rows=2, count=True), second)

        changed_refs = MemoryLookupSource("r", refs.buckets, revision="fixture-v2")
        with self.assertRaises(Denied):
            self.keyset_join_page(where, {"m": sources["m"], "r": changed_refs},
                                  cursor=first["next"], limit=1, max_rows=2, count=True)

        final = self.keyset_join_page(where, sources, cursor=second["next"],
                                      limit=1, max_rows=2, count=True)
        self.assertEqual(final["rows"], [{"id": "m3"}])
        self.assertFalse(final["pending"])
        self.assertEqual(final["count"], 2)

    def test_keyset_null_join_key_skips_lookup_and_does_not_spend_peer_budget(self):
        outer_schema = Relation("m", {"id": "str", "maybe": "str"},
                                key="id", nullable=frozenset({"maybe"}))
        peer_schema = Relation("r", {"to_id": "str", "ref_author": "str"})
        schemas = {"m": outer_schema, "r": peer_schema}
        root = MemoryKeysetSource([{"id": "m-null", "maybe": None}],
                                  order=(("id", False),), relation="m")
        refs = MemoryLookupSource("r", {(None,): [{"to_id": "m-null", "ref_author": "alice"}]})
        query = {"relation": "m", "where": {
            "op": "not_exists", "relation": "r", "on": {"maybe": "to_id"}},
            "select": ["id"], "order": [{"field": "id", "desc": False}]}
        result = evaluate({"m": root, "r": refs}, schemas, query, visible=all_fields,
                          visibility_id="reader-1", max_rows=1, max_bytes=1024)
        self.assertEqual(result["rows"], [{"id": "m-null"}])
        self.assertEqual(refs.calls, [])

    def test_keyset_lookup_rejects_invalid_or_unauthorized_rows(self):
        where = {"op": "not_exists", "relation": "r", "on": {"id": "to_id"},
                 "where": {"op": "eq", "field": "ref_author", "value": "alice"}}
        root = self.message_index(MESSAGES[:1])
        for peer, peer_view, error in (
            ({**REFS[0], "ref_author": 0}, None, r"declared row\.ref_author"),
            (REFS[0], None, "unauthorized row"),
            (REFS[0], {"to_id": "m1"}, "not visible"),
        ):
            with self.subTest(error=error):
                refs = MemoryLookupSource("r", {("m1",): [peer]})
                with self.assertRaisesRegex(Denied, error):
                    self.keyset_join_page(where, {"m": root, "r": refs}, visible=(
                        lambda name, row: peer_view if name == "r" else dict(row)))

    def test_keyset_lookup_charges_shared_budget_before_deciding_absence(self):
        where = {"op": "not_exists", "relation": "r", "on": {"id": "to_id"},
                 "where": {"op": "eq", "field": "ref_author", "value": "dave"}}
        refs = MemoryLookupSource("r", {("m1",): REFS[:2]})
        sources = {"m": self.message_index(MESSAGES[:2]), "r": refs}
        with self.assertRaises(LimitExceeded):
            self.keyset_join_page(where, sources, max_rows=2)
        first = self.keyset_join_page(where, sources, max_rows=3)
        self.assertEqual(first["rows"], [{"id": "m1"}])
        self.assertTrue(first["pending"])
        last = self.keyset_join_page(where, sources, max_rows=3, cursor=first["next"])
        self.assertEqual(last["rows"], [{"id": "m2"}])
        self.assertFalse(last["pending"])

    def test_keyset_later_join_budget_exhaustion_preserves_progress(self):
        where = {"op": "not_exists", "relation": "r", "on": {"id": "to_id"},
                 "where": {"op": "eq", "field": "ref_author", "value": "alice"}}
        nonmatching = [
            {"from_id": "r2", "to_id": "m2", "ref_author": "bob"},
            {"from_id": "r3", "to_id": "m2", "ref_author": "carol"},
        ]

        # m1 consumes its root and one matching peer but emits nothing. m2
        # cannot fit in the remaining budget, so return an empty continuation
        # after m1 and retry m2 on the next page.
        refs = MemoryLookupSource("r", {
            ("m1",): [{"from_id": "r1", "to_id": "m1", "ref_author": "alice"}],
            ("m2",): nonmatching,
        })
        sources = {"m": self.message_index(MESSAGES[:2]), "r": refs}
        first = self.keyset_join_page(where, sources, limit=1, max_rows=3)
        self.assertEqual(first["rows"], [])
        self.assertTrue(first["pending"])
        self.assertEqual(first["next"]["after"], [1, "m1"])
        second = self.keyset_join_page(where, sources, limit=1, max_rows=3,
                                       cursor=first["next"])
        self.assertEqual(second["rows"], [{"id": "m2"}])
        self.assertFalse(second["pending"])

        # With a larger output limit, retain an earlier result if a later
        # root's peers exhaust the page budget.
        refs = MemoryLookupSource("r", {("m2",): nonmatching})
        sources = {"m": self.message_index(MESSAGES[:2]), "r": refs}
        first = self.keyset_join_page(where, sources, limit=2, max_rows=3)
        self.assertEqual(first["rows"], [{"id": "m1"}])
        self.assertTrue(first["pending"])
        self.assertEqual(first["next"]["after"], [1, "m1"])
        second = self.keyset_join_page(where, sources, limit=2, max_rows=3,
                                       cursor=first["next"])
        self.assertEqual(second["rows"], [{"id": "m2"}])
        self.assertFalse(second["pending"])

    def test_keyset_lookup_limit_errors_are_not_mistaken_for_budget_boundaries(self):
        class FailingLookup(MemoryLookupSource):
            def lookup(self, pairs, outer, predicate):
                if outer["id"] == "m1":
                    return iter(())
                raise LimitExceeded("lookup source failure")

        where = {"op": "not_exists", "relation": "r", "on": {"id": "to_id"}}
        sources = {"m": self.message_index(MESSAGES[:2]), "r": FailingLookup("r", {})}
        with self.assertRaisesRegex(LimitExceeded, "lookup source failure"):
            self.keyset_join_page(where, sources, limit=2, max_rows=3)

    def test_keyset_cursor_binds_each_lookup_in_recursive_existence(self):
        where = {"op": "exists", "relation": "r", "on": {"id": "to_id"}, "where": {
            "op": "not_exists", "relation": "d", "on": {"from_id": "msg_id"},
            "where": {"op": "eq", "field": "principal", "value": "p"},
        }}
        root = self.message_index(MESSAGES[:2])
        refs = MemoryLookupSource("r", {("m1",): REFS[:2], ("m2",): REFS[3:]})
        facts = MemoryLookupSource("d", {("m2",): FACTS[:1], ("m3",): FACTS[2:]})
        sources = {"m": root, "r": refs, "d": facts}
        first = self.keyset_join_page(where, sources, limit=1)
        self.assertEqual(first["rows"], [{"id": "m1"}])
        self.assertTrue(first["pending"])
        self.assertEqual(refs.calls, [((("id", "to_id"),), ("m1",), None)])
        self.assertEqual(facts.calls, [((("from_id", "msg_id"),), (key,),
                                        ("eq", "principal", "p")) for key in ("m2", "m3")])
        last = self.keyset_join_page(where, sources, limit=1, cursor=first["next"])
        self.assertEqual(last["rows"], [{"id": "m2"}])
        self.assertFalse(last["pending"])
        for source in (refs, facts):
            with self.subTest(relation=source.relation):
                replacement = MemoryLookupSource(source.relation, source.buckets, "fixture-v2")
                with self.assertRaisesRegex(Denied, "continuation is invalid or stale"):
                    self.keyset_join_page(where, {**sources, source.relation: replacement},
                                          limit=1, cursor=first["next"])
        self.assertEqual(len(root.calls), 2)

    def test_keyset_rejects_missing_and_mismatched_lookups_before_scanning(self):
        where = {"op": "or", "args": [
            {"op": "eq", "field": "id", "value": "m1"},
            {"op": "not", "arg": {"op": "exists", "relation": "r", "on": {"id": "to_id"}}},
        ]}
        root = self.message_index(MESSAGES[:1])
        with self.assertRaises(Denied):
            self.keyset_join_page(where, {"m": root})
        wrong_view = MemoryLookupSource("r", {})
        wrong_view.visibility_id = "reader-2"
        for invalid in (REFS, wrong_view, MemoryLookupSource("d", {}),
                        MemoryLookupSource("r", {}, ""), MemoryLookupSource("r", {}, "x" * 257)):
            with self.subTest(invalid=invalid):
                with self.assertRaises(Denied):
                    self.keyset_join_page(where, {"m": root, "r": invalid})
        self.assertEqual(root.calls, [])

    def test_anti_join_excludes_authored_references_and_counts(self):
        where = {"op": "and", "args": [
            {"op": "eq", "field": "queue", "value": "Q"},
            {"op": "not_exists", "relation": "r", "on": {"id": "to_id"},
             "where": {"op": "eq", "field": "ref_author", "value": "alice"}},
        ]}
        result = self.run_query({"relation": "m", "where": where, "select": ["id"],
                                 "order": [{"field": "seq", "desc": False}],
                                 "limit": 20, "count": True})
        self.assertEqual(result["rows"], [{"id": "m2"}, {"id": "m5"}])
        self.assertEqual(result["count"], 2)
        self.assertFalse(result["more"])
        self.assertEqual(result["next"], 2)
        self.assertEqual(set(result), {"rows", "next", "more", "count"})

    def test_field_predicate_and_order_select_earliest_rows(self):
        result = self.run_query({"relation": "d",
                                 "where": {"op": "eq", "field": "principal", "value": "p"},
                                 "order": [{"field": "at", "desc": False}],
                                 "select": ["msg_id", "at"], "limit": 10})
        self.assertEqual([row["msg_id"] for row in result["rows"]], ["m1", "m2"])
        self.assertEqual([row["at"] for row in result["rows"]], [at(5), at(6)])
        self.assertIsNone(result["count"])

    def test_exists_probes_both_reference_directions(self):
        incoming = self.base_ids({"op": "exists", "relation": "r", "on": {"id": "to_id"}})
        outgoing = self.base_ids({"op": "exists", "relation": "r", "on": {"id": "from_id"}})
        self.assertEqual(incoming, ["m1", "m2", "m3"])
        self.assertEqual(outgoing, ["m2", "m3", "m4", "m5"])

    def test_regex_matches_a_declared_string_field(self):
        ids = self.base_ids({"op": "regex", "field": "body_kind", "pattern": "^alpha-[0-9]+$"})
        self.assertEqual(ids, ["m1", "m3", "m5"])

    def test_scalar_predicates_are_typed_and_comparable(self):
        cases = (
            ({"op": "lt", "field": "seq", "value": 3}, ["m1", "m2"]),
            ({"op": "le", "field": "seq", "value": 2}, ["m1", "m2"]),
            ({"op": "gt", "field": "seq", "value": 4}, ["m5"]),
            ({"op": "ge", "field": "seq", "value": 4}, ["m4", "m5"]),
            ({"op": "between", "field": "seq", "low": 2, "high": 4}, ["m2", "m3", "m4"]),
            ({"op": "in", "field": "id", "values": ["m5", "m1"]}, ["m1", "m5"]),
            ({"op": "not", "arg": {"op": "eq", "field": "queue", "value": "Q"}}, ["m4"]),
        )
        for predicate, expected in cases:
            with self.subTest(predicate=predicate):
                self.assertEqual(self.base_ids(predicate), expected)
        iso = self.base_ids({"op": "ge", "field": "at", "value": at(4).isoformat()})
        self.assertEqual(iso, ["m4", "m5"])

    def test_visibility_filters_rows_before_checks_and_counts(self):
        def visible(name, row):
            if name == "m" and row["id"] == "m2":
                return None
            allowed = dict(row)
            if name == "m":
                allowed.pop("author", None)
            return allowed

        query = {"relation": "m", "where": {"op": "eq", "field": "queue", "value": "Q"},
                 "select": ["id"], "order": [{"field": "seq", "desc": False}],
                 "limit": 20, "count": True}
        result = self.run_query(query, visible=visible)
        self.assertEqual([row["id"] for row in result["rows"]], ["m1", "m3", "m5"])
        self.assertEqual(result["count"], 3)

        with self.assertRaises(Denied):
            self.run_query({"relation": "m",
                            "where": {"op": "eq", "field": "author", "value": "alice"}},
                           visible=visible)
        with self.assertRaises(Denied):
            self.run_query({"relation": "m", "select": ["id", "author"]}, visible=visible)
        with self.assertRaises(Denied):
            self.run_query({"relation": "m", "order": [{"field": "author", "desc": False}]},
                           visible=visible)

    def test_hidden_peer_field_and_row_cannot_be_used(self):
        def no_author(name, row):
            if name == "r":
                return {key: value for key, value in row.items() if key != "ref_author"}
            return dict(row)

        with self.assertRaises(Denied):
            self.run_query({"relation": "m", "where": {
                "op": "exists", "relation": "r", "on": {"id": "to_id"},
                "where": {"op": "eq", "field": "ref_author", "value": "alice"}}},
                visible=no_author)

        def hide_one_ref(name, row):
            if name == "r" and row["from_id"] == "m2":
                return None
            return dict(row)

        ids = self.base_ids({"op": "not_exists", "relation": "r", "on": {"id": "to_id"},
                             "where": {"op": "eq", "field": "ref_author", "value": "alice"}},
                            visible=hide_one_ref)
        self.assertEqual(ids, ["m1", "m2", "m4", "m5"])

    def test_pages_are_disjoint_and_byte_bound_continues(self):
        query = {"relation": "m", "where": {"op": "eq", "field": "queue", "value": "Q"},
                 "select": ["id"], "order": [{"field": "seq", "desc": False}], "limit": 2}
        seen = []
        cursor = 0
        while True:
            page = self.run_query(query, cursor=cursor)
            self.assertLessEqual(len(page["rows"]), 2)
            seen.extend(row["id"] for row in page["rows"])
            self.assertEqual(set(page), {"rows", "next", "more", "count"})
            if not page["more"]:
                break
            self.assertEqual(page["next"], cursor + len(page["rows"]))
            cursor = page["next"]
        self.assertEqual(seen, ["m1", "m2", "m3", "m5"])
        self.assertEqual(len(set(seen)), 4)

        one_row = len(json.dumps({"id": "m1"}, ensure_ascii=False, sort_keys=True,
                                 separators=(",", ":")))
        pages = []
        cursor = 0
        while True:
            page = self.run_query({**query, "limit": 10}, cursor=cursor, max_bytes=one_row)
            self.assertEqual(len(page["rows"]), 1)
            self.assertLessEqual(len(json.dumps(page["rows"][0], separators=(",", ":"))),
                                 one_row)
            pages.append(page["rows"][0]["id"])
            if not page["more"]:
                break
            cursor = page["next"]
        self.assertEqual(pages, ["m1", "m2", "m3", "m5"])
        with self.assertRaises(LimitExceeded):
            self.run_query({**query, "limit": 10}, max_bytes=one_row - 1)

    def test_row_bound_counts_peer_rows_and_fails_closed(self):
        query = {"relation": "m", "where": {
            "op": "and", "args": [
                {"op": "eq", "field": "queue", "value": "Q"},
                {"op": "not_exists", "relation": "r", "on": {"id": "to_id"},
                 "where": {"op": "eq", "field": "ref_author", "value": "alice"}},
            ]}, "select": ["id"], "order": [{"field": "seq", "desc": False}], "limit": 10}
        within = self.run_query(query, max_rows=17)
        self.assertEqual([row["id"] for row in within["rows"]], ["m2", "m5"])
        self.assertIsNone(within["count"])
        with self.assertRaises(LimitExceeded):
            self.run_query(query, max_rows=16)

    def test_denied_rows_do_not_change_page_or_consume_the_row_bound(self):
        schema = Relation("v", {"id": "str", "seq": "int"}, key="id")
        visible_rows = [{"id": f"k{i}", "seq": i} for i in range(1, 4)]
        denied_rows = [{"id": f"x{i}", "seq": 100 + i} for i in range(1, 6)]
        query = {"relation": "v", "where": {"op": "le", "field": "seq", "value": 3},
                 "select": ["id"], "order": [{"field": "seq", "desc": False}],
                 "limit": 2, "count": True}

        def visible(name, row):
            return dict(row) if row["id"].startswith("k") else None

        expected = None
        for extra in (0, 1, 3, len(denied_rows)):
            with self.subTest(denied_rows=extra):
                result = self.run_query(
                    query, relations={"v": visible_rows + denied_rows[:extra]},
                    schemas={"v": schema}, visible=visible, max_rows=3)
                self.assertEqual(set(result), {"rows", "next", "more", "count"})
                self.assertNotIn("examined", result)
                self.assertEqual(result["rows"], [{"id": "k1"}, {"id": "k2"}])
                self.assertEqual(result["next"], 2)
                self.assertTrue(result["more"])
                self.assertEqual(result["count"], 3)
                outcome = ("ok", result["rows"], result["next"], result["more"],
                           result["count"])
                expected = outcome if expected is None else expected
                self.assertEqual(outcome, expected)

        peer_schema = Relation("p", {"ref": "str"}, key="ref")
        hidden_peers = [{"ref": f"x{i}"} for i in range(1, 4)]
        join = {"relation": "v", "where": {
            "op": "not_exists", "relation": "p", "on": {"id": "ref"}},
                "select": ["id"], "order": [{"field": "seq", "desc": False}],
                "limit": 2, "count": True}

        def visible_peers(name, row):
            return dict(row) if name == "v" or not row["ref"].startswith("x") else None

        expected = None
        for extra in (0, 1, len(hidden_peers)):
            with self.subTest(denied_peers=extra):
                # Two visible base rows consume the bound fully; denied peers
                # used to push it over and raise even though none are readable.
                result = self.run_query(
                    join, relations={"v": visible_rows[:2], "p": hidden_peers[:extra]},
                    schemas={"v": schema, "p": peer_schema}, visible=visible_peers,
                    max_rows=2)
                self.assertEqual(set(result), {"rows", "next", "more", "count"})
                self.assertNotIn("examined", result)
                self.assertEqual(result["rows"], [{"id": "k1"}, {"id": "k2"}])
                self.assertEqual(result["next"], 2)
                self.assertFalse(result["more"])
                self.assertEqual(result["count"], 2)
                outcome = ("ok", result["rows"], result["next"], result["more"],
                           result["count"])
                expected = outcome if expected is None else expected
                self.assertEqual(outcome, expected)

    def test_invalid_expressions_and_shapes_fail_closed(self):
        eq = {"op": "eq", "field": "seq", "value": 1}
        nested = eq
        for _ in range(MAX_DEPTH):
            nested = {"op": "not", "arg": nested}
        bad_queries = [
            [], {"relation": "m", "extra": 1}, {"select": ["id"]},
            {"relation": "nope"}, {"relation": "m", "where": {"op": "wat"}},
            {"relation": "m", "where": {"op": "eq", "field": "nope", "value": 1}},
            {"relation": "m", "where": {"op": "eq", "field": "seq", "value": "1"}},
            {"relation": "m", "where": {"op": "eq", "field": "author",
                                        "value": "x" * (MAX_VALUE_CHARS + 1)}},
            {"relation": "m", "where": {"op": "eq", "field": "id", "value": "x", "extra": 1}},
            {"relation": "m", "where": {"op": "between", "field": "seq",
                                        "low": 3, "high": 1}},
            {"relation": "m", "where": {"op": "in", "field": "id",
                                        "values": ["x"] * (MAX_IN_VALUES + 1)}},
            {"relation": "m", "where": {"op": "and", "args": [eq] * (MAX_ARGS + 1)}},
            {"relation": "m", "where": {"op": "or", "args": []}},
            {"relation": "m", "where": nested},
            {"relation": "m", "where": {"op": "regex", "field": "seq", "pattern": "x"}},
            {"relation": "m", "where": {"op": "regex", "field": "id",
                                        "pattern": "x" * (MAX_PATTERN_CHARS + 1)}},
            {"relation": "m", "where": {"op": "regex", "field": "id", "pattern": "["}},
            {"relation": "m", "where": {"op": "regex", "field": "id", "pattern": "(a+)+$"}},
            {"relation": "m", "where": {"op": "regex", "field": "id", "pattern": r"^(a)\1$"}},
            {"relation": "m", "where": {"op": "regex", "field": "id",
                                        "pattern": "a*a*a*b"}},
            # Backtracking cost must be bounded by the pattern, not the field:
            # two quantifiers partition input (cubic) and an unanchored one
            # retries at every start position (quadratic).
            {"relation": "m", "where": {"op": "regex", "field": "id",
                                        "pattern": "x*x*y$"}},
            {"relation": "m", "where": {"op": "regex", "field": "id",
                                        "pattern": "x*y$"}},
            {"relation": "m", "where": {"op": "regex", "field": "id",
                                        "pattern": "^a|b*$"}},
            {"relation": "m", "where": {"op": "exists", "relation": "nope",
                                        "on": {"id": "to_id"}}},
            {"relation": "m", "where": {"op": "exists", "relation": "r", "on": {}}},
            {"relation": "m", "where": {"op": "exists", "relation": "r",
                                        "on": {"id": "nope"}}},
            {"relation": "m", "where": {"op": "exists", "relation": "r",
                                        "on": {"id": "to_id"},
                                        "where": {"op": "eq", "field": "id", "value": "x"}}},
            {"relation": "m", "select": ["id", "id"]},
            {"relation": "m", "select": ["nope"]},
            {"relation": "m", "order": [{"field": "seq", "desc": "yes"}]},
            {"relation": "m", "order": [{"field": "nope", "desc": False}]},
            {"relation": "m", "limit": 0}, {"relation": "m", "count": "yes"},
        ]
        for query in bad_queries:
            with self.subTest(query=repr(query)[:100]):
                with self.assertRaises(Denied):
                    self.run_query(query)

    def test_bad_schemas_rows_and_call_bounds_fail_closed(self):
        makers = (
            lambda: Relation("bad name", {"id": "str"}),
            lambda: Relation("m", {"id": "float"}),
            lambda: Relation("m", {"id": "str"}, key="nope"),
            lambda: {"name": "m", "fields": {"id": "str"}},
        )
        for make in makers:
            with self.subTest(make=make):
                with self.assertRaises(Denied):
                    self.run_query({"relation": "m"}, schemas={"m": make()})
        with self.assertRaises(Denied):
            self.run_query({"relation": "d"}, schemas={"n": D})

        bad_rows = [
            [{"id": "x"}],
            [{**MESSAGES[0], "extra": 1}],
            [{**MESSAGES[0], "seq": "1"}],
            [{**MESSAGES[0], "author": True}],
            [{**MESSAGES[0], "author": "x" * (MAX_VALUE_CHARS + 1)}],
            [{**MESSAGES[0], "at": dt.datetime(2026, 1, 1)}],
        ]
        for rows in bad_rows:
            with self.subTest(row=repr(rows)[:100]):
                with self.assertRaises(Denied):
                    self.run_query({"relation": "m"}, relations={"m": rows})

        query = {"relation": "m", "select": ["id"], "limit": 1}
        for kwargs in ({"max_rows": 0}, {"max_bytes": 0}, {"cursor": -1},
                       {"visible": object()}, {"max_rows": True}):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(Denied):
                    self.run_query(query, **kwargs)
        with self.assertRaises(Denied):
            self.run_query(query, cursor=6, relations={"m": MESSAGES[:2]})

    def test_regex_evaluates_a_long_declared_field(self):
        long_row = [{**MESSAGES[0], "id": "x" * 65536}]
        result = self.run_query(
            {"relation": "m", "where": {"op": "regex", "field": "id",
                                        "pattern": "^x+$"},
             "select": ["queue"], "limit": 5},
            relations={"m": long_row})
        self.assertEqual(result["rows"], [{"queue": "Q"}])
        self.assertFalse(result["more"])

    def test_long_field_single_quantifier_stays_linear(self):
        # A single anchored repetition matches on a 65 KiB field in one scan;
        # the pattern cost bound must never become a field-length refusal.
        for pattern in ("^x*y$", "^.*x$", "^[^x]*y$"):
            with self.subTest(pattern=pattern):
                long_row = [{**MESSAGES[0], "id": "x" * 65536}]
                result = self.run_query(
                    {"relation": "m", "where": {"op": "regex", "field": "id",
                                                "pattern": pattern},
                     "select": ["queue"], "limit": 5},
                    relations={"m": long_row})
                self.assertIsInstance(result["rows"], list)

    def test_cursor_reaches_rows_past_the_old_total_cap(self):
        # A per-call bound and a cursor must not cap total reachability: a page
        # whose offset is past 65536 is answerable when the caller supplies the
        # work bound. The former MAX_CALL_ROWS ceiling made it unreachable.
        schema = Relation("big", {"seq": "int"}, key="seq")
        rows = [{"seq": i} for i in range(70000)]
        query = {"relation": "big", "select": ["seq"],
                 "order": [{"field": "seq", "desc": False}], "limit": 3}
        result = self.run_query(query, relations={"big": rows}, schemas={"big": schema},
                                max_rows=70000, cursor=65536)
        self.assertEqual(result["rows"], [{"seq": 65536}, {"seq": 65537}, {"seq": 65538}])
        self.assertEqual(result["next"], 65539)
        self.assertTrue(result["more"])
        self.assertFalse(result["count"])

    def test_evaluation_does_not_mutate_its_inputs(self):
        before = copy.deepcopy(self.relations)
        result = self.run_query({"relation": "m", "where": {
            "op": "exists", "relation": "r", "on": {"id": "to_id"}},
            "select": ["id", "at"], "order": [{"field": "at", "desc": True}],
            "limit": 2, "count": True})
        self.assertEqual(self.relations, before)
        self.assertEqual(SCHEMAS["m"].fields["id"], "str")
        self.assertEqual([row["id"] for row in result["rows"]], ["m3", "m2"])
        self.assertEqual(result["count"], 3)


    def test_keyless_relation_tolerates_hidden_automatic_tie_fields(self):
        schema = Relation("x", {"a": "str", "b": "int", "body": "str"})
        rows = [{"a": "two", "b": 2, "body": "hidden-2"},
                {"a": "one", "b": 1, "body": "hidden-1"}]

        def visible(name, row):
            return {field: value for field, value in row.items() if field != "body"}

        result = self.run_query({"relation": "x", "select": ["a"], "count": True},
                                relations={"x": rows}, schemas={"x": schema},
                                visible=visible)
        self.assertEqual(result["rows"], [{"a": "one"}, {"a": "two"}])
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["next"], 2)
        self.assertFalse(result["more"])
        self.assertTrue(all("hidden" not in str(value) for row in result["rows"]
                            for value in row.values()))
        with self.assertRaises(Denied):
            self.run_query({"relation": "x", "select": ["a"],
                            "order": [{"field": "body", "desc": False}]},
                           relations={"x": rows}, schemas={"x": schema},
                           visible=visible)

    def test_keyed_relation_tolerates_hidden_key(self):
        schema = Relation("m", {"id": "str", "seq": "int", "body": "str"}, key="id")
        rows = [{"id": "k2", "seq": 2, "body": "s2"},
                {"id": "k1", "seq": 1, "body": "s1"}]

        def visible(name, row):
            return {field: value for field, value in row.items() if field != "id"}

        result = self.run_query({"relation": "m", "select": ["seq"], "count": True},
                                relations={"m": rows}, schemas={"m": schema},
                                visible=visible)
        self.assertEqual(result["rows"], [{"seq": 2}, {"seq": 1}])
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["next"], 2)
        self.assertFalse(result["more"])

    def test_hidden_tie_field_keeps_order_and_pages_stable(self):
        schema = Relation("t", {"id": "str", "rank": "int", "note": "str",
                                "body": "str"}, key="id")
        rows = [{"id": f"t{i}", "rank": 0 if i == 3 else 1,
                 "note": f"n{i}", "body": f"s{i}"} for i in range(1, 5)]
        query = {"relation": "t", "select": ["note"],
                 "order": [{"field": "rank", "desc": True}],
                 "limit": 2, "count": True}

        def narrow(name, row):
            return {field: value for field, value in row.items()
                    if field not in ("id", "body")}

        def wide(name, row):
            return {field: value for field, value in row.items() if field != "id"}

        for view in (narrow, wide):
            with self.subTest(view=view.__name__):
                first = self.run_query(query, relations={"t": rows},
                                       schemas={"t": schema}, visible=view)
                again = self.run_query(query, relations={"t": rows},
                                       schemas={"t": schema}, visible=view)
                self.assertEqual(first, again)
                self.assertEqual(first["rows"], [{"note": "n1"}, {"note": "n2"}])
                self.assertEqual(first["count"], 4)
                self.assertNotIn("examined", first)
                self.assertEqual(first["next"], 2)
                self.assertTrue(first["more"])
                second = self.run_query(query, relations={"t": rows},
                                        schemas={"t": schema}, visible=view,
                                        cursor=first["next"])
                self.assertEqual(second["rows"], [{"note": "n4"}, {"note": "n3"}])
                self.assertEqual(second["next"], 4)
                self.assertFalse(second["more"])
                notes = [row["note"] for row in first["rows"] + second["rows"]]
                self.assertEqual(notes, ["n1", "n2", "n4", "n3"])
                self.assertEqual(len(set(notes)), 4)
                self.assertTrue(all(set(row) == {"note"}
                                    for row in first["rows"] + second["rows"]))

    def test_wide_keyless_relation_uses_bounded_tie_prefix(self):
        schema = Relation("wide", {f"f{i}": "str" for i in range(10)})
        rows = [{f"f{i}": f"{label}{i}" for i in range(10)} for label in ("a", "b")]

        def visible(name, row):
            return ({field: row[field] for field in ("f0", "f9")}
                    if row["f0"].startswith("a") else {"f9": row["f9"]})

        result = self.run_query({"relation": "wide", "select": ["f9"], "count": True},
                                relations={"wide": rows}, schemas={"wide": schema},
                                visible=visible)
        self.assertEqual(result["rows"], [{"f9": "b9"}, {"f9": "a9"}])
        self.assertEqual(result["count"], 2)
        self.assertFalse(result["more"])

    def test_full_explicit_order_keeps_input_order(self):
        schema = Relation("wide", {f"f{i}": "str" for i in range(10)})
        rows = [{**{f"f{i}": "same" for i in range(10)}, "f9": label}
                for label in ("z", "a")]
        query = {"relation": "wide", "select": ["f9"],
                 "order": [{"field": f"f{i}", "desc": False} for i in range(8)],
                 "count": True}
        result = self.run_query(query, relations={"wide": rows},
                                schemas={"wide": schema})
        self.assertEqual(result["rows"], [{"f9": "z"}, {"f9": "a"}])
        self.assertEqual(result["count"], 2)


if __name__ == "__main__":
    unittest.main()
