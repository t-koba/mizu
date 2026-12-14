"""Parity and fail-closed tests for the pre-cutover ready-work projection."""
import hashlib
import sys
from pathlib import Path
from unittest.mock import patch

from mizu_development import open_pages
from support import Fixture
from mizu.errors import Denied
from mizu.fs import canonical
from mizu.kernel import parse_queues
from mizu.kernel.queue_query import query_queue
from mizu.kernel.queues import QueueStore
from mizu_development.creation import MAX_ORIGIN_CHARS, validate_origin as validate_stored_origin
from test_work_view import ITEM_A, QUEUES, SCHEMA, row

ROOT = Path(__file__).resolve().parents[1]
DEV = ROOT / "examples" / "development"
with patch("sys.path", [str(DEV), *sys.path]):
    import work_catalog
    import work_ready


def proposal_merge_evidence(wait, row):
    subject = {"work_item": row["id"], "rev": row["rev"], "holder": row["holder"]}
    envelope = {
        "schema": 1,
        "id": f"proposal-wait:{row['id']}:{row['rev']}",
        "kind": "proposal.wait",
        "created_at": "2025-01-01T00:01:00+00:00",
        "writer": "host.vcs",
        "subject": subject,
        "payload": {**subject, "kind": "proposal_merged", "trust": "external-untrusted",
                    "wait": wait, "state": "merged"},
    }
    return {
        **subject,
        "wait_digest": hashlib.sha256(canonical(wait)).hexdigest(),
        "observation_id": "e" * 32,
        "proposal": {"id": wait["proposal_id"], "state": "merged",
                     "head": dict(wait["head"]), "base": dict(wait["base"])},
        "merge_record": {
            "envelope": envelope,
            "record_digest": hashlib.sha256(canonical(envelope)).hexdigest(),
        },
        "complete": True,
        "truncated": False,
        "scan_stopped": False,
        "cursor": None,
    }


class WorkReadyProjectionTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def test_role_principal_matches_canonical_role_name_bounds(self):
        for role_name in ("a", "worker", "a" + "x" * 62):
            with self.subTest(role_name=role_name):
                work_ready.project_ready(
                    self.catalog(), role="role:" + role_name, capacity_limit=1)

        for role in ("role:", "role:" + "a" * 64, "role:Worker", "role:bad.name",
                     "ROLE:worker", "role:worker\n"):
            with self.subTest(role=role), self.assertRaisesRegex(
                    work_ready.ConversionError, "role principal"):
                work_ready.project_ready(self.catalog(), role=role, capacity_limit=1)

        item = self.item("invalid-holder-role", status="doing")
        catalog = self.catalog(item)
        catalog["active"][0]["view"]["holder"] = "role:" + "a" * 64
        with self.assertRaisesRegex(work_ready.ConversionError, "item view"):
            work_ready.project_ready(catalog, role="role:worker", capacity_limit=1)

    def item(self, key, *, actor="worker", status="open", wait=None):
        created = self.store.create(idempotency_key=key, title=key, actor=actor)["record"]["work_item"]
        if status != "open" or wait is not None:
            self.store.transition(created["id"], expected_rev=1, status=status,
                                  actor=actor, wait=wait)
        return self.store.get(created["id"])

    def entry(self, item, candidate, seed):
        view = {"item": item["id"], "title": item["title"],
                "status": item["status"], "rev": item["rev"],
                "holder": ("role:" + item["holder"] if item.get("holder") is not None else None)}
        if item.get("origin") is not None:
            view["origin"] = item["origin"]
        if item.get("created_at") is not None:
            view["created_at"] = item["created_at"]
        if item.get("wait") is not None:
            view["wait"] = item["wait"]
        return {"id": candidate * 32, "item": item["id"], "seed_event": seed * 32,
                "view": view}

    def catalog(self, *items):
        entries = [self.entry(item, "abcd"[index], "ef01"[index])
                   for index, item in enumerate(items)]
        return {"active": entries, "stale": [], "incomplete": [],
                "coverage_incomplete": False, "item_filter": None}

    def test_no_wait_candidates_match_store_membership_without_slot_gate(self):
        items = [
            self.item("open-one"),
            self.item("doing-worker", status="doing"),
            self.item("doing-searcher", actor="searcher", status="doing"),
            self.item("open-two"),
        ]
        catalog = self.catalog(*items)
        store_page = open_pages.page_ready(self.store, limit=100, role_name="worker")
        queue_all = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=10, limit=100)
        self.assertEqual({row["id"] for row in queue_all["items"]},
                         {row["id"] for row in store_page["items"]})
        self.assertEqual(queue_all["total"], store_page["total"])
        self.assertEqual(queue_all["capacity_in_use"], 1)
        self.assertEqual(
            queue_all["capacity_scope"],
            "role_held_doing_items_in_supplied_active_catalog")
        self.assertFalse(queue_all["source_coverage_proved"])
        self.assertTrue(queue_all["coverage_complete"])
        self.assertEqual(queue_all["unsupported_count"], 0)
        self.assertEqual([row["id"] for row in queue_all["items"]],
                         [row["id"] for row in store_page["items"]])
        self.assertEqual(queue_all["ordering_basis"], "status_created_at_item_id_v1")
        self.assertEqual(queue_all["ordering_fallback_count"], 0)
        self.assertTrue(queue_all["ordering_complete"])
        self.assertFalse(queue_all["runtime_parity"])

        first = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=10, limit=1)
        second = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=10, limit=1,
            cursor=first["next_cursor"])
        self.assertEqual([row["id"] for row in (first["items"] + second["items"])],
                         [row["id"] for row in queue_all["items"][:2]])
        self.assertEqual(first["overflow_count"], queue_all["total"] - 1)
        self.assertTrue(first["truncated"])
        self.assertEqual(first["next_cursor"],
                         work_ready._cursor_token(first["items"][0], "role:worker"))
        reversed_catalog = {**catalog, "active": list(reversed(catalog["active"]))}
        reversed_page = work_ready.project_ready(
            reversed_catalog, role="role:worker", capacity_limit=10, limit=100)
        self.assertEqual([row["id"] for row in queue_all["items"]],
                         [row["id"] for row in reversed_page["items"]])
        gated = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=1, limit=100)
        self.assertEqual(gated["capacity_in_use"], 1)
        self.assertEqual(gated["total"], 1)

    def test_timestamp_order_normalizes_offsets_and_legacy_rows_remain_paginated(self):
        items = [self.item(f"timestamp-{index}") for index in range(4)]
        catalog = self.catalog(*items)
        entries = {entry["item"]: entry for entry in catalog["active"]}
        entries[items[0]["id"]]["view"]["created_at"] = "2026-02-03T01:04:05+01:00"
        entries[items[1]["id"]]["view"]["created_at"] = "2026-02-03T00:04:05Z"
        for item in items[2:]:
            entries[item["id"]]["view"].pop("created_at")
        catalog["active"].reverse()

        known = sorted(items[:2], key=lambda item: int(item["id"][3:], 16))
        legacy = sorted(items[2:], key=lambda item: int(item["id"][3:], 16))
        first = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=4, limit=2)
        second = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=4, limit=1,
            cursor=first["next_cursor"])
        third = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=4, limit=1,
            cursor=second["next_cursor"])

        self.assertEqual((first["overflow_count"], first["truncated"]), (2, True))
        self.assertEqual((second["overflow_count"], second["truncated"]), (1, True))
        self.assertEqual((third["overflow_count"], third["truncated"]), (0, False))
        self.assertIsNone(third["next_cursor"])
        self.assertEqual([row["id"] for row in first["items"]],
                         [item["id"] for item in known])
        self.assertEqual([row["id"] for row in second["items"]], [legacy[0]["id"]])
        self.assertEqual([row["id"] for row in third["items"]], [legacy[1]["id"]])
        self.assertEqual(second["next_cursor"], work_ready._cursor_token(second["items"][0], "role:worker"))
        self.assertFalse(first["items"][0]["ordering_fallback"])
        self.assertTrue(second["items"][0]["ordering_fallback"])
        self.assertNotIn("created_at", second["items"][0])
        for page in (first, second, third):
            self.assertEqual(page["total"], 4)
            self.assertTrue(page["coverage_complete"])
            self.assertEqual(page["ordering_basis"],
                             "status_created_at_item_id_legacy_id_fallback_v1")
            self.assertEqual(page["ordering_fallback_count"], 2)
            self.assertFalse(page["ordering_complete"])
            self.assertFalse(page["runtime_parity"])

    def test_signed_utc_cursor_round_trips_and_paginates(self):
        items = [self.item("negative-instant"), self.item("nonnegative-instant")]
        catalog = self.catalog(*items)
        entries = {entry["item"]: entry for entry in catalog["active"]}
        entries[items[0]["id"]]["view"]["created_at"] = "0001-01-01T00:00:00+01:00"
        entries[items[1]["id"]]["view"]["created_at"] = "0001-01-01T00:00:00Z"

        first = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=10, limit=1)
        second = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=10, limit=1,
            cursor=first["next_cursor"])

        self.assertEqual(
            work_ready._timestamp_order(
                entries[items[0]["id"]]["view"]["created_at"]),
            -3_600_000_000)
        self.assertEqual(first["items"][0]["id"], items[0]["id"])
        self.assertEqual(first["next_cursor"],
                         work_ready._cursor_token(first["items"][0], "role:worker"))
        self.assertEqual([row["id"] for row in second["items"]], [items[1]["id"]])
        self.assertIsNone(second["next_cursor"])

        role_digest = hashlib.sha256(b"role:worker").hexdigest()
        longest = f"wr3|{role_digest}|blocked|-999999999999999999|{items[0]['id']}"
        self.assertEqual(len(longest), work_ready.MAX_CURSOR_CHARS)
        self.assertIsNotNone(work_ready._cursor_key(longest, "role:worker"))

    def test_malformed_source_timestamp_fails_closed(self):
        item = self.item("bad-created-at")
        for value in (None, 42, "2026-02-03T00:04:05", "not-a-timestamp"):
            catalog = self.catalog(item)
            catalog["active"][0]["view"]["created_at"] = value
            with self.subTest(value=value), self.assertRaises(work_ready.ConversionError):
                work_ready.project_ready(catalog, role="role:worker", capacity_limit=1)

    def test_origin_bounds_match_store_string_and_legacy_dict_rules(self):
        item = self.item("origin-contract-boundaries")

        def store_accepts(value):
            try:
                validate_stored_origin(value, stored=True)
            except Denied:
                return False
            return True

        self.assertTrue(work_ready._origin(None))
        self.assertTrue(store_accepts(None))
        for value in ("x" * MAX_ORIGIN_CHARS, "é" * 257, "é" * MAX_ORIGIN_CHARS):
            with self.subTest(characters=len(value), bytes=len(value.encode("utf-8"))):
                self.assertTrue(store_accepts(value))
                self.assertEqual(work_ready._origin(value), store_accepts(value))
                catalog = self.catalog(item)
                catalog["active"][0]["view"]["origin"] = value
                page = work_ready.project_ready(
                    catalog, role="role:worker", capacity_limit=1)
                self.assertEqual(page["items"][0]["origin"], value)

        for value in ("x" * (MAX_ORIGIN_CHARS + 1), "", "   ", "bad\x00origin"):
            with self.subTest(value=value[:16]):
                self.assertFalse(store_accepts(value))
                self.assertEqual(work_ready._origin(value), store_accepts(value))
                catalog = self.catalog(item)
                catalog["active"][0]["view"]["origin"] = value
                with self.assertRaisesRegex(
                        work_ready.ConversionError, "invalid ready-work item view"):
                    work_ready.project_ready(
                        catalog, role="role:worker", capacity_limit=1)

        exact = {"x": "y" * (MAX_ORIGIN_CHARS - 9)}
        over = {"x": "y" * (MAX_ORIGIN_CHARS - 8)}
        self.assertEqual(len(canonical(exact)), MAX_ORIGIN_CHARS)
        self.assertEqual(len(canonical(over)), MAX_ORIGIN_CHARS + 1)
        for value, expected in ((exact, True), (over, False)):
            with self.subTest(structured_bytes=len(canonical(value))):
                self.assertEqual(store_accepts(value), expected)
                self.assertEqual(work_ready._origin(value), store_accepts(value))
                catalog = self.catalog(item)
                catalog["active"][0]["view"]["origin"] = value
                if expected:
                    page = work_ready.project_ready(
                        catalog, role="role:worker", capacity_limit=1)
                    self.assertEqual(page["items"][0]["origin"], value)
                else:
                    with self.assertRaisesRegex(
                            work_ready.ConversionError, "invalid ready-work item view"):
                        work_ready.project_ready(
                            catalog, role="role:worker", capacity_limit=1)

    def test_capacity_and_other_role_ownership_are_applied_before_selection(self):
        items = [self.item("open"), self.item("doing", status="doing"),
                 self.item("other-role", actor="searcher", status="doing")]
        catalog = self.catalog(*items)
        page = work_ready.project_ready(catalog, role="role:worker", capacity_limit=1)
        self.assertEqual([row["id"] for row in page["items"]], [items[1]["id"]])
        self.assertEqual(page["capacity_in_use"], 1)
        self.assertEqual(page["total"], 1)

    def test_exhausted_real_catalog_projects_ready_candidates(self):
        queue_root = self.root / "queues"
        queue_root.mkdir()
        queues = QueueStore(queue_root, parse_queues(QUEUES))

        def query(args):
            return query_queue(queues, args["queue"], "role:worker",
                               query=args["query"], cursor=args.get("cursor"))

        def message(identifier):
            try:
                return queues.message(identifier, "role:worker")
            except Denied as exc:
                if exc.args == (f"No message {identifier}",):
                    return None
                raise

        raw = row("item", ITEM_A, 1, 1)
        source = {key: raw[key] for key in ("queue", "id", "refs", "body")}
        chunks, candidate, seed = work_catalog.activation_writes(
            query, source, SCHEMA, message_lookup=message)
        for request in (*chunks, candidate, seed):
            queues.append(request["queue"], request["body"], "role:worker",
                          id=request["id"], refs=request["refs"])
        transition = row("transition", ITEM_A, 2, 2, refs=[source["id"]],
                         status="doing", holder="role:worker")
        queues.append("work", transition["body"], "role:worker",
                      id=transition["id"], refs=transition["refs"])
        catalog = work_catalog.project_catalog(
            query, SCHEMA, message_lookup=message)
        self.assertIsNone(catalog["item_filter"])
        page = work_ready.project_ready(catalog, role="role:worker", capacity_limit=1)
        self.assertEqual([entry["id"] for entry in page["items"]], [ITEM_A])
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["ordering_fallback_count"], 0)
        self.assertTrue(page["ordering_complete"])
        self.assertEqual(page["ordering_basis"], "status_created_at_item_id_v1")

    def test_waiting_and_blocked_work_are_never_promoted(self):
        items = [
            self.item("open"),
            self.item("doing-wait", status="doing",
                      wait={"kind": "code_change"}),
            self.item("blocked", status="blocked", wait={
                "kind": "code_change"}),
            self.item("doing-unknown", status="doing"),
        ]
        catalog = self.catalog(*items)
        catalog["active"][3]["view"]["wait"] = {"kind": "unknown-extension"}
        page = work_ready.project_ready(catalog, role="role:worker", capacity_limit=3)
        self.assertEqual([row["id"] for row in page["items"]], [items[0]["id"]])
        self.assertEqual(page["capacity_in_use"], 2)
        self.assertEqual(page["unsupported_count"], 3)
        self.assertFalse(page["coverage_complete"])

    def test_code_change_is_due_when_digest_differs(self):
        wait = {"kind": "code_change", "digest": "b" * 64}
        item = self.item("code-change-due")
        catalog = self.catalog(item)
        view = dict(catalog["active"][0]["view"])
        view.update({"status": "blocked", "rev": 2, "holder": "role:worker",
                     "wait": wait})
        catalog["active"][0]["view"] = view

        def lookup(snapshot_id):
            self.assertEqual(snapshot_id, "c" * 64)
            return {"id": snapshot_id, "code_digest": "f" * 64}

        page = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=1,
            current_snapshot_id="c" * 64, snapshot_lookup=lookup)

        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["items"][0]["status"], "blocked")
        self.assertEqual(page["items"][0]["wait"], wait)

    def test_wait_outcomes_count_due_pending_and_unsupported_catalog_waiters(self):
        open_item = self.item("wait-outcome-open")
        pending = self.item(
            "wait-outcome-pending", status="blocked",
            wait={"kind": "code_change"})
        doing_pending = self.item(
            "wait-outcome-doing-pending", status="doing",
            wait={"kind": "code_change"})
        due = self.item(
            "wait-outcome-due", status="doing",
            wait={"kind": "code_change"})
        unknown = self.item("wait-outcome-unknown", status="doing")
        invisible = self.item(
            "wait-outcome-invisible", actor="searcher", status="doing",
            wait={"kind": "code_change"})
        items = (open_item, pending, doing_pending, due, unknown, invisible)
        catalog = {"active": [self.entry(item, candidate, seed)
                               for item, candidate, seed in zip(
                                   items, "abcdef", "012345")],
                   "stale": [], "incomplete": [],
                   "coverage_incomplete": False, "item_filter": None}
        for entry, digest in (
                (next(entry for entry in catalog["active"]
                      if entry["item"] == pending["id"]), "f" * 64),
                (next(entry for entry in catalog["active"]
                      if entry["item"] == doing_pending["id"]), "f" * 64),
                (next(entry for entry in catalog["active"]
                      if entry["item"] == due["id"]), "b" * 64),
                (next(entry for entry in catalog["active"]
                      if entry["item"] == invisible["id"]), "b" * 64)):
            entry["view"]["wait"] = {"kind": "code_change", "digest": digest}
        unknown_entry = next(entry for entry in catalog["active"]
                             if entry["item"] == unknown["id"])
        unknown_entry["view"]["wait"] = {"kind": "unknown-extension"}

        def lookup(snapshot_id):
            self.assertEqual(snapshot_id, "c" * 64)
            return {"id": snapshot_id, "code_digest": "f" * 64}

        page = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=4,
            current_snapshot_id="c" * 64, snapshot_lookup=lookup)

        self.assertEqual(page["wait_outcomes"], {
            "scope": "role_visible_supplied_catalog_waiters",
            "due": 1, "pending": 2, "unsupported": 1,
        })
        self.assertEqual(page["capacity_wait_outcomes"], {
            "scope": "role_held_doing_waiters_in_supplied_active_catalog",
            "pending": 1, "unsupported": 1,
        })
        self.assertEqual(page["capacity_in_use"], 3)
        self.assertEqual(page["unsupported_count"], page["wait_outcomes"]["unsupported"])
        self.assertFalse(page["coverage_complete"])
        self.assertFalse(page["source_coverage_proved"])
        self.assertFalse(page["runtime_parity"])
        self.assertEqual({row["id"] for row in page["items"]},
                         {open_item["id"], due["id"]})

    def test_exact_proposal_merge_record_makes_wait_due(self):
        head = {"repo": "acme/widget", "ref": "main", "sha": "a" * 40}
        base = {"repo": "acme/widget", "ref": "main", "sha": "b" * 40}
        wait = {"kind": "proposal_merged", "publication_id": "c" * 64,
                "proposal_id": "pr-17", "head": head, "base": base,
                "smoke_refs": ["d" * 32]}
        item = self.item("proposal-merge-ready")
        catalog = self.catalog(item)
        view = dict(catalog["active"][0]["view"])
        view.update({"status": "blocked", "rev": 2, "holder": "role:worker",
                     "wait": wait})
        catalog["active"][0]["view"] = view
        row = {"id": item["id"], "rev": view["rev"], "holder": view["holder"]}
        expected = {
            "work_item": row["id"], "rev": row["rev"], "holder": row["holder"],
            "wait_digest": hashlib.sha256(canonical(wait)).hexdigest(),
            "publication_id": wait["publication_id"], "proposal_id": wait["proposal_id"],
            "head": head, "base": base,
        }
        calls = []

        def lookup(request):
            calls.append(request)
            self.assertEqual(request, expected)
            return proposal_merge_evidence(wait, row)

        page = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=1,
            proposal_merged_status_lookup=lookup, proposal_merged_budget=1)

        self.assertEqual(calls, [expected])
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["items"][0]["id"], item["id"])
        self.assertEqual(page["items"][0]["status"], "blocked")
        self.assertEqual(page["items"][0]["wait"], wait)

    def test_mismatched_proposal_merge_record_digest_is_not_due(self):
        head = {"repo": "acme/widget", "ref": "main", "sha": "a" * 40}
        base = {"repo": "acme/widget", "ref": "main", "sha": "b" * 40}
        wait = {"kind": "proposal_merged", "publication_id": "c" * 64,
                "proposal_id": "pr-17", "head": head, "base": base,
                "smoke_refs": ["d" * 32]}
        item = self.item("proposal-merge-bad-record-digest")
        catalog = self.catalog(item)
        view = dict(catalog["active"][0]["view"])
        view.update({"status": "blocked", "rev": 2, "holder": "role:worker",
                     "wait": wait})
        catalog["active"][0]["view"] = view
        row = {"id": item["id"], "rev": view["rev"], "holder": view["holder"]}
        evidence = proposal_merge_evidence(wait, row)
        valid_digest = evidence["merge_record"]["record_digest"]
        evidence["merge_record"]["record_digest"] = (
            ("0" if valid_digest[0] != "0" else "1") + valid_digest[1:])
        self.assertNotEqual(evidence["merge_record"]["record_digest"], valid_digest)
        calls = []

        def lookup(request):
            calls.append(request)
            return evidence

        page = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=1,
            proposal_merged_status_lookup=lookup, proposal_merged_budget=1)

        self.assertEqual(len(calls), 1)
        self.assertEqual(page["items"], [])
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)

    def test_active_catalog_size_ceiling_matches_query_bound(self):
        active_limit = 2 * work_catalog.MAX_PAGES * work_catalog.MAX_ROWS
        self.assertEqual(work_ready.MAX_ACTIVE, active_limit)

        for count, error in ((active_limit, "malformed ready-work catalog candidate"),
                             (active_limit + 1, "complete catalog")):
            catalog = self.catalog()
            catalog["active"] = [None] * count
            with self.subTest(count=count), self.assertRaisesRegex(
                    work_ready.ConversionError, error):
                work_ready.project_ready(catalog, role="role:worker", capacity_limit=1)

    def test_incomplete_filtered_duplicate_and_malformed_catalogs_fail_closed(self):
        item = self.item("open")
        catalog = self.catalog(item)
        with self.assertRaisesRegex(work_ready.ConversionError, "global unfiltered"):
            work_ready.project_ready({**catalog, "item_filter": item["id"]},
                                     role="role:worker", capacity_limit=1)
        with self.assertRaisesRegex(work_ready.ConversionError, "complete catalog"):
            work_ready.project_ready({**catalog, "coverage_incomplete": True},
                                     role="role:worker", capacity_limit=1)
        duplicate = dict(catalog["active"][0])
        duplicate["id"] = "b" * 32
        duplicate["seed_event"] = "f" * 32
        duplicate["view"] = dict(duplicate["view"])
        with self.assertRaisesRegex(work_ready.ConversionError,
                                    "duplicate ready-work item"):
            work_ready.project_ready({**catalog, "active": [catalog["active"][0], duplicate]},
                                     role="role:worker", capacity_limit=1)
        malformed = {**catalog, "active": [dict(catalog["active"][0], view={
            **catalog["active"][0]["view"], "status": []})]}
        with self.assertRaisesRegex(work_ready.ConversionError, "invalid ready-work item view"):
            work_ready.project_ready(malformed, role="role:worker", capacity_limit=1)
        role_digest = hashlib.sha256(b"role:worker").hexdigest()
        for cursor in ("not-a-cursor", "wr2|open|-|" + item["id"],
                       f"wr3|{role_digest}|open|x|{item['id']}",
                       f"wr3|{'0' * 64}|open|-|{item['id']}"):
            with self.subTest(cursor=cursor), self.assertRaisesRegex(
                    work_ready.ConversionError, "cursor"):
                work_ready.project_ready(catalog, role="role:worker", capacity_limit=1,
                                         cursor=cursor)

    def test_incomplete_catalog_list_fails_before_snapshot_lookup(self):
        item = self.item("incomplete-list-before-lookup")
        source = self.catalog(item)
        view = dict(source["active"][0]["view"])
        view.update({"status": "blocked", "rev": 2, "holder": "role:worker",
                     "wait": {"kind": "code_change", "digest": "b" * 64}})
        source["active"][0]["view"] = view
        current = "c" * 64
        calls = []

        def lookup(snapshot_id):
            calls.append(snapshot_id)
            return {"id": snapshot_id, "code_digest": "f" * 64}

        missing = {key: value for key, value in source.items() if key != "incomplete"}
        invalid_catalogs = (
            ("nonempty", {**source, "incomplete": [{"item": item["id"]}]}),
            ("missing", missing),
            ("malformed", {**source, "incomplete": None}),
        )
        for label, catalog in invalid_catalogs:
            with self.subTest(label=label):
                calls.clear()
                with self.assertRaises(work_ready.ConversionError):
                    work_ready.project_ready(
                        catalog, role="role:worker", capacity_limit=1,
                        current_snapshot_id=current, snapshot_lookup=lookup)
                self.assertEqual(calls, [])

    def test_malformed_candidate_and_view_fields_fail_closed(self):
        item = self.item("malformed-ready-row")
        source = self.catalog(item)
        original = source["active"][0]

        def rejects(label, *, entry_changes=None, view_changes=None,
                    remove_wait=False):
            entry = dict(original)
            view = dict(original["view"])
            entry["view"] = view
            if entry_changes:
                entry.update(entry_changes)
            if view_changes:
                view.update(view_changes)
            if remove_wait:
                view.pop("wait", None)
            catalog = {**source, "active": [entry]}
            with self.subTest(label=label), self.assertRaises(work_ready.ConversionError):
                work_ready.project_ready(catalog, role="role:worker", capacity_limit=1)

        for field in ("item", "seed_event", "id"):
            rejects("malformed_" + field, entry_changes={field: "bad-id"})

        for label, changes in (
                ("item_mismatch", {"item": "wi_" + "e" * 32}),
                ("terminal_done", {"status": "done"}),
                ("terminal_dropped", {"status": "dropped"}),
                ("boolean_revision", {"rev": True}),
                ("revision_too_low", {"rev": 0}),
                ("revision_too_high", {"rev": 257}),
                ("blank_title", {"title": "  "}),
                ("non_string_title", {"title": None}),
                ("long_title", {"title": "x" * 201}),
                ("nul_title", {"title": "bad\x00title"}),
                ("invalid_holder", {"holder": "worker"})):
            rejects(label, view_changes=changes)

        rejects("blocked_without_wait", view_changes={"status": "blocked"},
                remove_wait=True)
        rejects("open_with_wait", view_changes={"wait": {"kind": "code_change",
                                                           "digest": "b" * 64}})
        rejects("doing_without_holder", view_changes={"status": "doing", "holder": None})

    def test_duplicate_candidate_ids_fail_before_wait_observers(self):
        wait = {"kind": "code_change"}
        items = [self.item("duplicate-candidate-one", status="blocked", wait=wait),
                 self.item("duplicate-candidate-two", status="blocked", wait=wait)]
        catalog = self.catalog(*items)
        current = "c" * 64
        calls = []

        def lookup(snapshot_id):
            calls.append(snapshot_id)
            return {"id": snapshot_id, "code_digest": "f" * 64}

        params = {"role": "role:worker", "capacity_limit": 10,
                  "current_snapshot_id": current, "snapshot_lookup": lookup}
        self.assertEqual(work_ready.project_ready(catalog, **params)["total"], 2)
        self.assertEqual(calls, [current])

        duplicate = {**catalog, "active": [dict(entry) for entry in catalog["active"]]}
        duplicate["active"][1]["id"] = duplicate["active"][0]["id"]
        calls.clear()
        with self.assertRaisesRegex(work_ready.ConversionError, "duplicate.*candidate"):
            work_ready.project_ready(duplicate, **params)
        self.assertEqual(calls, [])


if __name__ == "__main__":
    import unittest
    unittest.main()
