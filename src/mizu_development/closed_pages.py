"""Closed work-item page policy: bounded reads over terminal work-history rows."""
from __future__ import annotations

import bisect
import json

from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical

from . import lifecycle, work_bounds, work_rows
from .creation import ITEM_ID


def cursor_key(cursor: str | None):
    if cursor is None:
        return None
    if not isinstance(cursor, str) or len(cursor) > work_bounds.MAX_CURSOR_CHARS:
        raise Denied("Invalid closed work-item cursor")
    parts = cursor.split("|")
    if (len(parts) != 4 or parts[0] != "wc2" or parts[1] not in lifecycle.TERMINALS
            or work_bounds.CURSOR_TIME.fullmatch(parts[2]) is None
            or ITEM_ID.fullmatch(parts[3]) is None):
        raise Denied("Invalid closed work-item cursor")
    return (parts[1], int(parts[2]), parts[3])


def cursor_token(row: dict) -> str:
    updated = work_rows.timestamp_order(row["updated_at"])
    token = f"wc2|{row['status']}|{updated}|{row['id']}"
    if len(token) > work_bounds.MAX_CURSOR_CHARS:
        raise LimitExceeded("Work-item cursor exceeds character bound")
    return token


def page_readonly(store, *, limit=10, include_items=False):
    """Return the newest seeded terminal items without lock or recovery.

    Schema: ``items`` newest ``updated_at`` first with a stable ascending
    ID tie-break, plus ``total`` seeded closed count, ``overflow_count``
    (closed rows beyond this page) and ``truncated`` (exactly
    ``overflow_count > 0``). Limits are 0..100 (exact int); 0 returns no
    rows but still reports the total. Each row carries ``id``, ``title``,
    ``status`` (``done`` or ``dropped``), ``origin``, ``rev``,
    ``updated_at``, ``actor``, a bounded ``reason_preview`` with
    ``reason_truncated`` when a reason is stored, ``snapshot_id``
    and ``delivered_tree`` (null without attached proof), and for ``done``
    the recorded ``completion_policy``. Rows are
    at most 8192 canonical bytes and the complete response at most 1 MiB.
    """
    if type(limit) is not int or not 0 <= limit <= work_bounds.MAX_PAGE_ROWS:
        raise Denied("Closed work-item page limit must be an integer in [0, 100]")
    newest = []
    total = 0
    for item_id, _, updated_key, handle in store.terminal_keys(locked=False):
        total += 1
        if limit == 0:
            continue
        bisect.insort(newest, ((-updated_key, int(item_id[3:], 16)), item_id, handle))
        del newest[limit:]
    records = [json.loads(store.terminal_record(item_id, handle))
               for _, item_id, handle in newest]
    selected = [(work_rows.closed_row(record), record) for record in records]
    rows = [entry[0][1] for entry in selected]
    overflow_count = max(0, total - len(rows))
    result = {"items": rows, "total": total,
              "overflow_count": overflow_count, "truncated": overflow_count > 0}
    if len(canonical(result)) > work_bounds.MAX_PAGE_BYTES:
        raise LimitExceeded("Closed work-item page exceeds byte bound")
    if include_items:
        return result, [entry[1] for entry in selected]
    return result


def page(store, *, cursor=None, limit=25, status=None, origin=None,
         closed_after=None, closed_before=None) -> dict:
    """Return a bounded cursor page of seeded terminal work items.

    Items are ordered by status, then newest ``updated_at`` first, then
    ascending ID. The exclusive ``cursor``
    carries the last row's status, update-order key and ID so callers reach
    the whole set. ``status`` (done or dropped), ``origin`` (exact origin text),
    ``closed_after`` and ``closed_before`` (timezone-aware timestamps)
    narrow matching; they never cap ``total``. Each row is at most
    work_rows.MAX_ROW_BYTES and the page at most work_bounds.MAX_PAGE_BYTES. Reads
    never lock or mutate. Malformed cursors, filters or committed rows fail
    closed.
    """
    if type(limit) is not int or not 1 <= limit <= work_bounds.MAX_PAGE_ROWS:
        raise Denied("Closed work-item page limit must be an integer in [1, 100]")
    key = cursor_key(cursor)
    if status is not None and (not isinstance(status, str) or status not in lifecycle.TERMINALS):
        raise Denied("Closed work-item status filter must be done or dropped")
    if origin is not None and (not isinstance(origin, str) or not origin
                               or len(origin) > work_bounds.MAX_CURSOR_CHARS):
        raise Denied("Invalid closed work-item origin filter")
    after_key = work_rows.timestamp_order(closed_after) if closed_after is not None else None
    before_key = work_rows.timestamp_order(closed_before) if closed_before is not None else None
    if after_key is not None and before_key is not None and after_key > before_key:
        raise Denied("Closed work-item time range is inverted")

    total = eligible = 0
    kept: list = []
    for item_id, item_status, updated_key, handle in store.terminal_keys(locked=False):
        if status is not None and item_status != status:
            continue
        if origin is not None and json.loads(
                store.terminal_record(item_id, handle)).get("origin") != origin:
            continue
        if after_key is not None and updated_key < after_key:
            continue
        if before_key is not None and updated_key > before_key:
            continue
        total += 1
        if key is not None and not (
                item_status > key[0]
                or (item_status == key[0] and (updated_key < key[1]
                    or (updated_key == key[1] and item_id > key[2])))):
            continue
        eligible += 1
        kept.append((item_status, -updated_key, item_id, handle))
        kept.sort()
        del kept[limit:]
    more = eligible > limit
    selected = [work_rows.closed_row(json.loads(store.terminal_record(item_id, handle)))[1]
                for _, _, item_id, handle in kept]
    result = {"items": selected, "total": total, "cursor": cursor,
              "next_cursor": cursor_token(selected[-1]) if more and selected else None,
              "overflow_count": max(0, eligible - len(selected)),
              "truncated": more, "coverage_complete": True}
    if len(canonical(result)) > work_bounds.MAX_PAGE_BYTES:
        raise LimitExceeded("Closed work-item page exceeds byte bound")
    return result
