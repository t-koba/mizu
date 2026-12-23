"""Change-feed page policy: bounded coalesced current records from the work store."""
from __future__ import annotations

from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical, digest
from mizu.work_items import MAX_PROJECTION_BYTES

from . import work_bounds

_PREFIX = "wc2|"


def _line(store) -> str:
    """Stable identity of the work-history line a cursor belongs to.

    The project root, not the rebuildable index: a cursor stays valid across
    an index rebuild and is refused by another project.
    """
    return digest(str(store.root).encode("utf-8"))[:16]


def _position(store, cursor):
    """Decode the exclusive change position, refusing cursors from another line."""
    if cursor is None:
        return None
    line = _line(store)
    prefix = f"{_PREFIX}{line}|"
    if (not isinstance(cursor, str) or not cursor.startswith(prefix)
            or not cursor[len(prefix):].isdigit()):
        raise Denied("Invalid work-item change cursor; full resync required")
    return int(cursor[len(prefix):])


def _token(store, after: int) -> str:
    return f"{_PREFIX}{_line(store)}|{after}"


def page(store, *, cursor=None, limit=25) -> dict:
    """Bounded coalesced current records, not an event history or live waits.

    Each call fixes the fence at the highest change position it can see, so
    an item moved past it is delivered on the next poll, even if it moved
    before being visited. A cursor ahead of the store refuses reads until the
    caller resyncs without one. Retain next_cursor on every response
    (including empty/completed pages) and upsert by ID/rev.
    """
    work_bounds.validate_page_limit(limit)
    after = _position(store, cursor)
    if after is not None and after == store.change_head():
        # Nothing was appended since the cursor: no item can have changed,
        # so an unchanged poll costs one head read, not a history replay.
        return {"items": [], "cursor": cursor, "next_cursor": cursor, "has_more": False}
    positions = store.change_positions()
    fence = max(positions.values(), default=0)
    if after is not None and after > fence:
        raise Denied("Invalid work-item change cursor; full resync required")
    after = after or 0
    changed = sorted((seq, item_id) for item_id, seq in positions.items()
                     if after < seq <= fence)
    selected = []
    size = 1024  # Envelope and two bounded opaque cursors.
    position = after
    for seq, item_id in changed:
        if len(selected) == limit:
            break
        item, doing_since = store.change_row(item_id)
        row = {"item": item, "doing_since": doing_since,
               "blocked_since": item.get("blocked_since")}
        row_bytes = len(canonical(row))
        if row_bytes > MAX_PROJECTION_BYTES:
            raise LimitExceeded("Work-item projection exceeds byte bound")
        if size + row_bytes + 1 > work_bounds.MAX_PAGE_BYTES:
            break
        selected.append(row)
        size += row_bytes + 1
        position = seq
    if changed and not selected:
        raise LimitExceeded("Work-item change row exceeds page byte bound")
    more = bool(changed) and changed[-1][0] > position
    result = {"items": selected, "cursor": cursor,
              "next_cursor": _token(store, position if more else fence), "has_more": more}
    if len(canonical(result)) > work_bounds.MAX_PAGE_BYTES:
        raise LimitExceeded("Work-item page exceeds byte bound")
    return result
