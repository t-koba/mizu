"""Change-feed page policy: bounded coalesced current records from the work store."""
from __future__ import annotations

from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical
from mizu.work_items import MAX_PROJECTION_BYTES

from . import work_bounds

_PREFIX = "wc2|"


def _position(cursor, fence: int) -> int:
    """Decode the exclusive change position, refusing cursors from another line."""
    if cursor is None:
        return 0
    if (not isinstance(cursor, str) or not cursor.startswith(_PREFIX)
            or not cursor[len(_PREFIX):].isdigit()):
        raise Denied("Invalid work-item change cursor; full resync required")
    after = int(cursor[len(_PREFIX):])
    if after > fence:
        raise Denied("Invalid work-item change cursor; full resync required")
    return after


def _token(after: int) -> str:
    return f"{_PREFIX}{after}"


def page(store, *, cursor=None, limit=25) -> dict:
    """Bounded coalesced current records, not an event history or live waits.

    Each call fixes the fence at the highest change position it can see, so
    an item moved past it is delivered on the next poll, even if it moved
    before being visited. A cursor ahead of the store refuses reads until the
    caller resyncs without one. Retain next_cursor on every response
    (including empty/completed pages) and upsert by ID/rev.
    """
    work_bounds.validate_page_limit(limit)
    positions = store.change_positions()
    fence = max(positions.values(), default=0)
    after = _position(cursor, fence)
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
              "next_cursor": _token(position if more else fence), "has_more": more}
    if len(canonical(result)) > work_bounds.MAX_PAGE_BYTES:
        raise LimitExceeded("Work-item page exceeds byte bound")
    return result
