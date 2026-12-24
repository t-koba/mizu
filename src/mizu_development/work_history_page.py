"""One item's bounded history page, shared by every work store.

The page is policy over a store that can replay one item's own chain
(``store.history``): it validates the whole chain even after the page fills,
checks completion proofs always and delivery manifests for the current item
and the selected rows, and bounds both the rows and the response.
"""
from mizu.errors import Denied, LimitExceeded
from mizu.fs import PREVIEW_BYTES, canonical

from . import completion, lifecycle, waits, work_bounds, work_rows
from .creation import ITEM_ID


def explain(store, item_id: str, *, after_rev=0, limit=25) -> dict:
    """Return current status plus a byte-bounded ascending history page.

    ``after_rev`` is an exclusive revision cursor (0..MAX_REVISIONS); the
    immutable seed is revision 1. The full chain is replayed and validated
    even after the page fills or its response byte budget is reached. Completion
    proofs are always checked; delivery manifests are checked for the
    current item and selected history rows.
    """
    # Format ceilings of the work-item record, owned by the kernel module that
    # defines the record; imported here so a store module can import this one.
    from mizu_development.work_history import MAX_PROJECTION_BYTES, MAX_REVISIONS

    if not isinstance(item_id, str) or ITEM_ID.fullmatch(item_id) is None:
        raise Denied("Invalid work-item ID")
    if type(after_rev) is not int or not 0 <= after_rev <= MAX_REVISIONS:
        raise Denied(f"Work-item history cursor must be an integer in [0, {MAX_REVISIONS}]")
    if type(limit) is not int or not 1 <= limit <= work_bounds.MAX_PAGE_ROWS:
        raise Denied("Work-item history limit must be an integer in [1, 100]")

    history = []
    history_bytes = 0
    stopped_for_bytes = False
    # Reserve the maximum independently bounded current projection and
    # ample fixed envelope space before admitting immutable history rows.
    row_budget = work_bounds.MAX_PAGE_BYTES - MAX_PROJECTION_BYTES - PREVIEW_BYTES - 1024
    current = None
    since = None
    retirement = {}
    for record in store.history(item_id, retirement=retirement, verify_snapshots=False):
        current = record
        since = lifecycle.doing_start(since, record)
        revision = record["rev"]
        if revision <= after_rev or len(history) >= limit or stopped_for_bytes:
            continue
        row_size = len(canonical(record))
        added = row_size + (1 if history else 0)
        if history_bytes + added > row_budget:
            # Keep replaying to validate the entire chain and find the
            # live current item; later rows cannot form a contiguous page.
            stopped_for_bytes = True
            continue
        history.append(record)
        history_bytes += added

    if after_rev > current["rev"]:
        raise Denied("Work-item history cursor is ahead of current revision")
    terminal = retirement["record"]
    completion.validate_page(store, current, history)
    current = retirement["head"]
    if terminal:
        since = None
    projection = work_rows.projection(current, since, waits.blocked_since(current),
                                      MAX_PROJECTION_BYTES)
    history_total = current["rev"]
    last_returned = history[-1]["rev"] if history else after_rev
    more = last_returned < history_total
    result = {**projection, "history": history, "history_total": history_total,
              "cursor": after_rev, "next_cursor": last_returned if more else None,
              "truncated": more}
    if terminal:
        result["retirement"] = terminal
    if len(canonical(result)) > work_bounds.MAX_PAGE_BYTES:
        raise LimitExceeded("Work-item history response exceeds byte bound")
    return result
