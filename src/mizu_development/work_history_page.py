"""One item's bounded history page, backed by direct history slots and a current view.

The page validates the current projection from the exact derived view and
replays only the requested history window. Full-chain validation remains an
explicit audit and the authority for rebuilding derived state.
"""
from mizu.errors import Denied, LimitExceeded
from mizu.fs import PREVIEW_BYTES, canonical

from . import completion, creation, lifecycle, work_bounds, work_rows
from .creation import ITEM_ID


def explain(store, item_id: str, *, after_rev=0, limit=25) -> dict:
    """Return current status plus a byte-bounded ascending history page."""
    from mizu_development.work_history import MAX_PROJECTION_BYTES

    if not isinstance(item_id, str) or ITEM_ID.fullmatch(item_id) is None:
        raise Denied("Invalid work-item ID")
    if type(after_rev) is not int or after_rev < 0:
        raise Denied("Work-item history cursor must be a nonnegative integer")
    if type(limit) is not int or not 1 <= limit <= work_bounds.MAX_PAGE_ROWS:
        raise Denied("Work-item history limit must be an integer in [1, 100]")

    current, since, blocked_since = store.current_details(item_id)
    if after_rev > current["rev"]:
        raise Denied("Work-item history cursor is ahead of current revision")

    def history_record(revision, prior=None):
        record = store._history_record(item_id, revision, prior)
        if record is not None and revision == 1:
            return creation.validate_record(item_id, record)["work_item"]
        return record

    history = []
    history_bytes = 0
    row_budget = work_bounds.MAX_PAGE_BYTES - MAX_PROJECTION_BYTES - PREVIEW_BYTES - 1024
    previous = None
    if after_rev == 0 and current["rev"]:
        previous = history_record(1)
        if previous is None:
            raise Denied("Missing work-item history seed")
    elif 0 < after_rev < current["rev"]:
        previous = history_record(after_rev)
        if previous is None or previous.get("rev") != after_rev:
            raise Denied("Gapped work-item history")

    stopped_for_bytes = False
    current_checked = False
    stop = min(current["rev"], after_rev + limit)
    for revision in range(after_rev + 1, stop + 1):
        record = (previous if revision == 1 else
                  store._history_record(item_id, revision, previous))
        if record is None:
            raise Denied("Gapped work-item history")
        if revision == current["rev"]:
            if canonical(record) != canonical(current):
                raise Denied("Current work-item projection does not match history")
            current_checked = True
            if "wait_resolution" in record:
                lifecycle.validate_transition(store, previous, record, verify_snapshots=False,
                                              allow_missing_proof=True)
        elif revision != 1:
            lifecycle.validate_transition(store, previous, record, verify_snapshots=False,
                                          allow_missing_proof=True)
        row_size = len(canonical(record))
        added = row_size + (1 if history else 0)
        if history_bytes + added > row_budget:
            stopped_for_bytes = True
            if not history:
                raise LimitExceeded("Work-item history row exceeds page byte bound")
            break
        history.append(record)
        history_bytes += added
        previous = record

    if not current_checked and "wait_resolution" in current:
        predecessor = history_record(current["rev"] - 1)
        record = store._history_record(item_id, current["rev"], predecessor)
        if (predecessor is None or record is None
                or canonical(record) != canonical(current)):
            raise Denied("Current work-item projection does not match history")
        lifecycle.validate_transition(store, predecessor, record, verify_snapshots=False,
                                      allow_missing_proof=True)

    completion.validate_page(store, current, history)
    projection = work_rows.projection(current, since, blocked_since, MAX_PROJECTION_BYTES)
    history_total = current["rev"]
    last_returned = history[-1]["rev"] if history else after_rev
    more = stopped_for_bytes or last_returned < history_total
    result = {**projection, "history": history, "history_total": history_total,
              "cursor": after_rev, "next_cursor": last_returned if more else None,
              "truncated": more}
    if len(canonical(result)) > work_bounds.MAX_PAGE_BYTES:
        raise LimitExceeded("Work-item history response exceeds byte bound")
    return result
