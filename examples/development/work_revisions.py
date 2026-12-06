"""Plan one exact worker-authored scope revision without queue I/O."""
from __future__ import annotations

from convert_work import (CHAIN_SEAL_REASON, WAIT_RESOLUTION_REASON, ConversionError,
                          ITEM_ID, MAX_REVISIONS, MESSAGE_ID)
from work_transitions import WORKER, transition_body


def plan_scope_revision(thread: object, *, expected_rev: int, event_id: str,
                        scope: str, reason: str, schema: dict) -> dict:
    """Return one append request for a replayed, unheld open item's scope change.

    ``thread`` must be the complete result of ``work_view.project_thread``
    obtained under the caller's per-item serialization. This planner only
    constructs a request; its caller remains responsible for appending it as
    ``role:worker`` and retrying the identical id, body and refs after an
    uncertain write. Protocol-reserved wait-resolution and chain-seal reasons
    are not ordinary scope-revision reasons.
    """
    if not isinstance(thread, dict):
        raise ConversionError("work revision requires a complete projected thread")
    current, events = thread.get("item"), thread.get("events")
    if (not isinstance(current, dict) or not isinstance(events, list) or not events
            or len(events) > 2 * MAX_REVISIONS + 1):
        raise ConversionError("work revision requires a complete projected thread")
    item, revision = current.get("item"), current.get("rev")
    if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
        raise ConversionError("work revision has an invalid item id")
    if current.get("status") != "open" or current.get("holder") is not None:
        raise ConversionError("scope revision requires unheld open work")
    if type(revision) is not int or not 1 <= revision < MAX_REVISIONS:
        raise ConversionError("scope revision has no revision headroom")
    if type(expected_rev) is not int or expected_rev != revision:
        raise ConversionError("work revision is stale; replay the current thread")
    if not isinstance(event_id, str) or not MESSAGE_ID.fullmatch(event_id):
        raise ConversionError("work revision event id must be 32 lowercase hex characters")
    if (not isinstance(scope, str) or not scope.strip()
            or not isinstance(reason, str) or not reason.strip() or len(reason) > 4000):
        raise ConversionError("scope revision requires nonblank scope and reason")
    try:
        scope.encode("utf-8")
        reason.encode("utf-8")
    except UnicodeError:
        raise ConversionError("scope revision text must be UTF-8") from None
    if reason in (WAIT_RESOLUTION_REASON, CHAIN_SEAL_REASON):
        raise ConversionError("scope revision reason is reserved for protocol use")
    if scope == current.get("scope"):
        raise ConversionError("scope revision does not change the accepted value")

    tail = events[-1]
    if (not isinstance(tail, tuple) or len(tail) != 2
            or not isinstance(tail[0], dict) or not isinstance(tail[1], dict)):
        raise ConversionError("work revision has a malformed event tail")
    tail_row, tail_body = tail
    if tail_row.get("author") != WORKER and thread.get("seal_event") is None:
        raise ConversionError("scope revision cannot extend an unsealed archival work view")
    tail_id = tail_row.get("id")
    if (not isinstance(tail_id, str) or not MESSAGE_ID.fullmatch(tail_id)
            or tail_row.get("queue", "work") != "work"
            or type(tail_row.get("seq")) is not int or tail_row["seq"] < 1
            or tail_body.get("kind") not in {"item", "transition"}
            or tail_body.get("item") != item or tail_body.get("rev") != revision
            or tail_body.get("status") != "open"):
        raise ConversionError("work revision tail does not match the projected open state")
    if any(not isinstance(event, tuple) or len(event) != 2
           or not isinstance(event[0], dict) for event in events):
        raise ConversionError("work revision thread contains a malformed event")
    if any(event[0].get("id") == event_id for event in events):
        raise ConversionError("work revision event id already occurs in this thread")
    for key in ("title", "body", "scope"):
        if ((key in current) != (key in tail_body)
                or current.get(key) != tail_body.get(key)):
            raise ConversionError("work revision tail does not match current content")

    body = transition_body(current, status="open", reason=reason, scope=scope)
    row = {"id": event_id, "seq": tail_row["seq"] + 1, "queue": "work",
           "author": WORKER, "refs": [tail_id], "body": body}
    import work_view

    checked = work_view.checked_body(row, schema)
    work_view.check_immutable_fields(current, checked, has_description=True)
    work_view.check_transition_scope(current, checked, WORKER)
    work_view.check_live_transition(current, row, checked)
    return {"id": event_id, "refs": [tail_id], "body": checked}
