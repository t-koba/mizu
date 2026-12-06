"""Read-only diagnosis of current receipt-backed wait results without delivery."""
from __future__ import annotations

from convert_work import ConversionError
import work_view

if __package__:
    from .work_wait_results import QUEUE, validate_result
else:
    from work_wait_results import QUEUE, validate_result

PAGE_SIZE = 16
MAX_PAGES = 16
_HOLDER = "role:worker"
_SUPPORTED = frozenset({"ci", "publication_ci", "proposal_merged"})
_SELECT = sorted(["seq", "queue", "id", "author", "removed", "message"])
_SELECT_SET = frozenset(_SELECT)


def _wait_event_row(thread: dict, waiter_id: str, item: dict) -> dict:
    events = thread.get("events")
    if not isinstance(events, list) or not events:
        raise ConversionError("wait-results waiter has no current wait event")
    entry = events[-1]
    if (not isinstance(entry, (list, tuple)) or len(entry) != 2
            or not isinstance(entry[0], dict) or not isinstance(entry[1], dict)):
        raise ConversionError("wait-results waiter has a malformed event tail")
    row, body = entry
    if (row.get("queue", "work") != "work" or body.get("kind") != "wait"
            or body.get("item") != waiter_id or body.get("rev") != item.get("rev")
            or body.get("status") != item.get("status")
            or not isinstance(row.get("id"), str)
            or work_view.MESSAGE_ID.fullmatch(row["id"]) is None
            or type(row.get("seq")) is not int or row["seq"] < 1
            or row.get("removed", False) is not False):
        raise ConversionError("wait-results waiter has no current wait event")
    return row


def observe_wait_results(queue_query: work_view.QueueQuery, waiter_id: str, schema: dict, *,
                         snapshot_lookup: work_view.FactLookup | None = None,
                         message_lookup: work_view.FactLookup | None = None) -> dict:
    """Report only current live result candidates for one held receipt wait.

    Replays the waiter through the exact ``work`` item index, requires a
    current held ``blocked``/``doing`` wait whose parsed kind is ``ci``,
    ``publication_ci`` or ``proposal_merged`` with holder ``role:worker``,
    then queries only ``work_wait_results`` through its exact
    ``body.wait_event`` index for that current wait-event id. Pages are
    bounded (16 rows, 16 pages), exhaustive, stable-view and non-consuming.
    Each candidate is checked with ``work_wait_results.validate_result``
    against the exact replayed wait event and holder; duplicate result kinds
    are refused. The work and result queue observations are not one atomic
    snapshot; a concurrent waiter change can make candidates stale, so rerun
    before a separate action. This never calls ``message_read`` (which would
    record a delivery) and never writes, removes, acknowledges, wakes, or
    changes work status, readiness, runtime or authority. The returned
    candidates are diagnostic only: not source truth, delivery,
    acknowledgement, resolution, or historical/source coverage.
    """
    if not isinstance(waiter_id, str) or work_view.ITEM_ID.fullmatch(waiter_id) is None:
        raise ConversionError("malformed work item id")
    try:
        thread = work_view.project_thread(
            queue_query, waiter_id, schema,
            snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
    except ConversionError:
        raise
    except Exception as exc:
        raise ConversionError("wait-results waiter query unavailable: " + str(exc)[:200]) from None
    if thread is None:
        raise ConversionError("wait-results waiter thread absent")
    item = thread.get("item")
    if not isinstance(item, dict):
        raise ConversionError("wait-results waiter has no current view")
    if item.get("status") not in ("blocked", "doing"):
        raise ConversionError("wait-results waiter is not a held blocked/doing wait")
    holder = item.get("holder")
    if holder != _HOLDER:
        raise ConversionError("wait-results waiter has no held worker holder")
    wait = item.get("wait")
    if not isinstance(wait, dict) or wait.get("kind") not in _SUPPORTED:
        raise ConversionError("wait-results waiter requires an exact ci/publication_ci/proposal_merged wait")
    wait_row = _wait_event_row(thread, waiter_id, item)
    wait_event_id = wait_row["id"]

    args = {"queue": QUEUE, "query": {
        "scope": {"field": "body.wait_event", "value": wait_event_id},
        "where": {"op": "eq", "field": "removed", "value": False},
        "select": list(_SELECT),
        "limit": PAGE_SIZE,
        "count": True,
    }}
    cursor = None
    view_at = None
    cursors: set[str] = set()
    seen: set[str] = set()
    previous_seq: int | None = None
    candidates: list[dict] = []
    details: list[dict] = []
    try:
        for _ in range(MAX_PAGES):
            page = queue_query(args if cursor is None else {**args, "cursor": cursor})
            if (not isinstance(page, dict) or not isinstance(page.get("rows"), list)
                    or len(page["rows"]) > PAGE_SIZE
                    or not {"view_at", "next", "pending", "more", "count"} <= page.keys()):
                raise ConversionError("malformed wait result query page")
            try:
                work_view.timestamp(page["view_at"], "wait result query view")
            except ConversionError as exc:
                raise ConversionError("malformed wait result query view: " + str(exc)) from None
            if view_at is not None and page["view_at"] != view_at:
                raise ConversionError("inconsistent wait result query view_at")
            view_at = page["view_at"]
            following = page["next"]
            if following is None:
                if page.get("pending") is not False or page.get("more") is not False:
                    raise ConversionError("wait result query history is incomplete")
            elif (not isinstance(following, str) or not following.strip()
                    or len(following) > work_view.MAX_CURSOR_CHARS
                    or following in cursors
                    or page.get("pending") is not True or page.get("more") is not None
                    or page.get("count") is not None):
                raise ConversionError("invalid wait result query continuation")
            if following is not None:
                cursors.add(following)
            for raw in page["rows"]:
                if (not isinstance(raw, dict) or set(raw) != _SELECT_SET
                        or raw.get("queue") != QUEUE):
                    raise ConversionError("malformed wait result query row")
                seq, identifier = raw.get("seq"), raw.get("id")
                if (type(seq) is not int or seq < 1
                        or (previous_seq is not None and seq >= previous_seq)
                        or not isinstance(identifier, str)
                        or work_view.MESSAGE_ID.fullmatch(identifier) is None
                        or identifier in seen):
                    raise ConversionError("invalid wait result query order or identity")
                previous_seq = seq
                seen.add(identifier)
                if (raw.get("removed") is not False or raw.get("author") != "host"
                        or not isinstance(raw.get("message"), dict)
                        or set(raw["message"]) != {"body", "refs"}
                        or not isinstance(raw["message"].get("body"), dict)
                        or not isinstance(raw["message"].get("refs"), list)):
                    raise ConversionError("malformed or unavailable live wait result query row")
                message = raw["message"]
                if message["body"].get("wait_event") != wait_event_id:
                    raise ConversionError("wait result query row is outside the exact wait event scope")
                candidate = {"queue": QUEUE, "seq": seq, "id": identifier,
                             "author": raw["author"], **message}
                try:
                    detail = validate_result(candidate, wait_row, holder=holder)
                except (ValueError, TypeError, RecursionError) as exc:
                    raise ConversionError("invalid wait result candidate: " + str(exc)[:300]) from None
                candidates.append(candidate)
                details.append(detail)
            cursor = following
            if cursor is None:
                if type(page.get("count")) is not int or page["count"] != len(seen):
                    raise ConversionError("wait result query count does not match its history")
                break
        else:
            raise ConversionError(f"wait result query exceeds {MAX_PAGES} pages")
    except ConversionError:
        raise
    except Exception as exc:
        raise ConversionError("wait result query unavailable: " + str(exc)[:200]) from None

    kinds: set[str] = set()
    for candidate in candidates:
        kind = candidate["body"]["kind"]
        if kind in kinds:
            raise ConversionError(f"duplicate live wait result kind: {kind}")
        kinds.add(kind)

    listed = []
    for candidate, detail in zip(candidates, details, strict=True):
        body = candidate["body"]
        listed.append({"id": candidate["id"], "kind": body["kind"],
                       "observed_at": body["observed_at"],
                       "source_digest": body["source_digest"], "detail": detail})
    return {"wait_event": wait_event_id, "wait_kind": wait["kind"], "holder": holder,
            "candidates": listed, "coverage": "exact_current_wait_event_only",
            "source_truth_proved": False, "delivery_proved": False,
            "acknowledgement_proved": False, "resolution_proved": False,
            "historical_coverage_proved": False}
