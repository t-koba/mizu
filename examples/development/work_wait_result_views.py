"""Read-only diagnosis of current receipt-backed wait results without delivery."""
from __future__ import annotations

from convert_work import ConversionError
import work_view

if __package__:
    from .work_wait_results import query_current_candidates
else:
    from work_wait_results import query_current_candidates

_HOLDER = "role:worker"
_SUPPORTED = frozenset({"ci", "publication_ci", "proposal_merged"})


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
    then collects live candidates through the shared
    ``work_wait_results.query_current_candidates`` helper, which queries only
    ``work_wait_results`` through its exact ``body.wait_event`` index for that
    current wait-event id. The shared helper bounds pages (16 rows, 16 pages),
    requires an exhaustive stable view, performs no deliveries, checks each
    candidate with ``work_wait_results.validate_result`` against the exact
    replayed wait event and holder, and refuses duplicate result kinds. The
    work and result queue observations are not one atomic snapshot; a
    concurrent waiter change can make candidates stale, so rerun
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

    # The shared non-consuming helper performs the bounded, exhaustive,
    # stable-view query, validates every candidate and refuses duplicate kinds.
    # This view never calls ``message_read`` and never writes.
    try:
        pairs = query_current_candidates(queue_query, wait_row, holder=holder)
    except ConversionError:
        raise
    except (ValueError, TypeError, RecursionError) as exc:
        text = str(exc)
        if "wait result query" in text or "duplicate live wait result kind" in text:
            raise ConversionError(text[:300]) from None
        raise ConversionError("invalid wait result candidate: " + text[:300]) from None
    except Exception as exc:
        raise ConversionError("wait result query unavailable: " + str(exc)[:200]) from None

    listed = []
    for candidate, detail in pairs:
        body = candidate["body"]
        listed.append({"id": candidate["id"], "kind": body["kind"],
                       "observed_at": body["observed_at"],
                       "source_digest": body["source_digest"], "detail": detail})
    return {"wait_event": wait_event_id, "wait_kind": wait["kind"], "holder": holder,
            "candidates": listed, "coverage": "exact_current_wait_event_only",
            "source_truth_proved": False, "delivery_proved": False,
            "acknowledgement_proved": False, "resolution_proved": False,
            "historical_coverage_proved": False}
