"""Read-only diagnosis of current receipt-backed wait results without delivery."""
from __future__ import annotations

from mizu_development.work_records import ConversionError
import work_view

if __package__:
    from mizu_development.work_wait_results import query_ack_receipt, query_current_candidates
else:
    from mizu_development.work_wait_results import query_ack_receipt, query_current_candidates

_HOLDER = "role:worker"
_SUPPORTED = frozenset({"ci", "publication_ci", "proposal_merged"})


class _QueueQueryFailure(Exception):
    """Mark a failure at the untrusted queue-query boundary without its detail."""


def _safe_queue_query(queue_query: work_view.QueueQuery) -> work_view.QueueQuery:
    def query(request: dict) -> dict:
        try:
            return queue_query(request)
        except Exception:
            raise _QueueQueryFailure from None

    return query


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
    """Report current live result candidates and any exact live ack receipts.

    Replays the waiter through the exact ``work`` item index, requires a
    current held ``blocked``/``doing`` wait whose parsed kind is ``ci``,
    ``publication_ci`` or ``proposal_merged`` with holder ``role:worker``,
    then collects live candidates through the shared
    ``work_wait_results.query_current_candidates`` helper, which queries only
    ``work_wait_results`` through its exact ``body.wait_event`` index for that
    current wait-event id. The shared helper bounds pages (16 rows, 16 pages),
    requires an exhaustive stable view, performs no deliveries, checks each
    candidate with ``work_wait_results.validate_result`` against the exact
    replayed wait event and holder, and refuses duplicate result kinds. Each
    current candidate is then checked for a live acknowledgement through the
    shared ``work_wait_results.query_ack_receipt`` helper, which queries only
    ``work_wait_result_acks`` through its exact ``body.source_id`` index for
    that candidate id with bounded exhaustive stable-view non-consuming pages
    (at most 16 rows in at most 16 pages per candidate, including removed rows)
    and validates the live row as host-authored with the exact acknowledgement
    schema, ``source_queue`` ``work_wait_results``, ``source_id`` equal to the
    candidate id, ``refs`` exactly ``[candidate id]``, source and refs digests
    against the exact candidate body and refs, the computed
    ``mizu.message_acks.Source(..., ACK_QUEUE).token('worker')``, row id equal
    to ``token[:32]`` and principal ``role:worker``. Removed, malformed,
    duplicate, unexhausted or inconsistent acknowledgement evidence refuses the
    entire output. The work, result and acknowledgement queue observations are
    not one atomic snapshot; a concurrent waiter change can make candidates
    stale, so rerun before a separate action. This never calls ``message_read``
    (which would record a delivery) and never writes, removes, acknowledges,
    wakes, or changes work status, readiness, runtime or authority. The
    candidate details are diagnostic only: not source truth, result delivery,
    work resolution, or historical/source coverage. Only a per-candidate
    ``live_receipt`` proves that exact candidate's acknowledgement;
    ``no_live_receipt_observed`` and a false aggregate
    ``acknowledgement_proved`` never prove non-acknowledgement.
    """
    if not isinstance(waiter_id, str) or work_view.ITEM_ID.fullmatch(waiter_id) is None:
        raise ConversionError("malformed work item id")
    safe_query = _safe_queue_query(queue_query)
    try:
        thread = work_view.project_thread(
            safe_query, waiter_id, schema,
            snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
    except ConversionError:
        raise
    except Exception:
        raise ConversionError("wait-results waiter query unavailable") from None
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
        pairs = query_current_candidates(safe_query, wait_row, holder=holder)
    except ConversionError:
        raise
    except (ValueError, TypeError, RecursionError) as exc:
        text = str(exc)
        if "wait result query" in text or "duplicate live wait result kind" in text:
            raise ConversionError(text[:300]) from None
        raise ConversionError("invalid wait result candidate: " + text[:300]) from None
    except Exception:
        raise ConversionError("wait result query unavailable") from None

    listed = []
    for candidate, detail in pairs:
        try:
            ack = query_ack_receipt(safe_query, candidate)
        except ConversionError:
            raise
        except (ValueError, TypeError, RecursionError) as exc:
            text = str(exc)
            if "wait result acknowledgement" in text:
                raise ConversionError(text[:300]) from None
            raise ConversionError("invalid wait result acknowledgement: " + text[:300]) from None
        except Exception:
            raise ConversionError("wait result acknowledgement query unavailable") from None
        body = candidate["body"]
        entry = {"id": candidate["id"], "kind": body["kind"],
                 "observed_at": body["observed_at"],
                 "source_digest": body["source_digest"], "detail": detail}
        if ack is None:
            entry["acknowledgement"] = {"status": "no_live_receipt_observed"}
        else:
            entry["acknowledgement"] = {"status": "live_receipt",
                                          "receipt": ack["id"],
                                          "principal": ack["body"]["principal"]}
        listed.append(entry)
    acknowledgement_proved = bool(listed) and all(
        entry["acknowledgement"]["status"] == "live_receipt" for entry in listed)
    return {"wait_event": wait_event_id, "wait_kind": wait["kind"], "holder": holder,
            "candidates": listed, "coverage": "exact_current_wait_event_only",
            "source_truth_proved": False, "delivery_proved": False,
            "acknowledgement_proved": acknowledgement_proved, "resolution_proved": False,
            "historical_coverage_proved": False}
