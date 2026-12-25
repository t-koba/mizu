"""Read-only diagnosis of current receipt-backed wait results without delivery."""
from __future__ import annotations

from collections.abc import Callable

from mizu_development.work_records import ConversionError, ITEM_ID
from mizu.kernel.queue_query import query_queue

from .work_wait_results import _native_history_event, query_ack_receipt, query_current_candidates

_SUPPORTED = frozenset({"ci", "publication_ci", "proposal_merged"})


class _QueueQueryFailure(Exception):
    """Mark a failure at the untrusted queue-query boundary without its detail."""


def _safe_queue_query(queue_query: Callable[[dict], dict]) -> Callable[[dict], dict]:
    def query(request: dict) -> dict:
        try:
            return queue_query(request)
        except Exception:
            raise _QueueQueryFailure from None

    return query


def _observe_candidates(safe_query, wait_row: dict, wait: dict, holder: str) -> dict:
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


def observe_project_wait_results(project, waiter_id: str) -> dict:
    """Inspect live result candidates for the native work-history waiter.

    This is a non-consuming operator view. Work history establishes the exact
    current wait; only indexed queue queries inspect results and acknowledgements.
    """
    if not isinstance(waiter_id, str) or ITEM_ID.fullmatch(waiter_id) is None:
        raise ConversionError("malformed work item id")
    try:
        item = project.work_items.get(waiter_id)
    except KeyError:
        raise ConversionError("wait-results waiter thread absent") from None
    except Exception:
        raise ConversionError("wait-results native history unavailable") from None
    try:
        if not isinstance(item, dict) or item.get("id") != waiter_id:
            raise ConversionError("wait-results waiter thread absent")
        if item.get("status") not in ("blocked", "doing"):
            raise ConversionError("wait-results waiter is not a held blocked/doing wait")
        if item.get("holder") != "worker":
            raise ConversionError("wait-results waiter has no held worker holder")
        wait = item.get("wait")
        if not isinstance(wait, dict) or wait.get("kind") not in _SUPPORTED:
            raise ConversionError("wait-results waiter requires an exact ci/publication_ci/proposal_merged wait")
        wait_row = _native_history_event(project, waiter_id, item)
    except ConversionError:
        raise
    except Exception:
        raise ConversionError("wait-results native history unavailable") from None

    def queue_query(request: dict) -> dict:
        try:
            return query_queue(project.kernel_queues, request["queue"], "operator",
                               query=request.get("query", {}), cursor=request.get("cursor"))
        except Exception:
            raise _QueueQueryFailure from None

    return _observe_candidates(_safe_queue_query(queue_query), wait_row, wait, "role:worker")
