"""Build the exact queue-side resolution for a due object wait, without appending it."""
from __future__ import annotations

import hashlib

from convert_work import WAIT_RESOLUTION_REASON, ConversionError, canonical
from work_object_waits import exact_work_reader, object_wait_target
import work_transitions
import work_view


def build_object_wait_resolution(queue_query: work_view.QueueQuery, waiter_id: str,
                                 schema: dict, *,
                                 snapshot_lookup: work_view.FactLookup | None = None,
                                 message_lookup: work_view.FactLookup | None = None) -> dict:
    """Return append arguments for one validated blocked waiter's resolution.

    Use the declared work schema and a trusted, authorized, non-consuming reader.
    The same optional trusted, authorized, non-consuming snapshot and message
    lookups replay both the waiter and target, including their prior resolutions.
    The waiter must be blocked on an exact work-item subject whose current target
    projection is terminal, and the current holder must be ``role:worker``. The
    result is a planned transition, not a write: it
    does not append, wake, reopen or change status, and its two thread reads are
    not an atomic snapshot.
    """
    read_item = exact_work_reader(queue_query)
    waiter = work_view.project_thread(read_item, waiter_id, schema,
                                      snapshot_lookup=snapshot_lookup,
                                      message_lookup=message_lookup)
    if waiter is None:
        raise ConversionError("object wait waiter thread absent")
    item = waiter["item"]
    if item["status"] != "blocked":
        raise ConversionError("object wait waiter is not blocked")
    work_transitions.require_worker_resolution_holder(item)
    work_view.appendable_tail(waiter)
    target = object_wait_target(item.get("wait"))
    if target is None:
        raise ConversionError("object wait requires an exact work-item subject")

    thread = work_view.project_thread(read_item, target, schema,
                                      snapshot_lookup=snapshot_lookup,
                                      message_lookup=message_lookup)
    if thread is None:
        raise ConversionError("object wait target thread absent")
    target_view = thread["item"]
    if target_view["status"] not in work_view.TERMINAL:
        raise ConversionError("object wait target is not terminal")

    events = waiter["events"]
    wait_row, wait_body = events[-1]
    if (wait_body.get("kind") != "wait" or wait_body.get("rev") != item["rev"]
            or wait_body.get("status") != "blocked"):
        raise ConversionError("object wait event is not the waiter's current wait")

    bundle = {
        "wait_rev": item["rev"],
        "wait_digest": hashlib.sha256(canonical(item["wait"])).hexdigest(),
        "evidence": {
            "event": target,
            "digest": work_view.terminal_digest_of(target_view),
            "rev": target_view["rev"],
            "state": target_view["status"],
        },
    }
    encoded = canonical(bundle)
    body = work_transitions.transition_body(item, status="open", reason=WAIT_RESOLUTION_REASON)
    body["holder"] = item["holder"]
    body["proof"] = hashlib.sha256(encoded).hexdigest()
    body["proof_bundle"] = encoded.decode("utf-8")
    return {"body": body, "refs": [wait_row["id"]]}
