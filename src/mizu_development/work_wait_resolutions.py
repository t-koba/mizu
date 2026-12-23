"""Build the exact queue-side resolution for a due object wait, without appending it."""
from __future__ import annotations

import hashlib

from mizu_development.work_records import WAIT_RESOLUTION_REASON, ConversionError, canonical
from mizu_development.work_object_waits import exact_work_reader, object_wait_target
from mizu_development import work_transitions
from mizu_development import work_replay, work_view


def build_object_wait_resolution(queue_query: work_replay.QueueQuery, waiter_id: str,
                                 schema: dict, *,
                                 snapshot_lookup: work_replay.FactLookup | None = None,
                                 message_lookup: work_replay.FactLookup | None = None) -> dict:
    """Return append arguments for one validated blocked waiter's resolution.

    Use the declared work schema and a trusted, authorized, non-consuming reader.
    The same optional trusted, authorized, non-consuming snapshot and message
    lookups replay both the waiter and target, including their prior resolutions.
    The waiter must be blocked on an exact work-item subject whose current target
    projection is terminal, and the current holder must be ``role:worker``. The
    proposed dependency shares the waiter replay budget. Planning does not
    append, wake, reopen or change status; reads are not an atomic snapshot.
    """
    def prospective_target(waiter):
        if waiter is None:
            raise ConversionError("object wait waiter thread absent")
        item = waiter["item"]
        if item["status"] != "blocked":
            raise ConversionError("object wait waiter is not blocked")
        work_transitions.resolution_wait_row(waiter)
        target = object_wait_target(item.get("wait"))
        if target is None:
            raise ConversionError("object wait requires an exact work-item subject")
        return target

    waiter, target_view = work_view.project_with_dependency(
        exact_work_reader(queue_query), waiter_id, schema, snapshot_lookup=snapshot_lookup,
        message_lookup=message_lookup, prospective_target=prospective_target)
    item = waiter["item"]
    wait_row = work_transitions.resolution_wait_row(waiter)
    if target_view is None:
        raise ConversionError("object wait target thread absent")
    if target_view["status"] not in work_replay.TERMINAL:
        raise ConversionError("object wait target is not terminal")

    bundle = {
        "wait_rev": item["rev"],
        "wait_digest": hashlib.sha256(canonical(item["wait"])).hexdigest(),
        "evidence": {
            "event": target_view["item"],
            "digest": work_replay.terminal_digest_of(target_view),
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
