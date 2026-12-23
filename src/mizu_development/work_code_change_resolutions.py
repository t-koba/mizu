"""Build the exact queue-side resolution for a due code-change wait, without appending it."""
from __future__ import annotations

import hashlib

from mizu_development.work_records import WAIT_RESOLUTION_REASON, ConversionError, canonical
from mizu_development.work_object_waits import exact_work_reader
from mizu_development.work_wait_shapes import validate_code_change_wait as _validated_code_change_wait
from mizu_development import work_transitions
from mizu_development import work_replay, work_view


def build_code_change_resolution(queue_query: work_replay.QueueQuery, waiter_id: str,
                                 schema: dict, current_snapshot_id: str, *,
                                 snapshot_lookup: work_replay.FactLookup | None = None,
                                 message_lookup: work_replay.FactLookup | None = None) -> dict:
    """Return append arguments for one validated blocked code-change waiter.

    Use the declared work schema, an explicitly selected current snapshot id,
    and trusted, authorized, non-consuming readers. The same optional trusted,
    authorized, non-consuming snapshot and message lookups replay the waiter,
    including its prior resolutions. The waiter must be blocked on an exact
    ``code_change`` wait held by ``role:worker``, and the explicitly selected current
    snapshot binding must carry a valid ``code_digest`` that differs from the
    wait baseline. The result is a planned ``mizu:wait-resolution-v1``
    transition, not a write: it does not append, wake, reopen or change
    status, and its reads are not an atomic snapshot.

    The plan is neither external truth nor a proof: the selected snapshot is
    diagnostic only until the planned transition is appended by an authorized
    writer and replayed against the queue, which verifies the snapshot id,
    the bound digest, and the changed-code evidence. An unavailable lookup
    fails closed. An equal digest is pending, not due, and refuses.
    """
    if not work_replay.is_digest(current_snapshot_id):
        raise ConversionError("code-change resolution requires an exact current snapshot")
    read_item = exact_work_reader(queue_query)
    waiter = work_view.project_thread(read_item, waiter_id, schema,
                                      snapshot_lookup=snapshot_lookup,
                                      message_lookup=message_lookup)
    if waiter is None:
        raise ConversionError("code-change waiter thread absent")
    item = waiter["item"]
    if item["status"] != "blocked":
        raise ConversionError("code-change waiter is not blocked")
    wait_row = work_transitions.resolution_wait_row(waiter)
    wait = _validated_code_change_wait(item.get("wait"))

    baseline = wait["digest"]
    binding = work_replay.lookup_fact(snapshot_lookup, current_snapshot_id, "code-change")
    if binding.get("id") != current_snapshot_id:
        raise ConversionError("code-change resolution snapshot binding mismatch")
    code_digest = binding.get("code_digest")
    if not work_replay.is_digest(code_digest):
        raise ConversionError("code-change resolution snapshot binding mismatch")
    if code_digest == baseline:
        raise ConversionError("code-change has no new code")

    bundle = {
        "wait_rev": item["rev"],
        "wait_digest": hashlib.sha256(canonical(wait)).hexdigest(),
        "evidence": {
            "snapshot_id": current_snapshot_id,
            "code_digest": code_digest,
        },
    }
    encoded = canonical(bundle)
    body = work_transitions.transition_body(item, status="open", reason=WAIT_RESOLUTION_REASON)
    body["snapshot"] = current_snapshot_id
    body["holder"] = item["holder"]
    body["proof"] = hashlib.sha256(encoded).hexdigest()
    body["proof_bundle"] = encoded.decode("utf-8")
    return {"body": body, "refs": [wait_row["id"]]}
