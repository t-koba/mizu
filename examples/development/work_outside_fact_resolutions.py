"""Build the exact queue-side resolution for a due outside-fact wait, without appending it."""
from __future__ import annotations

import hashlib
from collections.abc import Mapping

from convert_work import WAIT_RESOLUTION_REASON, ConversionError, canonical
from mizu.kernel.queues import allows
from work_object_waits import exact_work_reader
from work_outside_fact_liveness import observe_outside_fact_wait
import work_transitions
import work_view


def build_outside_fact_resolution(queue_query: work_view.QueueQuery, waiter_id: str,
                                  schema: dict, queue_declarations: Mapping, *,
                                  snapshot_lookup: work_view.FactLookup | None = None,
                                  message_lookup: work_view.FactLookup | None = None) -> dict:
    """Return append arguments for one validated blocked outside-fact waiter.

    Use the declared work schema, the declared queue map, and a trusted,
    authorized, non-consuming reader. The waiter must be blocked on an exact
    ``outside_fact`` wait whose named queue declares the ``outside_fact_digest``
    index, and that queue must currently hold exactly one due live
    ``host``/``operator`` message matching both the digest and the verbatim
    body. The result is a planned ``mizu:wait-resolution-v1`` transition, not
    a write: it does not append, wake, reopen or change status, and its
    bounded exact-index reads are not an atomic snapshot.

    The plan is neither external truth nor a proof: the candidate is
    diagnostic only until the planned transition is appended by an authorized
    writer and replayed against the queue, which verifies the message id,
    queue, author, verbatim observation, and availability. The optional trusted
    authorized read-only ``snapshot_lookup``/``message_lookup`` closures replay
    prior resolutions in the waiter thread; an unavailable lookup fails closed.
    """
    read_item = exact_work_reader(queue_query)
    waiter = work_view.project_thread(read_item, waiter_id, schema,
                                      snapshot_lookup=snapshot_lookup,
                                      message_lookup=message_lookup)
    if waiter is None:
        raise ConversionError("outside-fact waiter thread absent")
    item = waiter["item"]
    if item["status"] != "blocked":
        raise ConversionError("outside-fact waiter is not blocked")
    if item.get("holder") is None:
        raise ConversionError("outside-fact waiter has no holder")
    work_view.appendable_tail(waiter)
    wait = item.get("wait")
    if not isinstance(wait, dict) or wait.get("kind") != "outside_fact":
        raise ConversionError("outside-fact waiter requires an exact outside_fact wait")
    queue = wait.get("queue")
    if not isinstance(queue, str) or not queue:
        raise ConversionError("outside-fact wait has a malformed queue")

    events = waiter["events"]
    wait_row, wait_body = events[-1]
    if (wait_body.get("kind") != "wait" or wait_body.get("rev") != item["rev"]
            or wait_body.get("status") != "blocked"):
        raise ConversionError("outside-fact event is not the waiter's current wait")

    result = observe_outside_fact_wait(queue_query, wait, queue_declarations)
    if result.get("status") != "due":
        reason = result.get("reason", "unknown")
        raise ConversionError(
            f"outside-fact has no single due live match: {reason}")
    candidate = result.get("candidate")
    if (not isinstance(candidate, str)
            or work_view.MESSAGE_ID.fullmatch(candidate) is None):
        raise ConversionError("outside-fact resolution candidate is malformed")
    if result.get("reason") != "single_due_match":
        raise ConversionError("outside-fact has no single due live match: unknown")
    declaration = queue_declarations.get(queue)
    readers = getattr(declaration, "read", None)
    holder = item["holder"]
    if not isinstance(readers, tuple) or not allows(readers, holder):
        raise ConversionError("outside-fact candidate queue is not readable by holder")

    bundle = {
        "wait_rev": item["rev"],
        "wait_digest": hashlib.sha256(canonical(wait)).hexdigest(),
        "evidence": {
            "queue": queue,
            "message_id": candidate,
        },
    }
    encoded = canonical(bundle)
    body = work_transitions.transition_body(item, status="open", reason=WAIT_RESOLUTION_REASON)
    body["holder"] = item["holder"]
    body["proof"] = hashlib.sha256(encoded).hexdigest()
    body["proof_bundle"] = encoded.decode("utf-8")
    return {"body": body, "refs": [wait_row["id"], candidate]}
