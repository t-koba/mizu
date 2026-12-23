"""Read-only diagnosis of a current work-item object wait before cutover."""
from __future__ import annotations

from mizu_development.work_records import ConversionError
from mizu_development.work_object_waits import exact_work_reader, object_wait_target
from mizu_development import work_replay, work_view


def observe_object_wait(queue_query: work_replay.QueueQuery, waiter_id: str, schema: dict, *,
                       snapshot_lookup: work_replay.FactLookup | None = None,
                       message_lookup: work_replay.FactLookup | None = None) -> dict[str, str]:
    """Observe the target of a validated blocked waiter through exact work reads.

    Use the declared work schema and a trusted, authorized, non-consuming reader.
    The optional trusted, authorized, non-consuming snapshot and message lookups
    are passed to both thread replays so prior resolutions can be validated.
    Results are diagnostic, not atomic across threads or a resolution proof.
    Invalid or unavailable replay evidence raises ConversionError.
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
    target = object_wait_target(item.get("wait"))
    if target is None:
        raise ConversionError("object wait requires an exact work-item subject")

    thread = work_view.project_thread(read_item, target, schema,
                                      snapshot_lookup=snapshot_lookup,
                                      message_lookup=message_lookup)
    if thread is None:
        return {"status": "unknown", "reason": "target_thread_absent"}
    return target_verdict(thread["item"])


def target_verdict(view: dict) -> dict[str, str]:
    """Diagnose a present, replayed work-item target."""
    if view["status"] in work_replay.TERMINAL:
        return {"status": "due", "reason": "target_terminal"}
    return {"status": "pending", "reason": "target_active"}
