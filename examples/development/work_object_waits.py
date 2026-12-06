"""Pre-cutover work-item wait registration and shared exact readers."""
from __future__ import annotations

from convert_work import ConversionError, ITEM_ID
import work_view


def _item_id(value: object) -> bool:
    return isinstance(value, str) and ITEM_ID.fullmatch(value) is not None


def object_wait_target(wait: object) -> str | None:
    """Return an evaluated work-item edge; reject malformed evaluated waits.

    The schema-supported optional ``smoke_refs`` field is validated but does
    not change the edge being evaluated.
    """
    if type(wait) is not dict or wait.get("kind") != "object_resolved":
        return None
    subject = wait.get("subject")
    if type(subject) is not dict or subject.get("type") != "work_item":
        return None  # The store treats non-work-item subjects as inert history.
    if (set(wait) - {"kind", "subject", "smoke_refs"}
            or set(subject) != {"type", "id"}
            or not _item_id(subject.get("id"))):
        raise ConversionError("malformed active object_resolved work-item wait")
    if "smoke_refs" in wait:
        work_view.smoke_refs_field(wait["smoke_refs"], "work wait smoke_refs")
    return subject["id"]


def exact_work_reader(queue_query: work_view.QueueQuery) -> work_view.QueueQuery:
    """Allow only exact work-item index queries, including replay dependencies."""
    def read_item(request: dict) -> dict:
        scope = request["query"].get("scope", {})
        if (request["queue"] != work_view.QUEUE or not isinstance(scope, dict)
                or set(scope) != {"field", "value"} or scope["field"] != "body.item"
                or not _item_id(scope["value"])):
            raise ConversionError("object wait requires evidence outside the work-item index")
        try:
            return queue_query(request)
        except Exception:
            raise ConversionError("object wait query unavailable") from None

    return read_item


def check_object_wait_registration(queue_query: work_view.QueueQuery, waiter_id: str, wait: object,
                                   schema: dict, *, max_hops: int,
                                   snapshot_lookup: work_view.FactLookup | None = None,
                                   message_lookup: work_view.FactLookup | None = None) -> list[str]:
    """Return the exact path checked for a proposed edge, or refuse the whole check.

    Use an authorized, non-consuming queue reader and the declared work schema.
    The optional trusted, authorized, non-consuming snapshot and message lookups
    replay prior resolutions in each traversed target thread. Only current blocked
    object waits contribute edges. This reads no consistent multi-thread snapshot,
    makes no writes, and is not a resolution proof.
    """
    if type(max_hops) is not int or max_hops < 1:
        raise ConversionError("object wait max_hops must be a positive integer")
    if not _item_id(waiter_id):
        raise ConversionError("invalid object wait waiter id")
    try:
        target = object_wait_target(wait)
    except ConversionError:
        raise ConversionError("object_resolved registration requires an exact work-item subject") from None
    if target is None:
        raise ConversionError("object_resolved registration requires an exact work-item subject")
    if target == waiter_id:
        raise ConversionError("object wait cannot target itself")

    read_item = exact_work_reader(queue_query)
    path: list[str] = []
    seen = {waiter_id}
    while target is not None:
        if target in seen:
            raise ConversionError(f"object wait cycle at {target}")
        if len(path) == max_hops:
            raise ConversionError("object wait traversal limit exceeded")
        thread = work_view.project_thread(read_item, target, schema,
                                          snapshot_lookup=snapshot_lookup,
                                          message_lookup=message_lookup)
        if thread is None:
            raise ConversionError(f"object wait target missing: {target}")
        path.append(target)
        seen.add(target)
        item = thread["item"]
        target = object_wait_target(item.get("wait")) if item["status"] == "blocked" else None
    return path
