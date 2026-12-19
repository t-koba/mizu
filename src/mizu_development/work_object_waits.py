"""Pre-cutover work-item wait registration and shared exact readers."""
from __future__ import annotations

from mizu_development.work_records import ConversionError, ITEM_ID
from mizu_development import work_lineage
from mizu_development import work_view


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
        return None  # Non-work-item subjects are unsupported and never evaluated.
    if (set(wait) - {"kind", "subject", "smoke_refs"}
            or set(subject) != {"type", "id"}
            or not _item_id(subject.get("id"))):
        raise ConversionError("malformed active object_resolved work-item wait")
    if "smoke_refs" in wait:
        work_view.smoke_refs_field(wait["smoke_refs"], "work wait smoke_refs")
    return subject["id"]


def current_object_target(item: dict) -> str | None:
    """Pending waits hide both blocked and held doing work from readiness."""
    if item.get("status") not in ("blocked", "doing"):
        return None
    return object_wait_target(item.get("wait"))


def exact_work_reader(queue_query: work_view.QueueQuery) -> work_view.QueueQuery:
    """Allow only exact work-item and continuation-proof indexed queries."""
    work_select = ["seq", "queue", "id", "author", "at", "removed", "message"]
    lineage_select = ["seq", "queue", "id", "author", "removed", "message"]

    def read_exact(request: dict) -> dict:
        if not isinstance(request, dict) or set(request) - {"queue", "query", "cursor"}:
            raise ConversionError("object wait requires an exact indexed replay query")
        query = request.get("query")
        if not isinstance(query, dict) or set(query) != {"scope", "select", "limit"}:
            raise ConversionError("object wait requires an exact indexed replay query")
        scope = query.get("scope")
        if not isinstance(scope, dict) or set(scope) != {"field", "value"}:
            raise ConversionError("object wait requires an exact indexed replay query")
        queue = request.get("queue")
        if queue == work_view.QUEUE:
            valid = (scope["field"] == "body.item" and _item_id(scope["value"])
                     and query["select"] == work_select
                     and type(query["limit"]) is int
                     and 1 <= query["limit"] <= work_view.MAX_ROWS)
        elif queue == work_lineage.QUEUE:
            valid = (scope["field"] == "body.source_event"
                     and isinstance(scope["value"], str)
                     and work_lineage.MESSAGE_ID.fullmatch(scope["value"]) is not None
                     and query["select"] == lineage_select
                     and type(query["limit"]) is int
                     and 1 <= query["limit"] <= work_lineage.MAX_PAGE)
        else:
            valid = False
        if not valid:
            raise ConversionError("object wait requires an exact work-item or lineage index query")
        try:
            return queue_query(request)
        except Exception:
            raise ConversionError("object wait query unavailable") from None

    return read_exact


def check_object_wait_registration(queue_query: work_view.QueueQuery, waiter_id: str, wait: object,
                                   schema: dict, *, max_hops: int,
                                   snapshot_lookup: work_view.FactLookup | None = None,
                                   message_lookup: work_view.FactLookup | None = None) -> list[str]:
    """Return the exact path checked for a proposed edge, or refuse the whole check.

    Use an authorized, non-consuming queue reader and the declared work schema.
    The optional trusted, authorized, non-consuming snapshot and message lookups
    replay prior resolutions in each traversed target thread. Only current blocked
    and held doing object waits contribute edges. This reads no consistent
    multi-thread snapshot, makes no writes, and is not a resolution proof.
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
        target = current_object_target(thread["item"])
    return path
