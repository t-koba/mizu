"""Validate worker-authored continuation edges and indexed proof reads.

Only use authentic queue_query metadata, not author claims from message bodies.
Each edge's kernel refs pin its exact endpoint events; work_view validates those
work states and their authenticated authorship.
"""
from __future__ import annotations

from collections.abc import Callable
import datetime as dt
import hashlib
import json
import re

from convert_work import MAX_REVISIONS

QUEUE = "work_lineage"
ITEM_ID = re.compile(r"wi_[0-9a-f]{32}")
MESSAGE_ID = re.compile(r"[0-9a-f]{32}")
MAX_REV = MAX_REVISIONS  # Backward-compatible alias; the ceiling lives in convert_work.
MAX_PAGE = 64  # queue_query row bound.
MAX_CURSOR = 512  # queue_query cursor character bound.
FIELDS = {"kind", "source_item", "source_event", "source_rev",
          "target_item", "target_event", "target_rev"}


def _check_id(value: object, pattern: re.Pattern[str], field: str) -> None:
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise ValueError(f"invalid lineage {field}")


def edge_id(source_item: str, source_event: str, target_item: str) -> str:
    """Bind retry identity to the source state event and the target item."""
    _check_id(source_item, ITEM_ID, "source_item")
    _check_id(source_event, MESSAGE_ID, "source_event")
    _check_id(target_item, ITEM_ID, "target_item")
    if source_item == target_item:
        raise ValueError("lineage edge endpoints must differ")
    # All fields are ASCII; use the store's compact JSON with trailing LF.
    key = ["work-lineage-edge-v1", source_item, source_event, target_item]
    return hashlib.sha256((json.dumps(key, separators=(",", ":")) + "\n").encode()).hexdigest()[:32]


def validate_edge(row: object) -> dict:
    """Project one live row from an authorized work_lineage queue query."""
    if not isinstance(row, dict) or row.get("queue") != QUEUE or row.get("removed") is not False:
        raise ValueError("invalid or removed lineage row")
    if row.get("author") != "role:worker":
        raise ValueError("lineage row requires authenticated worker authorship")
    message = row.get("message")
    if not isinstance(message, dict) or set(message) != {"body", "refs"}:
        raise ValueError("lineage row requires a visible message with endpoint refs")
    body = message["body"]
    if not isinstance(body, dict) or set(body) != FIELDS or body["kind"] != "continuation":
        raise ValueError("invalid lineage edge fields")
    _check_id(body["source_event"], MESSAGE_ID, "source_event")
    _check_id(body["target_event"], MESSAGE_ID, "target_event")
    if body["source_event"] == body["target_event"]:
        raise ValueError("lineage endpoint events must differ")
    if message["refs"] != [body["source_event"], body["target_event"]]:
        raise ValueError("lineage refs must name the exact source and target events")
    for field in ("source_rev", "target_rev"):
        if type(body[field]) is not int or not 1 <= body[field] <= MAX_REVISIONS:
            raise ValueError(f"invalid lineage {field}")
    identifier = edge_id(body["source_item"], body["source_event"], body["target_item"])
    if row.get("id") != identifier:
        raise ValueError("lineage edge id does not match its identity")
    return {"id": identifier, **body}


def _valid_cursor(cursor: object) -> bool:
    return isinstance(cursor, str) and len(cursor) <= MAX_CURSOR and bool(cursor.strip())


def _project_query_page(queue_query: Callable[[dict], dict], field: str, value: str, *,
                        limit: int, cursor: str | None) -> dict:
    args = {"queue": QUEUE, "query": {
        "scope": {"field": f"body.{field}", "value": value},
        "select": ["seq", "queue", "id", "author", "removed", "message"],
        "limit": limit,
    }}
    if cursor is not None:
        args["cursor"] = cursor
    page = queue_query(args)
    if (not isinstance(page, dict) or not isinstance(page.get("rows"), list)
            or len(page["rows"]) > limit or not {"view_at", "next", "pending", "more"} <= page.keys()):
        raise ValueError("invalid lineage query page")
    try:
        if dt.datetime.fromisoformat(page["view_at"]).utcoffset() is None:
            raise ValueError
    except (TypeError, ValueError):
        raise ValueError("invalid lineage query view_at") from None
    next_cursor = page["next"]
    if next_cursor is None:
        if page["pending"] is not False or page["more"] is not False:
            raise ValueError("lineage page is not exhausted and has no cursor")
    elif (not _valid_cursor(next_cursor) or next_cursor == cursor
          or page["pending"] is not True or page["more"] is not None):
        raise ValueError("invalid lineage page continuation")

    edges, seen, previous = [], set(), None
    for row in page["rows"]:
        edge = validate_edge(row)
        if edge[field] != value:
            raise ValueError("lineage edge outside requested scope")
        seq = row.get("seq")
        if (type(seq) is not int or seq < 1 or (previous is not None and seq >= previous)
                or edge["id"] in seen):
            raise ValueError("invalid lineage page order or duplicate edge")
        previous = seq
        seen.add(edge["id"])
        edges.append(edge)
    return {"edges": edges, "next": next_cursor, "view_at": page["view_at"]}


def project_page(queue_query: Callable[[dict], dict], item: str, direction: str, *,
                 limit: int = MAX_PAGE, cursor: str | None = None) -> dict:
    """Use one trusted queue_query(args) call; return edges, next and view_at.

    Pass the returned next with the same item, direction and limit. The queue
    authenticates the opaque cursor, including its binding to the query scope.
    """
    _check_id(item, ITEM_ID, "item")
    if direction not in ("incoming", "outgoing"):
        raise ValueError("lineage direction must be incoming or outgoing")
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE:
        raise ValueError("invalid lineage page limit")
    if cursor is not None and not _valid_cursor(cursor):
        raise ValueError("invalid lineage page cursor")
    endpoint = "target_item" if direction == "incoming" else "source_item"
    return _project_query_page(queue_query, endpoint, item, limit=limit, cursor=cursor)


def project_source_event(queue_query: Callable[[dict], dict], source_event: str) -> dict:
    """Read one indexed edge for an exact continued source event.

    A visible row proves existence even when more sibling targets follow. An
    empty page with a cursor is incomplete evidence and fails closed.
    """
    _check_id(source_event, MESSAGE_ID, "source_event")
    page = _project_query_page(queue_query, "source_event", source_event,
                               limit=1, cursor=None)
    if not page["edges"] and page["next"] is not None:
        raise ValueError("source-event lineage query is incomplete")
    return page
