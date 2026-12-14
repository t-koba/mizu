"""Development work projections shared by live pages, history and terminal notices."""
import datetime as dt

from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical, now, text_preview
from . import completion, lifecycle, waits

MAX_ROW_BYTES = 8192
MAX_PREVIEW_BYTES = 1024
PREVIEW_FIELDS = ("description", "scope", "reason")
PREVIEW_KEYS = frozenset(field + "_preview" for field in PREVIEW_FIELDS)


def timestamp_order(value: str) -> int:
    """Convert a timezone-aware timestamp to exact UTC microseconds."""
    try:
        parsed = dt.datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            raise ValueError("naive timestamp")
        delta = parsed - dt.datetime(1, 1, 1, tzinfo=dt.timezone.utc)
    except (OverflowError, TypeError, ValueError) as exc:
        raise Denied("Invalid work-item cursor timestamp") from exc
    return ((delta.days * 86400 + delta.seconds) * 1_000_000) + delta.microseconds


def projection(item, since, blocked_since, maximum):
    """Hold age is visibility only; future starts clamp to zero."""
    elapsed = None if since is None else timestamp_order(now()) - timestamp_order(since)
    view = {"item": item, "doing_since": since,
            "doing_age_seconds": None if elapsed is None else max(0, elapsed) // 1_000_000,
            **waits.blocked_age(blocked_since)}
    if len(canonical(view)) > maximum:
        raise LimitExceeded("Work-item projection exceeds byte bound")
    return view


def _previews(row, item):
    for field in PREVIEW_FIELDS:
        if field in item and (field == "description" or item[field] is not None):
            row[field + "_preview"], row[field + "_truncated"] = text_preview(item[field], MAX_PREVIEW_BYTES)


def fit_previews(row, *, margin=0):
    """Shorten only previews, in field order, keeping wait and other evidence intact."""
    size = len(canonical(row))
    for field in PREVIEW_FIELDS:
        if size <= MAX_ROW_BYTES:
            break
        key = field + "_preview"
        value = row.get(key)
        if isinstance(value, str) and value:
            keep = len(value.encode("utf-8")) - (size - MAX_ROW_BYTES) - margin
            row[key], row[field + "_truncated"] = text_preview(value, max(0, keep))
            size = len(canonical(row))
    return size <= MAX_ROW_BYTES


def open_row(item: dict, view: dict, *, wait_liveness=None) -> tuple:
    """Build one bounded open-page row and its ordering key."""
    sort_key = (lifecycle.OPEN_STATUS_ORDER[item["status"]],
                timestamp_order(item["created_at"]),
                int(item["id"][3:], 16))
    row = {key: item[key] for key in
           ("id", "title", "origin", "status", "rev", "holder",
            "created_at", "updated_at")}
    row.update({key: view[key] for key in
                ("doing_since", "doing_age_seconds")})
    if "wait_resolution" in item:
        row["wait_resolution"] = item["wait_resolution"]
    if item["status"] == "blocked" or item.get("wait") is not None:
        row["wait"] = item["wait"]
        if wait_liveness is not None:
            row["wait_liveness"] = wait_liveness
    if item["status"] == "blocked":
        row.update({key: view[key] for key in
                    ("blocked_since", "blocked_age_seconds")})
    _previews(row, item)
    if not fit_previews(row):
        raise LimitExceeded("Work-item page row exceeds byte bound")
    return sort_key, row


def closed_row(item: dict) -> tuple:
    """Build one bounded closed-page row and its newest-first key."""
    sort_key = (-timestamp_order(item["updated_at"]), int(item["id"][3:], 16))
    row = {key: item[key] for key in ("id", "title", "status", "origin", "rev", "updated_at")}
    row["actor"] = item.get("actor")
    if not isinstance(row["actor"], str) or not row["actor"]:
        raise Denied("Closed work item lacks actor attribution")
    _previews(row, item)
    row.update(completion.closed_fields(item))
    if len(canonical(row)) > MAX_ROW_BYTES:
        raise LimitExceeded("Closed work-item page row exceeds byte bound")
    return sort_key, row
