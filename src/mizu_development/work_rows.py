"""Development work projections shared by live pages, history and terminal notices."""
import datetime as dt

from mizu.errors import Denied, LimitExceeded
from mizu.fs import DIGEST, canonical, now, text_preview
from . import completion, lifecycle, waits

MAX_ROW_BYTES = 8192
MAX_PREVIEW_BYTES = 1024
PREVIEW_FIELDS = ("description", "scope", "reason")
PREVIEW_KEYS = frozenset(field + "_preview" for field in PREVIEW_FIELDS)


def stable_display(row):
    """Compare timestamps and liveness, not elapsed time at render."""
    stable = {k: v for k, v in row.items()
              if k not in {"age_seconds", "doing_age_seconds", "blocked_age_seconds"}}
    wait = stable.get("wait_liveness")
    if isinstance(wait, dict) and "blocked_age_seconds" in wait:
        stable["wait_liveness"] = {k: v for k, v in wait.items() if k != "blocked_age_seconds"}
    return stable


OPEN_PAGE = "open_work_items"
OPENING_ROWS = dict.fromkeys(("ready_work", OPEN_PAGE), stable_display)


def detail_page(work, project):
    """Only the by-ID work read can replace these previews."""
    return {**work, "items": project(OPEN_PAGE, work["items"], PREVIEW_KEYS, "work_items_read")}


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


def request_state(store, publication_id, sha, policy=None):
    """One exact local receipt lookup; uncertainty never implies no dispatch."""
    from mizu_development.ci_requests import CiRequests, MAX_EXACT_REQUEST_IDS

    unknown = {"state": "unknown", "request_ids": [], "truncated": False}
    if policy is None:
        return unknown
    try:
        state = CiRequests(store.root, policy).exact_request_state(publication_id, sha)
        ids = state["request_ids"]
        if (set(state) != set(unknown) or state["state"] not in {
                "not_requested", "not_dispatched", "unresolved", "resolved", "unknown"}
                or not isinstance(ids, list) or len(ids) > MAX_EXACT_REQUEST_IDS
                or not all(DIGEST.fullmatch(value) for value in ids)
                or type(state["truncated"]) is not bool):
            state = unknown
    except Exception:
        state = unknown
    return state


def with_request_state(record, store, config):
    """Copy only CI waits, adding bounded local evidence, never persisted state."""
    wait = record.get("wait")
    if not isinstance(wait, dict) or wait.get("kind") != "ci":
        return record
    state = request_state(store, wait.get("publication_id"), wait.get("sha"),
                          getattr(config, "ci_requests", None))
    return {**record, "ci_request_state": state}


def decorate_open(page, store, config, holder):
    """Only the holder sees request evidence in the prompt and order hash."""
    items = None
    for index, row in enumerate(page["items"]):
        if row.get("holder") != holder:
            continue
        candidate = with_request_state(row, store, config)
        if candidate is row:
            continue
        if not fit_previews(candidate, margin=32):
            state = candidate["ci_request_state"]
            candidate["ci_request_state"] = {**state, "request_ids": [], "truncated": True}
            if not state["request_ids"] or not fit_previews(candidate, margin=32):
                raise LimitExceeded("Decorated work-item row exceeds byte bound")
        if items is None:
            items = page["items"].copy()
        items[index] = candidate
    return page if items is None else {**page, "items": items}


def open_key(item: dict) -> tuple:
    """Ordering key shared by open pages and blocked diagnostics."""
    return (lifecycle.OPEN_STATUS_ORDER[item["status"]],
            timestamp_order(item["created_at"]),
            int(item["id"][3:], 16))


def open_row(item: dict, view: dict, *, wait_liveness=None) -> tuple:
    """Build one bounded open-page row and its ordering key."""
    sort_key = open_key(item)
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
