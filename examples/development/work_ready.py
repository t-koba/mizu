"""Conservative, pre-cutover queue projection of role-ready work candidates."""
from __future__ import annotations

import datetime as dt
import heapq
import re

from convert_work import ConversionError, ITEM_ID, MESSAGE_ID, canonical, timestamp

MAX_PAGE_ROWS = 100
MAX_CURSOR_CHARS = 67
MAX_ACTIVE = 32_768  # work_catalog's 64-page by 512-row query ceiling
MAX_ORIGIN_BYTES = 512
STATUS_ORDER = {"doing": 0, "blocked": 1, "open": 2}
_CURSOR_TIME = re.compile(r"-?(?:0|[1-9][0-9]{0,17})\Z")
_ROLE = re.compile(r"role:[a-z][a-z0-9_-]{0,62}\Z")


class _ReverseKey:
    """Let a min-heap retain the greatest key at its root."""

    def __init__(self, value):
        self.value = value

    def __lt__(self, other):
        return self.value > other.value


def _timestamp_order(value):
    """Return exact UTC microseconds, matching the store's ready-page key."""
    moment = timestamp(value, "ready-work created_at")
    try:
        delta = moment - dt.datetime(1, 1, 1, tzinfo=dt.timezone.utc)
    except (OverflowError, TypeError, ValueError) as exc:
        raise ConversionError("invalid ready-work created_at") from exc
    return ((delta.days * 86400 + delta.seconds) * 1_000_000) + delta.microseconds


def _cursor_key(cursor):
    if cursor is None:
        return None
    if not isinstance(cursor, str) or len(cursor) > MAX_CURSOR_CHARS:
        raise ConversionError("invalid ready-work cursor")
    parts = cursor.split("|")
    if (len(parts) != 4 or parts[0] != "wr2" or parts[1] not in STATUS_ORDER
            or not ITEM_ID.fullmatch(parts[3])):
        raise ConversionError("invalid ready-work cursor")
    if parts[2] == "-":
        instant_rank, instant = 1, 0
    elif _CURSOR_TIME.fullmatch(parts[2]):
        instant_rank, instant = 0, int(parts[2])
    else:
        raise ConversionError("invalid ready-work cursor")
    return STATUS_ORDER[parts[1]], instant_rank, instant, int(parts[3][3:], 16)


def _principal(value):
    return value is None or (isinstance(value, str) and _ROLE.fullmatch(value) is not None)


def _origin(value):
    try:
        if value is None:
            return True
        if isinstance(value, str):
            return (1 <= len(value) <= MAX_ORIGIN_BYTES and value.strip()
                    and "\x00" not in value)
        return isinstance(value, dict) and len(canonical(value)) <= MAX_ORIGIN_BYTES
    except (TypeError, ValueError, RecursionError):
        return False


def _row(entry):
    if (not isinstance(entry, dict) or not isinstance(entry.get("view"), dict)
            or not isinstance(entry.get("item"), str) or not ITEM_ID.fullmatch(entry["item"])
            or not isinstance(entry.get("seed_event"), str)
            or not MESSAGE_ID.fullmatch(entry["seed_event"])
            or not isinstance(entry.get("id"), str)
            or not MESSAGE_ID.fullmatch(entry["id"])):
        raise ConversionError("malformed ready-work catalog candidate")
    view = entry["view"]
    if (view.get("item") != entry["item"]
            or not isinstance(view.get("status"), str) or view["status"] not in STATUS_ORDER
            or type(view.get("rev")) is not int or not 1 <= view["rev"] <= 256
            or not isinstance(view.get("title"), str) or not 1 <= len(view["title"]) <= 200
            or not view["title"].strip() or "\x00" in view["title"]
            or not _principal(view.get("holder")) or not _origin(view.get("origin"))):
        raise ConversionError("invalid ready-work item view")
    wait = view.get("wait")
    if wait is not None and (view["status"] not in {"blocked", "doing"}
                             or not isinstance(wait, dict)
                             or not isinstance(wait.get("kind"), str)):
        raise ConversionError("invalid ready-work wait")
    if view["status"] == "doing" and view.get("holder") is None:
        raise ConversionError("doing work has no holder")
    if view["status"] == "blocked" and not isinstance(wait, dict):
        raise ConversionError("blocked work has no validated wait")
    created_order = (_timestamp_order(view["created_at"]) if "created_at" in view else None)
    row = {"id": entry["item"], "title": view["title"], "origin": view.get("origin"),
           "status": view["status"], "rev": view["rev"], "holder": view.get("holder"),
           "ordering_fallback": created_order is None}
    if created_order is not None:
        row["created_at"] = view["created_at"]
    if "wait_resolution" in view:
        row["wait_resolution"] = view["wait_resolution"]
    key = (STATUS_ORDER[view["status"]], 1 if created_order is None else 0,
           0 if created_order is None else created_order, int(entry["item"][3:], 16))
    return view, row, key


def _cursor_token(row):
    instant = "-" if "created_at" not in row else str(_timestamp_order(row["created_at"]))
    return f"wr2|{row['status']}|{instant}|{row['id']}"


def project_ready(catalog: dict, *, role: str, capacity_limit: int,
                  limit: int = 25, cursor: str | None = None) -> dict:
    """Project no-wait candidates, with honest coverage and ordering diagnostics.

    The global catalog is mandatory. Open work and held doing work without a
    wait are decided exactly; role-visible blocked or wait-bearing work is
    excluded and counted as unsupported, never promoted from missing evidence.
    Timestamped candidates follow the store's status, normalized UTC-microsecond
    creation time, then item-id ordering. Legacy candidates without a timestamp
    remain in the page after timestamped candidates of the same status, ordered
    by item id; fallback is reported rather than hidden. This is advisory
    migration evidence, not a runtime or authority switch.
    """
    if (not isinstance(catalog, dict) or "item_filter" not in catalog
            or catalog["item_filter"] is not None):
        raise ConversionError("ready-work projection requires a global unfiltered catalog")
    if (catalog.get("coverage_incomplete") is not False
            or catalog.get("incomplete") != []
            or not isinstance(catalog.get("active"), list)
            or not isinstance(catalog.get("stale"), list)
            or len(catalog["active"]) > MAX_ACTIVE):
        raise ConversionError("ready-work projection requires complete catalog coverage")
    if not isinstance(role, str) or _ROLE.fullmatch(role) is None:
        raise ConversionError("invalid ready-work role principal")
    if type(capacity_limit) is not int or not 1 <= capacity_limit <= MAX_PAGE_ROWS:
        raise ConversionError("invalid ready-work capacity limit")
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE_ROWS:
        raise ConversionError("invalid ready-work page size")
    after = _cursor_key(cursor)

    doing_in_use = sum(
        isinstance(entry, dict) and isinstance(entry.get("view"), dict)
        and entry["view"].get("status") == "doing"
        and entry["view"].get("holder") == role
        for entry in catalog["active"])
    seen = set()
    unsupported = total = eligible = ordering_fallback_count = 0
    selected = []
    for entry in catalog["active"]:
        view, row, key = _row(entry)
        item_id = row["id"]
        if item_id in seen:
            raise ConversionError("duplicate ready-work item")
        seen.add(item_id)
        status, holder = row["status"], row["holder"]
        visible = (holder in (None, role) if status == "open"
                   else holder == role if status == "doing"
                   else holder in (None, role))
        if not visible:
            continue
        if status == "blocked" or view.get("wait") is not None:
            unsupported += 1
            continue
        if status == "open" and doing_in_use >= capacity_limit:
            continue
        total += 1
        if row["ordering_fallback"]:
            ordering_fallback_count += 1
        if after is not None and key <= after:
            continue
        eligible += 1
        candidate = (_ReverseKey(key), key, row)
        if len(selected) < limit:
            heapq.heappush(selected, candidate)
        elif key < selected[0][1]:
            heapq.heapreplace(selected, candidate)

    ordered = sorted(selected, key=lambda value: value[1])
    rows = [value[2] for value in ordered]
    overflow = max(0, eligible - len(rows))
    truncated = overflow > 0
    next_cursor = _cursor_token(rows[-1]) if truncated and rows else None
    fallback = ordering_fallback_count > 0
    return {"items": rows, "total": total, "cursor": cursor,
            "next_cursor": next_cursor, "overflow_count": overflow,
            "truncated": truncated, "coverage_complete": unsupported == 0,
            "unsupported_count": unsupported, "capacity_in_use": doing_in_use,
            "capacity_limit": capacity_limit,
            "ordering_basis": ("status_created_at_item_id_legacy_id_fallback_v1"
                               if fallback else "status_created_at_item_id_v1"),
            "ordering_fallback_count": ordering_fallback_count,
            "ordering_complete": not fallback, "runtime_parity": False}
