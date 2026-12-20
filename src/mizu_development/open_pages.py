"""Ready and blocked projections, observer events and parked-writer liveness."""
from __future__ import annotations

import datetime as dt
import heapq
import time

from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import DIGEST, canonical, digest, identifier, lock

from . import lifecycle, ready_index, waits, work_bounds, work_rows
from .creation import ITEM_ID
from .progress import validate_progress


def cursor_key(cursor: str | None):
    if cursor is None:
        return None
    if not isinstance(cursor, str) or len(cursor) > work_bounds.MAX_CURSOR_CHARS:
        raise Denied("Invalid work-item cursor")
    parts = cursor.split("|")
    if (len(parts) != 4 or parts[0] != "wi1" or parts[1] not in lifecycle.OPEN_STATUS_ORDER
            or work_bounds.CURSOR_TIME.fullmatch(parts[2]) is None
            or ITEM_ID.fullmatch(parts[3]) is None):
        raise Denied("Invalid work-item cursor")
    return (lifecycle.OPEN_STATUS_ORDER[parts[1]], int(parts[2]), int(parts[3][3:], 16))


def cursor_token(row: dict) -> str:
    created = work_rows.timestamp_order(row["created_at"])
    token = f"wi1|{row['status']}|{created}|{row['id']}"
    if len(token) > work_bounds.MAX_CURSOR_CHARS:
        raise LimitExceeded("Work-item cursor exceeds character bound")
    return token


class _ReverseKey:
    """Heap wrapper that keeps the worst (largest) natural key at the root."""
    __slots__ = ("value",)

    def __init__(self, value):
        self.value = value

    def __lt__(self, other):
        return self.value > other.value

    def __eq__(self, other):
        return isinstance(other, _ReverseKey) and self.value == other.value


class ReadySelection:
    def __init__(self, store, *, role_name=None, writer_roles=None, ci_unreachable=None):
        self.store = store
        self.role = role_name
        self.writer_roles = writer_roles
        self.ci_unreachable = ci_unreachable
        self.snapshot = waits.current_snapshot_once(store)
        self.unknown_blocked = self.held_pending_waits = self.ready_sum = 0

    def project(self, item, view):
        if not waits.visible_to_role(item, self.role):
            return None
        blocked = item["status"] == "blocked"
        wait = item.get("wait")
        state = None
        if blocked or wait is not None:
            if not blocked and (self.role is None or item["status"] != "doing"):
                return None
            state = waits.liveness(self.store, wait, self.snapshot, item=item,
                                   writer_roles=self.writer_roles, ci_unreachable=self.ci_unreachable)
            if not self._eligible(blocked, state["state"], state.get("self_resolvable")):
                return None

        self.ready_sum = (self.ready_sum + ready_index.leaf(item, state)) % ready_index.MOD
        return work_rows.open_row(item, view, wait_liveness=state)

    def _eligible(self, blocked, kind, self_resolvable):
        if blocked:
            if kind == "unknown":
                self.unknown_blocked += 1
            return kind in ("due", "impossible", "absent", "terminal") or (
                kind == "pending" and self_resolvable)
        if kind in ("pending", "unknown", "receipt_bound"):
            self.held_pending_waits += 1
            return False
        return True

    def finish(self, result):
        signature = digest(canonical(["ready-set-v1", result["total"], f"{self.ready_sum:064x}"]))
        return {**result, "signature": signature, "unknown_blocked": self.unknown_blocked,
                "held_pending_waits": self.held_pending_waits,
                "coverage_complete": self.unknown_blocked == 0}


def page_ready(store, *, limit=25, role_name=None, writer_roles=None) -> dict:
    """Filter before paging in open-item order. The signature covers the full
    eligible set and wait evidence, even when only one row is requested.
    Unknown blocked waits make coverage incomplete without hiding known rows.
    """
    if role_name is not None:
        identifier(role_name)
    # Ask the adapter before locking; recheck the hints against current rows.
    hints = store._ci_unreachable_hints(role_name=role_name)
    with lock(store.root / "locks" / "records.lock"):
        if writer_roles is None and store.writer_roles_lookup is not None:
            writer_roles = store.writer_roles_lookup()
        selection = ReadySelection(store, role_name=role_name, writer_roles=writer_roles,
                                   ci_unreachable=hints)
        return page(store, cursor=None, limit=limit, readonly=False,
                    selection=selection)


def page_order(store, *, limit=25) -> tuple[dict, str]:
    """Return the normal open page and an order-only full-inventory fingerprint.

    The same locked scan folds bounded scopes into constant-size, order-independent
    evidence. No page or ready-set signature is changed, and no bodies or history
    are retained.
    """
    with lock(store.root / "locks" / "records.lock"):
        return page(store, cursor=None, limit=limit, readonly=False, order_fingerprint=True)


def page(store, *, cursor, limit, readonly: bool,
         selection=None, order_fingerprint: bool = False):
    """Scan once under the caller's records lock or a read-only view.

    A selection projects rows before heap admission and finishes the
    full-scan summary. Only envelopes retaining `cursor` use open rows
    for pagination.
    """
    key = cursor_key(cursor)
    work_bounds.validate_page_limit(limit)
    active = store._active_rows(locked=not readonly)
    selected = []
    total = 0
    project = work_rows.open_row if selection is None else selection.project
    eligible = 0
    order_sum = 0
    for entry in active:
        item, since, view = store._project(entry)
        if order_fingerprint:
            leaf = canonical(["work-order-scope-v1", item["id"], item.get("scope")])
            order_sum = (order_sum + int(digest(leaf), 16)) % (1 << 256)
        projected = project(item, view)
        if projected is None:
            continue
        total += 1
        sort_key, row = projected
        if key is not None and sort_key <= key:
            continue
        eligible += 1
        candidate = (_ReverseKey(sort_key), sort_key, row)
        if len(selected) < limit:
            heapq.heappush(selected, candidate)
        elif sort_key < selected[0][1]:
            heapq.heapreplace(selected, candidate)
    rows = [entry[2] for entry in sorted(selected, key=lambda value: value[1])]
    overflow_count = max(0, eligible - len(rows))
    more = overflow_count > 0
    result = {"items": rows, "total": total, "cursor": cursor,
              "overflow_count": overflow_count, "truncated": more}
    if selection is not None:
        result = selection.finish(result)
    if "cursor" in result:
        result["next_cursor"] = cursor_token(rows[-1]) if more and rows else None
    if len(canonical(result)) > work_bounds.MAX_PAGE_BYTES:
        raise LimitExceeded("Work-item page exceeds byte bound")
    if order_fingerprint:
        return result, digest(canonical(["work-order-inventory-v1", total, f"{order_sum:064x}"]))
    return result


def ready_work_event_signature(store, queue_name: str) -> str | None:
    """Fingerprint the host history head and bounded content-addressed snapshot ID."""
    try:
        from mizu.kernel.queues import QueueStore
        head = QueueStore(store.root, store.queues)._head(queue_name)
        snapshot_id = store.snapshots.current_id()
        if type(head) is not int or head < 0:
            return None
        return digest(canonical(["ready-work-event-cursor-v3", queue_name, head, snapshot_id]))
    except Exception:
        return None


def ready_work_event_changed(store, record, role_name: str, queue_name: str) -> bool:
    """Compare opening cursors only; the prompt page establishes readiness."""
    current = ready_work_event_signature(store, queue_name)
    if current is None:
        return False
    if not isinstance(record, dict):
        return False
    progress = record.get("progress")
    if progress is None:
        return True
    try:
        previous = validate_progress(progress, writer=False)
    except Exception:
        return False
    return previous["role"] != role_name or previous["ready_work_event_signature"] != current


# Saturating display bound, not an admission/aging policy.
MAX_READY_WORK_AGE_SECONDS = 2 ** 31 - 1


def _ready_work_age(updated_at, current_time):
    """Idle seconds since the latest ledger transition; unknown stays unknown."""
    try:
        timestamp = dt.datetime.fromisoformat(updated_at)
        if timestamp.tzinfo is None:
            return None
        age = current_time - timestamp.timestamp()
        if age != age or age in (float("inf"), float("-inf")):
            return None
        return int(min(MAX_READY_WORK_AGE_SECONDS, max(0, age)))
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def ready_work_projection(page: dict) -> dict:
    """Display one captured ready page without recording delivery.

    The projection carries the bounded ``unknown_blocked`` count,
    ``coverage_complete`` and the role's held-pending fact from the ready scan,
    so an incomplete scan never reads as an exhaustive zero and a held item
    with a pending wait is explained without changing readiness authority.
    """
    if type(page.get("unknown_blocked")) is not int or page["unknown_blocked"] < 0:
        raise Denied("Invalid ready-work unknown count")
    if type(page.get("coverage_complete")) is not bool:
        raise Denied("Invalid ready-work coverage")
    if type(page.get("held_pending_waits")) is not int or page["held_pending_waits"] < 0:
        raise Denied("Invalid ready-work held_pending_waits")
    current_time = time.time()
    return {"items": [{**{key: row[key] for key in
                        ("id", "title", "status", "updated_at",
                         "doing_since", "doing_age_seconds")},
                       "age_seconds": _ready_work_age(row["updated_at"], current_time),
                       **({key: row[key] for key in ("rev", "holder", "wait_resolution")}
                          if "wait_resolution" in row else {}),
                       **({"wait": row["wait"], "wait_liveness": row["wait_liveness"],
                           "wait_satisfied": row["wait_liveness"]["state"] == "due"}
                          if "wait" in row and "wait_liveness" in row else {})}
                      for row in page["items"]],
            **{key: page[key] for key in ("total", "overflow_count", "truncated",
                                         "coverage_complete", "unknown_blocked",
                                         "held_pending_waits")}}


_BLOCKED_STATES = ("absent", "pending", "due", "impossible",
                   "receipt_bound", "terminal", "unknown")


class BlockedSelection:
    def __init__(self, store, *, writer_roles=None):
        self.store = store
        self.writer_roles = writer_roles
        self.snapshot = waits.current_snapshot_once(store)
        self.counts = {state: 0 for state in _BLOCKED_STATES}

    def project(self, item, view):
        if item["status"] != "blocked":
            return None
        state = waits.liveness(self.store, item.get("wait"), self.snapshot, item=item,
                               writer_roles=self.writer_roles)
        self.counts[state["state"]] += 1
        key, row = work_rows.open_row(item, view)
        pending = state["state"] in ("pending", "receipt_bound")
        return (pending, *key), {"id": row["id"], "rev": row["rev"], "holder": row["holder"], **state}

    def finish(self, result):
        complete = self.counts["unknown"] == 0
        diagnostic = {key: result[key] for key in ("items", "overflow_count", "truncated")}
        return {**diagnostic, "total": result["total"] if complete else None,
                "counts": self.counts if complete else None, "coverage_complete": complete,
                "diagnostic": None if complete else "incomplete"}


def blocked_liveness(store, *, limit=25, writer_roles=None) -> dict:
    """Bounded diagnostic only; unknown inventory never becomes a zero.

    Uses the open-page row/byte limits and read-only scan (no lock,
    recovery or writes). Counts cover the full seeded scan, even when
    rows truncate. Problem/actionable rows precede pending/receipt-bound rows,
    with ledger order within each group. Optional configured writer names
    annotate the ``self_resolvable`` witness on still-blocked rows without
    changing their liveness states, status, wait diagnostics or ordering.
    Unknown observations invalidate counts/total; malformed or unsafe
    inventory invalidates the whole view.
    The ledger, not this live projection, remains authoritative.
    """
    work_bounds.validate_page_limit(limit)
    try:
        selection = BlockedSelection(store, writer_roles=writer_roles)
        return page(store, cursor=None, limit=limit, readonly=True, selection=selection)
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, AttributeError):
        return {"items": [], "total": None, "counts": None, "overflow_count": None,
                "truncated": None,
                "coverage_complete": False, "diagnostic": "unreadable"}


def queue_blocked_liveness(store, *, limit=25, writer_roles=None) -> dict:
    """Blocked diagnostic replayed from the declared work queue.

    Same bounded page, ordering, counts and summary semantics as
    ``blocked_liveness``, but item state comes from the queue's validated
    current views. An undeclared work queue keeps the native page and marks
    the fallback; any bounded replay failure invalidates the whole view.
    """
    if "work" not in getattr(store, "queues", {}):
        return {**blocked_liveness(store, limit=limit, writer_roles=writer_roles),
                "diagnostic": "queue_undeclared"}
    from mizu.kernel.queue_query import query_queue
    from mizu.kernel.queues import QueueStore
    from . import work_records, work_view

    try:
        work_bounds.validate_page_limit(limit)
        schema = work_records.schema_of(store.queues)
        queue = QueueStore(store.root, store.queues)
        actor = "host"

        def queue_query(request):
            return query_queue(queue, request["queue"], actor,
                               query=request["query"], cursor=request.get("cursor"))

        def message_lookup(key):
            return queue.message(key, actor, no_recovery=True)

        messages = work_view.read_global_messages(queue_query, work_view.MAX_PAGES)
        views = work_view.project(messages, schema,
                                  snapshot_lookup=store.snapshots.binding,
                                  message_lookup=message_lookup, queue_query=queue_query)
        last_at = {}
        for message in messages:
            body = message.get("body")
            if isinstance(body, dict) and isinstance(body.get("item"), str):
                last_at[body["item"]] = message.get("at")
        counts = {state: 0 for state in _BLOCKED_STATES}
        selected = []
        total = 0
        for view in views:
            if view.get("status") != "blocked":
                continue
            holder = view.get("holder")
            if isinstance(holder, str) and holder.startswith("role:"):
                holder = holder[5:]
            item = {**view, "id": view["item"], "holder": holder,
                    "updated_at": last_at.get(view["item"]) or view.get("created_at")}
            state = waits.liveness(store, view.get("wait"),
                                   waits.current_snapshot_once(store), item=item,
                                   writer_roles=writer_roles)
            counts[state["state"]] += 1
            total += 1
            key = (state["state"] in ("pending", "receipt_bound"),
                   lifecycle.OPEN_STATUS_ORDER["blocked"],
                   work_rows.timestamp_order(item["created_at"]),
                   int(item["id"][3:], 16))
            row = {"id": item["id"], "rev": item["rev"], "holder": holder, **state,
                   **waits.blocked_age(view.get("blocked_since"))}
            candidate = (_ReverseKey(key), key, row)
            if len(selected) < limit:
                heapq.heappush(selected, candidate)
            elif key < selected[0][1]:
                heapq.heapreplace(selected, candidate)
        rows = [entry[2] for entry in sorted(selected, key=lambda value: value[1])]
        overflow = max(0, total - len(rows))
        complete = counts["unknown"] == 0
        result = {"items": rows, "overflow_count": overflow, "truncated": overflow > 0,
                  "total": total if complete else None,
                  "counts": counts if complete else None,
                  "coverage_complete": complete,
                  "diagnostic": None if complete else "incomplete"}
        if len(canonical(result)) > work_bounds.MAX_PAGE_BYTES:
            raise LimitExceeded("Work-item page exceeds byte bound")
        return result
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, AttributeError,
            work_records.ConversionError):
        return {"items": [], "total": None, "counts": None, "overflow_count": None,
                "truncated": None, "coverage_complete": False,
                "diagnostic": "unreadable"}


def _has_ready_work(project, role=None) -> bool:
    try:
        if role is not None and "work_items_transition" not in role.capabilities:
            return False
        options = {"role_name": role.name} if role is not None else {}
        return bool(page_ready(project.work_items, limit=1, **options)["items"])
    except Exception:
        return False


def _writer_wait_liveness(project, role, *, releases=()) -> bool | None:
    """Return parked-writer external liveness from checks and pending waits.

    True for live external evidence, False when none remains, None when
    unknown. Pending holder-only rows are actionable, not external sources.
    CI request evidence is read by exact publication/SHA through its bounded
    index, using configured limits; this probe never scans the global request
    listing or infers remote completion. The blocked diagnostic itself is
    read through ``blocked_liveness``, which evaluates each row with
    ``waits.liveness`` and so may query ``ci_reachable`` for pinned CI
    revisions via ``ci_waits.unreachable``. Incomplete inventories can prove
    positive liveness, never absence.
    """
    try:
        from mizu import ci_waits
        from mizu.ci_requests import CiRequests, MAX_EXACT_REQUEST_IDS
        from mizu.config import wait_writer_roles

        unknown = False
        if "check_job" in role.capabilities:
            from mizu.acceptance import discover
            jobs, invalid = discover(project)
            if any(job["role"] == role.name and job["id"] not in releases
                   and job["status"] in ("queued", "running") for job in jobs.values()):
                return True
            unknown = bool(invalid)
        store = project.work_items
        writers = wait_writer_roles(project.config, project.roles)
        status = blocked_liveness(
            store, limit=project.config.limits.work_items_prompt, writer_roles=writers)
        blocked = status if isinstance(status, dict) else None
        if not isinstance(blocked, dict) or not isinstance(blocked.get("items"), list):
            return None
        page_complete = (blocked.get("coverage_complete") is True
                         and blocked.get("truncated") is False
                         and blocked.get("diagnostic") is None)
        unknown |= not page_complete
        request_store = None
        request_states = {}
        for row in blocked["items"]:
            if row.get("holder") != role.name:
                continue
            kind = row.get("wait_kind")
            if row.get("state") == "unknown":
                unknown = True
                continue
            if row.get("state") == "pending" and row.get("self_resolvable"):
                continue
            if kind in ("ci", "publication_ci"):
                if row.get("state") not in ("pending", "receipt_bound"):
                    continue
                item = store.get(row["id"])
                if (item["rev"] != row["rev"] or item["status"] != "blocked"
                        or item["holder"] != role.name or item["wait"]["kind"] != kind):
                    unknown = True
                    continue
                if ci_waits.terminal_evidence(store, item) is not None:
                    continue
                wait = ci_waits._resolved(store, item["wait"])
                if wait is None:
                    unknown = True
                    continue
                request_key = (wait["publication_id"], wait["sha"])
                if request_key not in request_states:
                    if request_store is None:
                        request_store = CiRequests(project.root, project.config.ci_requests)
                    request_states[request_key] = request_store.exact_request_state(*request_key)
                request_state = request_states[request_key]
                request_ids = (request_state.get("request_ids")
                               if isinstance(request_state, dict) else None)
                valid_request_state = (
                    isinstance(request_state, dict)
                    and set(request_state) == {"state", "request_ids", "truncated"}
                    and request_state.get("state") in {
                        "not_requested", "not_dispatched", "unresolved", "resolved", "unknown"}
                    and isinstance(request_ids, list)
                    and len(request_ids) <= MAX_EXACT_REQUEST_IDS
                    and len(set(request_ids)) == len(request_ids)
                    and type(request_state.get("truncated")) is bool
                    and all(isinstance(identity, str) and DIGEST.fullmatch(identity)
                            for identity in request_ids))
                if (valid_request_state and request_state["state"] in ("unresolved", "resolved")
                        and request_ids):
                    return True
                # No local request or a non-spend/uncertain request is not proof
                # of remote inactivity; keep liveness unknown, never false.
                unknown = True
                continue
            if row.get("state") in ("pending", "receipt_bound"):
                return True
        return None if unknown else False
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
        return None
