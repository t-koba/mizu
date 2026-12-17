"""Ready and blocked projections, ready-set probes and parked-writer liveness."""
from __future__ import annotations

import contextlib
import datetime as dt
import time

from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import DIGEST, canonical, digest, identifier, lock

from . import ready_index, waits, work_rows
from .progress import validate_progress


class ReadySelection:
    def __init__(self, store, *, role_name=None, writer_roles=None, ci_unreachable=None):
        self.store = store
        self.role = role_name
        self.writer_roles = writer_roles
        self.ci_unreachable = ci_unreachable
        self.snapshot = waits.current_snapshot_once(store)
        self.unknown_blocked = self.held_pending_waits = self.ready_sum = 0

    def project(self, item, view=None):
        """Observe eligibility and evidence; only display callers supply a view."""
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
            if not self._eligible(blocked, state["state"], state.get("self_resolvable"), 1):
                return None

        self.ready_sum = (self.ready_sum + ready_index.leaf(item, state)) % ready_index.MOD
        return True if view is None else work_rows.open_row(item, view, wait_liveness=state)

    def _eligible(self, blocked, kind, self_resolvable, count):
        if blocked:
            if kind == "unknown":
                self.unknown_blocked += count
            return kind in ("due", "impossible", "absent", "terminal") or (
                kind == "pending" and self_resolvable)
        if kind in ("pending", "unknown", "receipt_bound"):
            self.held_pending_waits += count
            return False
        return True

    def _aggregates(self, db):
        yield from ready_index.static(db, self.role)
        for status, holder, kind, baseline, count, amount in ready_index.published(
                db, self.role, self.snapshot):
            state, sole = "unknown", None
            if kind != "invalid":
                state, _, sole = waits.published_witness(
                    self.store, kind, baseline, self.snapshot(), holder, self.writer_roles)
            if self._eligible(status == "blocked", state, sole, count):
                yield count, amount

    def admission(self, db, *, max_dynamic=None):
        dynamic_rows = None
        if max_dynamic is not None:
            dynamic_rows = list(ready_index.dynamic(
                db, self.role, limit=max_dynamic + 1))
            # Overflow is unknown. Check it before published-wait aggregation
            # can open the current snapshot manifest; the fallback owns its
            # separate bounded publication-pointer cursor.
            if len(dynamic_rows) > max_dynamic:
                return None
        total = 0
        for count, amount in self._aggregates(db):
            total += count
            self.ready_sum = (self.ready_sum + amount) % ready_index.MOD
        rows = (ready_index.dynamic(db, self.role) if dynamic_rows is None else dynamic_rows)
        for row in rows:
            item, _ = self.store._decode(*row)
            if self.project(item):
                total += 1
        return self.finish({"total": total})

    def finish(self, result):
        signature = digest(canonical(["ready-set-v1", result["total"], f"{self.ready_sum:064x}"]))
        return {**result, "signature": signature, "unknown_blocked": self.unknown_blocked,
                "held_pending_waits": self.held_pending_waits,
                "coverage_complete": self.unknown_blocked == 0}


@contextlib.contextmanager
def _ready_selection(store, role_name, writer_roles):
    if role_name is not None:
        identifier(role_name)
    # Ask the adapter before locking; recheck the hints against current rows.
    hints = store._ci_unreachable_hints(role_name=role_name)
    with lock(store.root / "locks" / "records.lock"):
        if writer_roles is None and store.writer_roles_lookup is not None:
            writer_roles = store.writer_roles_lookup()
        yield ReadySelection(store, role_name=role_name, writer_roles=writer_roles,
                             ci_unreachable=hints)


def page_ready(store, *, limit=25, role_name=None, writer_roles=None) -> dict:
    """Filter before paging in open-item order. The signature covers the full
    eligible set and wait evidence, even when only one row is requested.
    Unknown blocked waits make coverage incomplete without hiding known rows.
    """
    with _ready_selection(store, role_name, writer_roles) as selection:
        return store._page_open_impl(cursor=None, limit=limit, readonly=False,
                                     selection=selection)


def ready_admission(store, *, role_name=None, writer_roles=None, max_dynamic=None) -> dict | None:
    """Observe ready state; a dynamic-row limit returns unknown on overflow."""
    if max_dynamic is not None:
        from mizu.work_items import validate_open_limit
        validate_open_limit(max_dynamic)
    with _ready_selection(store, role_name, writer_roles) as selection:
        with store._ledger.read("items", locked=True) as db:
            return selection.admission(db, max_dynamic=max_dynamic)


def _event_signature(queue_name, head, snapshot_id):
    return digest(canonical(["ready-work-event-cursor-v3", queue_name, head, snapshot_id]))


def ready_work_event_signature(store, queue_name: str) -> str | None:
    """Fingerprint the host history head and bounded content-addressed snapshot ID."""
    try:
        from mizu.kernel.queues import QueueStore
        head = QueueStore(store.root, store.queues)._head(queue_name)
        snapshot_id = store.snapshots.current_id()
        if type(head) is not int or head < 0:
            return None
        return _event_signature(queue_name, head, snapshot_id)
    except Exception:
        return None


def ready_work_event_changed(store, record, role_name: str, queue_name: str, *, max_dynamic: int) -> bool:
    """Compare the ready set with a bounded dynamic probe, then use its event cursor.

    Static and published contributions come from the maintained index. At most
    ``max_dynamic`` other wait rows are decoded; overflow is checked before
    snapshot-dependent aggregation and is unknown, not an incomplete signature.
    Only then do the immutable history-queue head and current content-addressed
    published snapshot ID act as conservative event triggers.
    They may wake on unrelated transitions, but the role's bounded prompt page
    still establishes actionable work. Receipt-bound CI waits use their separate
    admission event rather than a duplicate scan here.
    """
    try:
        current = ready_admission(store, role_name=role_name, max_dynamic=max_dynamic)
    except Exception:
        return False
    previous = None
    try:
        progress = record.get("progress") if isinstance(record, dict) else None
        if progress is not None:
            from .progress import validate_progress
            try:
                previous = validate_progress(progress, writer=False)
            except Exception:
                previous = None
    except Exception:
        return False
    if current is not None:
        if (previous is None or previous.get("role") != role_name
                or previous.get("ready_work_signature") is None):
            return current["total"] > 0
        return current["signature"] != previous["ready_work_signature"]

    event_signature = ready_work_event_signature(store, queue_name)
    if event_signature is None:
        return False
    baseline = (previous.get("ready_work_event_signature")
                if previous is not None and previous.get("role") == role_name else None)
    # Without a trusted opening cursor, an overflow cannot prove that the
    # ready set is unchanged. Admit once so the next completion records it.
    return baseline is None or event_signature != baseline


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


class BlockedSelection:
    def __init__(self, store, *, writer_roles=None, include_open_count=False):
        self.store = store
        self.writer_roles = writer_roles
        self.include_open_count = include_open_count
        self.open_count = 0
        self.snapshot = waits.current_snapshot_once(store)
        self.counts = {state: 0 for state in ("absent", "pending", "due", "impossible",
                                              "receipt_bound", "terminal", "unknown")}

    def project(self, item, view):
        self.open_count += 1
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
        if self.include_open_count:
            diagnostic["open_count"] = self.open_count
        return {**diagnostic, "total": result["total"] if complete else None,
                "counts": self.counts if complete else None, "coverage_complete": complete,
                "diagnostic": None if complete else "incomplete"}


def _ready_page(project, role, work_items=None, *, admission=False):
    if role is not None and "work_items_transition" not in role.capabilities:
        return None
    store = project.work_items if work_items is None else work_items
    options = {"role_name": role.name} if role is not None else {}
    return ready_admission(store, **options) if admission else page_ready(store, limit=1, **options)


def _has_ready_work(project, role=None) -> bool:
    """Presence needs only items, not a ready-set signature."""
    try:
        page = _ready_page(project, role)
        return page is not None and bool(page["items"])
    except Exception:
        return False


def _ready_work_observation(project, record, role=None, *, work_items=None) -> tuple[bool, bool]:
    """Return ready-set change and presence.

    Current store/read or malformed progress errors close both facts.
    The full signature is an observation only. Newly resolved waits wake
    through their durable native queue notice, never through this probe.
    An aggregate ready-set change neither authorizes nor renews the wake.
    """
    try:
        previous = record.get("progress")
        if previous is not None:
            validate_progress(previous, writer=None if role is None else role.workspace == "write")
        page = _ready_page(project, role, work_items, admission=True)
        if page is None:
            return False, False
        signature = page.get("signature")
        total = page.get("total")
        if (not isinstance(signature, str) or not DIGEST.fullmatch(signature)
                or type(total) is not int or total < 0):
            return False, False
        present = total > 0
        if (previous is None or previous.get("ready_work_signature") is None
                or role is not None and previous["role"] != role.name):
            changed = present
        else:
            changed = signature != previous["ready_work_signature"]
        return changed, present
    except Exception:
        return False, False


def _writer_wait_liveness(project, role, *, releases=()) -> bool | None:
    """Return parked-writer external liveness from checks and pending waits.

    True for live external evidence, False when none remains, None when
    unknown. Pending holder-only rows are actionable, not external sources.
    CI request evidence is read by exact publication/SHA through its bounded
    index, using configured limits; this probe never scans the global request
    listing or infers remote completion. The blocked diagnostic itself is
    read through ``open_state_readonly``, which evaluates each row with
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
        status = store.open_state_readonly(
            limit=project.config.limits.work_items_prompt, writer_roles=writers)
        blocked = status.get("blocked_work") if isinstance(status, dict) else None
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
