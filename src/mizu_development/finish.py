"""Writer finish observations, progress facts and idle diagnostic.

Owns every work-specific finish observation with the progress codec:
the ready-work existence fact, the ready-set and event-cursor signatures, the bounded
finish inventory and the parked held-fact count. Only the current schemas
are written and read: schema 12 observer cursors and schema 8 writer seals,
with distinct opening and finish observations.
"""
from __future__ import annotations

import datetime as dt

from mizu import held_fact_events
from mizu.config import recorded_finish_effects
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import canonical, digest

from . import open_pages
from .work_bounds import MAX_PAGE_ROWS
from .work_queue_store import QueueWorkStore
from .progress import (PROGRESS_SIGNALS, ObsoleteProgressRecord,
                       validate_progress, validate_ready_inventory)


#: Progress records keep their ``obligations_digest`` field: the digest of an
#: empty identity list, constant since records stopped carrying obligations.
_NO_OBLIGATIONS_DIGEST = digest(canonical([]))


def progress_record(snapshot: dict, role_name: str, selected: tuple[str, ...],
                    signals: dict[str, bool], outcome: str, *,
                    ready_work: bool | None,
                    ready_work_signature: str | None,
                    ready_inventory: dict | None,
                    ready_work_event_signature: str | None = None,
                    parked_with_undelivered_facts: int | None = None) -> dict:
    """Build compact unit evidence and its bounded consecutive no-progress count.

    Every finish outcome with no selected progress signal and unchanged input
    advances the streak; progress or a genuine input change restarts it. The
    outcome never decides whether input changed.

    Observers carry opening ready-page and event-cursor baselines; writers
    supply an inventory (possibly unknown) and a pending count (null when unreadable).
    """
    writer = ready_inventory is not None
    signals = {name: bool(signals.get(name, False)) for name in PROGRESS_SIGNALS}
    has_progress = any(signals.get(name, False) for name in selected)
    previous = snapshot.get("progress")
    previous_count = 0
    if "progress" in snapshot:
        validate_progress(previous, writer=writer)
        if (previous["role"] == role_name and set(previous["selected"]) == set(selected)
                and previous["obligations_digest"] == _NO_OBLIGATIONS_DIGEST
                and all(previous["signals"].get(k) == v for k, v in signals.items())
                and previous["ready_work"] == ready_work
                and previous["ready_work_signature"] == ready_work_signature):
            previous_count = previous["no_progress_count"]
    # 101 is one above the largest allowed continuation policy and is
    # sufficient to preserve the parked disposition without unbounded growth.
    count = 0 if has_progress else min(101, previous_count + 1)
    record = {"schema": 8 if writer else 12,
              "signals": signals,
              "selected": list(selected), "role": role_name,
              "has_progress": has_progress, "no_progress_count": count,
              "obligations_digest": _NO_OBLIGATIONS_DIGEST,
              "recorded_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds"),
              "ready_work": ready_work,
              "ready_work_signature": ready_work_signature}
    if writer:
        record.update(ready_inventory=ready_inventory,
                      parked_with_undelivered_facts=parked_with_undelivered_facts)
    else:
        record["ready_work_event_signature"] = ready_work_event_signature
    return validate_progress(record)


def finish_facts(context) -> dict:
    """Observers retain the opening baseline; writers prefer even an unknown seal."""
    signature = getattr(context, "ready_work_signature", None)
    if context.role.workspace != "write":
        return dict(ready_work=None, ready_work_signature=signature, ready_inventory=None,
                    ready_work_event_signature=getattr(context, "ready_work_event_signature", None))
    ready = getattr(context, "finish_ready_work", None)
    if not getattr(context, "_finish_ready_recorded", False):
        # Only a writer without a full seal observation needs the fallback probe.
        try:
            ready = bool(open_pages.page_ready(
                QueueWorkStore(context.project), limit=1, role_name=context.role.name)["items"])
        except (Denied, OSError):
            pass
    return dict(ready_work=ready, ready_work_signature=signature,
                ready_inventory=getattr(context, "finish_ready_inventory", {"status": "unknown"}),
                parked_with_undelivered_facts=getattr(context, "parked_with_undelivered_facts", None))


def record_held_facts(context, role, roles):
    """Start with unknown inventory and count facts pending for this author."""
    context.finish_ready_work = None
    context.finish_ready_inventory = {"status": "unknown"}
    context._finish_ready_recorded = True
    subscribed_held = (bool(getattr(role, "held_fact_wake", True))
                       and "held_fact" in (getattr(role, "event_wakes", ()) or ()))
    context.parked_with_undelivered_facts = held_fact_events.pending_count(
        context.project, context.role.name, roles=tuple(roles), subscribed=subscribed_held)


def record_ready_inventory(context):
    """Only a complete bounded page can replace the unknown observation."""
    try:
        page = open_pages.page_ready(
            QueueWorkStore(context.project), role_name=context.role.name, limit=MAX_PAGE_ROWS)
        if (not isinstance(page, dict) or page.get("truncated") is not False
                or type(page.get("overflow_count")) is not int or page["overflow_count"] != 0):
            raise Denied("Ready inventory is incomplete, unknown, or exceeds the bounded page")
        inventory = validate_ready_inventory({
            "status": "observed", "total": page.get("total"), "items": page.get("items"),
            "signature": page.get("signature"),
            "coverage_complete": page.get("coverage_complete"),
            "unknown_blocked": page.get("unknown_blocked")})
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
            AttributeError, RecursionError):
        return
    context.finish_ready_inventory = inventory
    context.finish_ready_work = bool(inventory["total"])
    if not context.finish_ready_work:
        # Anchor the next event probe to the validated finish-time empty
        # set, not the opening set whose removals were handled by this run.
        context.ready_work_signature = inventory["signature"]


def idle_with_open_work(snapshot: dict) -> dict:
    """Project the recorded idle-with-open-work diagnostic from durable facts.

    Only writer seals qualify. Never consult the live ledger or expose rows.
    """
    snapshot_id = snapshot.get("id") if isinstance(snapshot, dict) else None
    outcome = snapshot.get("outcome") if isinstance(snapshot, dict) else None
    progress = snapshot.get("progress") if isinstance(snapshot, dict) else None
    if not isinstance(snapshot_id, str):
        snapshot_id = None
    if not isinstance(outcome, str):
        outcome = None

    def result(reason, role=None, has_progress=None, ready_work=None):
        return {"active": reason == "no_progress_with_ready_work", "reason": reason,
                "snapshot": snapshot_id, "outcome": outcome,
                "role": role, "has_progress": has_progress,
                "ready_work": ready_work}

    if progress is None:
        return result("missing_progress_record")
    if not isinstance(progress, dict):
        return result("invalid_progress_record")
    try:
        validate_progress(progress, writer=True)
    except Denied as exc:
        reason = ("obsolete_progress_record" if isinstance(exc, ObsoleteProgressRecord)
                  else "invalid_progress_record")
        role = progress.get("role")
        return result(reason, role if isinstance(role, str) else None)

    role, has_progress = progress["role"], progress["has_progress"]
    ready_work = progress["ready_work"]
    try:
        effects = recorded_finish_effects(snapshot)
    except Denied:
        return result("invalid_finish_effects", role, has_progress, ready_work)
    if not effects["idle"]:
        return result("outcome_not_applicable", role, has_progress, ready_work)
    if has_progress:
        return result("has_progress", role, has_progress, ready_work)
    if ready_work is None:
        return result("unreadable_work_state", role, has_progress, None)
    if not ready_work:
        return result("no_ready_work", role, has_progress, False)
    return result("no_progress_with_ready_work", role, has_progress, True)
