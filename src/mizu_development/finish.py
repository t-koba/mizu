"""Writer finish observations, progress facts and idle diagnostic.

Owns every work-specific finish observation with the progress codec:
the ready-work existence fact, the ready-set and event-cursor signatures, the bounded
finish inventory and the parked author notice count. Only the current schemas
are written and read, with distinct opening and finish observations.
"""
from __future__ import annotations

import datetime as dt
import sys
from functools import cached_property

from mizu_development import author_notices
from mizu.config import recorded_finish_effects, role_progress_signals
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import canonical, digest
from mizu.wake_evidence import (OBSERVED_CURSOR_SCHEMA, _operator_woke, _role_cursor,
                                _wake_generation_digest, observed)

from . import finish_protocol, open_pages
from .driver_config import WORK_CAPABILITIES
from .work_bounds import MAX_PAGE_ROWS
from .work_queue_store import QueueWorkStore
from .progress import (PROGRESS_SIGNALS, ObsoleteProgressRecord,
                       bare_wait_policy, handoff_step, manages_work, parking_role, progress_self_admits,
                       validate_progress, validate_ready_inventory)


#: Progress records keep their ``obligations_digest`` field: the digest of an
#: empty identity list, constant since records stopped carrying obligations.
_NO_OBLIGATIONS_DIGEST = digest(canonical([]))


def progress_record(snapshot: dict, role_name: str, selected: tuple[str, ...],
                    signals: dict[str, bool], *,
                    ready_work: bool | None,
                    ready_work_signature: str | None,
                    ready_inventory: dict | None,
                    ready_work_event_signature: str | None = None,
                    parked_with_undelivered_facts: int | None = None) -> dict:
    """Build compact unit evidence and its bounded consecutive no-progress count.

    Only selected signals can qualify as progress. Carry the streak for the
    same role, policy and ready work regardless of unselected activity.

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


def valid_parent(project, parent) -> bool:
    """The handoff needs a retained, integrity-checked parent, never implicit head."""
    if not parent:
        return False
    try:
        project.snapshots.get(parent)
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError,
            KeyError, AttributeError, RecursionError):
        return False
    return True


def committed_handoff(project, role):
    """A committed successor preempts ordinary demand only for its writer."""
    from mizu.pending_units import ready
    return ready(project.snapshots, role.name) if role.workspace == "write" else None


def bind_handoff(project, role, expected):
    """Interpret only the source seal of an admitted, still-current root."""
    from mizu.pending_units import bind
    bound = bind(project.snapshots, expected, role.name)
    if bound is None:
        return None
    row, seal = bound
    return {**row, "next_step": handoff_step(role, seal)}


def writer_next_task(project, snapshot, role):
    """Only the author's pinned effect and typed step count, never progress or prose."""
    if "next_step" not in snapshot:
        return None
    try:
        step = handoff_step(role, snapshot)
    except Denied:
        return None
    parent = snapshot.get("parent")
    if parent != snapshot.get("id") and valid_parent(project, parent):
        return step
    return None


class WakeBase:
    """One admission sample. Only publishers consume publication-wide signals."""

    def __init__(self, project, role, snapshot=None):
        self.project = project
        self.role = role
        self.observer = role.workspace != "write"
        if snapshot is not None:
            self.snapshot = snapshot

    @cached_property
    def snapshot(self):
        return self.project.snapshots.get()

    @cached_property
    def cursor(self):
        return _role_cursor(self.project, self.role.name)

    @cached_property
    def code_observed(self):
        return observed(self.project, self.role.name, self.cursor, self.snapshot,
                        require_receipt="review_verdict" in self.role.capabilities)

    @property
    def record(self):
        return self.cursor if self.observer else self.snapshot

    def operator_woke(self, control):
        return _operator_woke(control, self.record, observer=self.observer)

    def goal_changed(self):
        return not self.observer and digest(self.project.goal.encode()) != self.snapshot["goal_digest"]

    def wait_deadline(self, effects=None):
        """Only the sealing role may resume its own pinned wait."""
        record = self.record
        if self.observer and "wake_at" not in record:
            return None
        if effects is None:
            effects = recorded_finish_effects(record)
        at = record.get("wake_at")
        if not effects["waiting"] or type(at) not in (int, float) or not abs(at) <= sys.float_info.max:
            return None
        if self.observer:
            try:
                owner = validate_progress(record.get("progress"), writer=False)["role"]
            except Denied:
                return None
        else:
            owner = record.get("author")
        return at if owner == self.role.name else None

    def self_admission(self, config, current_time=None, *, deadlines=None):
        if not self.observer:
            return writer_next_task(self.project, self.snapshot, self.role), False
        return None, progress_self_admits(self.cursor, config, self.role.name, current_time, deadlines=deadlines)

    def bind_opening(self, context):
        # Only delivered facts and operator wakes count as input. Expiring
        # our own timer must not reset the no-progress streak.
        context.role_cursor = self.record
        context.progress_input = (bool(context.failure_events or context.wait_events)
                                  or self.operator_woke({"wake_generation": context.wake_generation}))

    def prepare_completion(self, context, publication, effects, deadline):
        """Prepare result snapshot, observed cursor and post-commit notification together."""
        from . import reviews

        finished = context.finished
        source = publication or context.snapshot
        if "review" in finished and (publication is not None or finished.get("wait_for_check")):
            raise Denied("A unit cannot independently review while publishing or waiting for a check")
        if finished.get("wait_for_check"):
            return source, None, None
        cursor = {"schema": OBSERVED_CURSOR_SCHEMA,
                  "snapshot": source["id"], "code_digest": source["code_digest"]}
        if not self.observer:
            return source, cursor, None
        if deadline is not None:
            cursor["wake_at"] = deadline
        state = digest(finished.get("state", "").encode())
        previous = (self.cursor["state_digest"] if "state_digest" in self.cursor
                    else digest(self.snapshot["state"].encode()))
        progress = _progress(context, self.cursor, code=False, state=state != previous,
            ready_work=None, ready_inventory=None,
            ready_work_event_signature=getattr(context, "ready_work_event_signature", None))
        cursor.update(wake_generation_digest=_wake_generation_digest(context.wake_generation),
                      state_digest=state, outcome=finished["outcome"], finish_effects=effects,
                      progress=progress)
        receipt, notify = reviews.record(context, finished, deadline)
        if receipt is not None:
            cursor.update(review_receipt=receipt["id"], review=receipt["review"])
        return receipt or source, cursor, notify


def _progress(context, previous, *, code, state, **facts):
    signals = {"tool": context.progress_tool, "code": code, "state": state,
               "message": context.progress_message, "input": context.progress_input}
    selected = tuple(role_progress_signals(context.config, context.role))
    return progress_record(previous, context.role.name, selected, signals,
                           ready_work_signature=getattr(context, "ready_work_signature", None), **facts)


def writer_progress(context, finished, captured):
    """Compare the final capture to the input publication, preferring even an unknown seal."""
    ready = getattr(context, "finish_ready_work", None)
    if not getattr(context, "_finish_ready_recorded", False):
        # Only a writer without a full seal observation needs the fallback probe.
        try:
            ready = bool(open_pages.page_ready(
                QueueWorkStore(context.project), limit=1, role_name=context.role.name)["items"])
        except (Denied, OSError):
            pass
    previous = context.snapshot
    return _progress(context, previous, code=captured["code_digest"] != previous["code_digest"],
                     state=finished["state"] != previous["state"], ready_work=ready,
                     ready_inventory=getattr(context, "finish_ready_inventory", {"status": "unknown"}),
                     parked_with_undelivered_facts=getattr(context, "parked_with_undelivered_facts", None))


def resolve_parking(context, finished) -> int:
    """Record publisher facts before normalizing the requested wait duration."""
    limits = context.config.limits
    check = "wait_for_check" in finished
    requested = finished.get("wait_seconds", limits.default_wait_seconds if check else 0)
    wait = min(requested, limits.maximum_wait_seconds)
    if context.role.workspace == "write":
        _publisher_facts(context, finished)
    if (finished["finish_effects"]["waiting"] and wait > limits.default_wait_seconds
            and not check and not finished.get("ack_events")
            and manages_work(parking_role(context.config, context.role))):
        from mizu.run_health import finish_only_activity
        if finish_only_activity(context.activity_summary()):
            return limits.default_wait_seconds
    return wait


def _publisher_facts(context, finished):
    # Preserve observation order: author notices, handoff parent, ready page.
    context.finish_ready_work = None
    context.finish_ready_inventory = {"status": "unknown"}
    context._finish_ready_recorded = True
    context.parked_with_undelivered_facts = author_notices.pending_count(context.project, context.role.name)

    effects = finished["finish_effects"]
    if "next_step" in finished and effects["continuation"]:
        if not valid_parent(context.project, context.snapshot.get("id")):
            raise Denied(finish_protocol.handoff_refusal(context, "published parent snapshot is missing or malformed"))
    _record_ready_inventory(context)
    if effects["waiting"]:
        _record_parking_facts(context, finished)


def _record_ready_inventory(context):
    """Only a complete bounded page can replace the unknown observation."""
    owner = parking_role(getattr(context, "config", None), context.role)
    if owner is None or WORK_CAPABILITIES.isdisjoint(getattr(owner, "capabilities", ())):
        # A writer configured without work grants cannot act on ready work;
        # record the inventory as unobserved rather than scanning for it.
        return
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


def _bare_wait_work_denial(context, policy):
    """Apply bare-wait policy only to a complete canonical ready inventory."""
    inventory = context.finish_ready_inventory
    if inventory["status"] != "observed":
        return ("Bare writer wait refused because role-ready work inventory is unknown or "
                "incomplete; continue or resolve the work-item read before parking")
    total, items = inventory["total"], inventory["items"]
    if any(not isinstance(item.get("id"), str)
           or item.get("holder") not in (None, context.role.name) for item in items):
        return "Bare writer wait refused because role-ready work inventory is malformed"
    if not total or policy == "allow":
        return None
    role_name = context.role.name
    held = sum(item.get("holder") == role_name for item in items)
    unheld = total - held
    first = ", ".join(item["id"] for item in items[:3])
    suffix = f" (+{total - 3} more)" if total > 3 else ""
    return (f"Bare writer wait refused by ready_work_bare_wait=refuse with {held} held "
            f"and {unheld} unheld ready "
            f"item(s) [{first}{suffix}]: finish with continue, or first block/defer each "
            "ready item (held: move to blocked with a concrete wait, or to done/dropped)")


def _record_parking_facts(context, finished):
    """Use the seal inventory for parking decisions without another work scan."""
    owner = parking_role(context.config, context.role)
    policy = bare_wait_policy(owner)
    if policy is not None and "wait_seconds" not in finished and "wait_for_check" not in finished:
        from . import reviews
        denial = _bare_wait_work_denial(context, policy) or reviews.bare_wait_denial(context)
        if denial:
            raise Denied(denial)
    finished["wait_liveness"] = open_pages._writer_wait_liveness(
        context.project, owner, releases=finished.get("release_checks", ()))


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
