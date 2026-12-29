"""Own bounded role-admission facts and daemon readiness: progress self-admission,
completed-change observation, receipt waits, routed events, due queue messages
and the lazy ``should_run`` evaluator.

Runtime re-exports them for their established seam.
"""
from __future__ import annotations

import datetime as dt
import time
from typing import TYPE_CHECKING

from . import (check_jobs, failure_events, queue_facts, unit_handoffs)
from . import scoped_pause as _scoped_pause
from .run_health import observed_facts
from .config import recorded_finish_effects
from .errors import Denied, LimitExceeded
from .wake_evidence import WakeSample

if TYPE_CHECKING:
    from .project import Project


def _wait_due(project, role):
    """Probe shared wait events for this role as a possible wait holder.

    Holding is a recorded fact, not a configured grant: a due wait wakes
    its holder into an opening delivery even if the holder no longer
    has permission to modify the source.
    """
    if role is None:
        return False
    source = project.config.wait_source
    return source is not None and bool(source.shared_events(project, role.name, limit=1))


def _role_event_kinds_due(project: Project, name: str, *, config=None, waits_checked=False,
                          first_only=False, current_time=None, deadlines=None) -> frozenset[str]:
    """Return only this role's due events, without probing sibling stores."""
    config = project.config if config is None else config
    role = config.roles.get(name)
    if role is None or name not in project.roles:
        return frozenset()
    kinds = set()
    try:
        if not waits_checked and (
                ("check_job" in role.capabilities and check_jobs.wake_ready(project, name))
                or _wait_due(project, role)):
            kinds.add("wait")
            if first_only:
                return frozenset(kinds)
        if failure_events.SOURCE in role.event_wakes and failure_events.for_role(
                project, config, role, time.time() if current_time is None else current_time,
                deadlines=deadlines)["events"]:
            kinds.add(failure_events.SOURCE)
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, AttributeError):
        # Unavailable evidence cannot establish a wake.
        pass
    return frozenset(kinds)


def _role_events_due(project: Project, role_name: str, *, config=None, waits_checked=False,
                     current_time=None, deadlines=None) -> bool:
    return bool(_role_event_kinds_due(project, role_name, config=config, waits_checked=waits_checked, first_only=True,
                                      current_time=current_time, deadlines=deadlines))


def _wake_rule_due(base: WakeSample, current_time: float, *,
                   event_kinds=(), deadlines=None) -> bool:
    """Whether one of the role's configured wake rules fires (never raises).

    Pending counts and the oldest pending age come from the same queue
    truth the message wake reads. An unreadable queue counts as firing,
    exactly as ``queue_facts.due`` refuses to leave its reader asleep.
    ``since_wake`` measures from the role's last finished unit (the
    observed cursor's ``finished_at``); a role that never finished has no
    baseline yet, which the evaluator treats as the first wake.
    """
    from .wake_rules import next_delay
    rules = base.role.wake_rules
    facts = _rule_facts(base, rules, current_time, event_kinds, deadlines)
    remaining = next_delay(rules, facts)
    if remaining and deadlines is not None:
        deadlines.append(current_time + remaining)
    return remaining == 0


def _rule_facts(base, rules, current_time, event_kinds, deadlines=None):
    from .wake_rules import MAX_PENDING, MAX_SECONDS, WakeFacts
    project, role = base.project, base.role
    name = role.name
    if any(rule.event == "code" for rule in rules) and not base.code_observed:
        event_kinds = {*event_kinds, "code"}
    pending_map, oldest_map = {}, {}
    thresholds = {}
    for rule in rules:
        if rule.queue is not None:
            thresholds[rule.queue] = max(thresholds.get(rule.queue, 0), rule.pending or 1)
    for queue, threshold in thresholds.items():
        try:
            pending_map[queue], first = project.kernel_queues.pending_threshold(
                queue, queue_facts.principal(name), threshold, deadlines=deadlines)
            if first is not None:
                oldest_map[queue] = current_time - dt.datetime.fromisoformat(first).timestamp()
        except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, AttributeError):
            pending_map[queue] = MAX_PENDING
            oldest_map[queue] = float(MAX_SECONDS)
    since = None
    raw = base.cursor.get("finished_at") if any(rule.in_seconds is not None for rule in rules) else None
    if isinstance(raw, str):
        try:
            since = current_time - dt.datetime.fromisoformat(raw).timestamp()
        except ValueError:
            since = None
    return WakeFacts(pending_map, oldest_map, frozenset(event_kinds), since)


def wake_rule_deadline(project: Project, name: str, current_time: float | None = None):
    """Next rule recheck during a dispatch hold.

    A delayed delivery can change queue eligibility without a write. Also
    consider the latest time condition of each otherwise eligible rule.
    """
    current_time = time.time() if current_time is None else current_time
    role = project.config.roles.get(name)
    if role is None or not role.wake_rules:
        return None
    from .wake_rules import next_delay
    rules = [rule for rule in role.wake_rules if rule.in_seconds or rule.queue]
    if not rules:
        return None
    event_kinds = {rule.event for rule in rules if rule.event is not None}
    events = set()
    if event_kinds.intersection({"wait", "unit_failure"}):
        events.update(_role_event_kinds_due(project, name, current_time=current_time))
    # Dispatch and signal admission prepare once before testing direct wakes.
    # A hold samples independently, without a preceding admission pass.
    if "queue" in event_kinds or any(rule.queue for rule in rules):
        project.prepare_queues(name, project.config)
    if "queue" in event_kinds and queue_facts.due(project, name):
        events.add("queue")
    base = project.config.deployment.wake_base(project, role)
    if "operator" in event_kinds and base.operator_woke(project.control()):
        events.add("operator")
    deadlines = []
    facts = _rule_facts(base, rules, current_time, events, deadlines=deadlines)
    remaining = next_delay(rules, facts, future_only=True)
    if remaining is not None:
        deadlines.append(current_time + remaining)
    return min(deadlines, default=None)


def should_run(project: Project, snapshot: dict, role_name: str, *,
               current_time: float | None = None, config=None, deadlines=None) -> bool:
    """Collect daemon signals lazily, following the development policy's order.

    The evaluator names one next fact at a time. This preserves the
    short-circuit contract: absent receipt-pinned wait evidence, done does not
    read ordinary routed events/progress. Due messages in a queue
    that wakes the role are checked before done. A higher-priority wake does
    not probe lower-priority stores. Named roles only see role-eligible ready work;
    observers use their own completion cursor, never the writer's progress.
    """
    current_time = time.time() if current_time is None else current_time
    effective = config if config is not None else project.config
    role = effective.roles.get(role_name)
    if role is None or role_name not in project.roles:
        return False
    control = project.control()
    base = project.config.deployment.wake_base(project, role, snapshot)
    paused = _scoped_pause.gate_paused(project, role_name, current_time=current_time,
                                       control=control, facts=observed_facts(project))
    if not control.get("armed") or paused or control.get("draining"):
        return False
    if not unit_handoffs.recover_role(project, role_name):
        return False
    if check_jobs.waiting(project, role_name):
        return False
    if project.config.deployment.committed_handoff(project, role) is not None:
        return True
    effects = None
    waits_checked = False

    def read(needed):
        nonlocal effects, waits_checked
        if needed == "goal_changed":
            value = base.goal_changed()
        elif needed == "operator_woke":
            value = base.operator_woke(control)
        elif needed == "consumer_wake":
            # Lazy queue-consumer wake label (empty means none). Writers
            # never wake here; the installed consumer enforces grants.
            value = project.consumer_wake(role_name, role, base.record, effective)
        elif needed == "wait_due":
            try:
                value = check_jobs.wake_ready(project, role_name) or _wait_due(project, role)
                waits_checked = True
            except (Denied, LimitExceeded, OSError, ValueError):
                # Let the routed event probe retry an incomplete read.
                value = False
        elif needed == "messages_due":
            project.prepare_queues(role_name, effective)
            value = queue_facts.due(project, role_name, deadlines=deadlines)
        elif needed == "held_work_due":
            value = effective.deployment.held_work_due(project, role)
        elif needed == "effects":
            if base.observer and not base.record:
                return {}  # No completed unit yet.
            try:
                effects = recorded_finish_effects(base.record)
            except Denied:
                return None  # Invalid pin cannot authorize ordinary admission.
            return effects
        elif needed == "routed_events_due":
            value = _role_events_due(project, role_name, config=effective, waits_checked=waits_checked,
                                     current_time=current_time, deadlines=deadlines)
        elif needed == "wait_expired":
            deadline = base.wait_deadline(effects)
            value = deadline is not None and current_time >= deadline
            if deadlines is not None and deadline is not None and not value:
                deadlines.append(deadline)
        elif needed == "wake_rule_due":
            # Every positive direct wake already short-circuited admission.
            value = role.wake_rules and _wake_rule_due(base, current_time, deadlines=deadlines)
        elif needed == "progress_admits":
            step, progress = base.self_admission(effective, current_time, deadlines=deadlines)
            value = bool(step) or progress
        else:
            raise RuntimeError(f"scheduler evaluator requested unknown fact: {needed!r}")
        return value

    return project.config.deployment.evaluate_daemon(read)
