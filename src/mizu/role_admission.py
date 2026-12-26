"""Own bounded role-admission facts and daemon readiness: progress self-admission,
completed-change observation, receipt waits, routed events, due queue messages
and the lazy ``should_run`` evaluator.

Runtime re-exports them for their established seam.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import math
import time
from typing import TYPE_CHECKING

from . import (check_jobs, failure_events,
               queue_facts)
from mizu_development import reviews, work_wait_results
from . import scheduling as _scheduling
from . import scoped_pause as _scoped_pause
from .run_health import observed_facts
from .config import failure_reaction, recorded_finish_effects
from .errors import Denied, LimitExceeded
from .fs import digest
from mizu_development.finish import self_admission
from mizu_development.work_queue_store import QueueWorkStore
from .wake_evidence import _operator_woke, _role_cursor

if TYPE_CHECKING:
    from .project import Project


def wait_deadline(snapshot, role_name, effects):
    """A timed wake belongs to the publisher. None queries project readiness."""
    at = snapshot.get("wake_at")
    if (effects["waiting"] and (role_name is None or snapshot.get("author") == role_name)
            and type(at) in (int, float) and math.isfinite(at)):
        return at
    return None


def _role_event_kinds_due(project: Project, role_name=None, *,
                          completed_wait_probes=None,
                          first_only=False) -> frozenset[str]:
    """Return the role-eligible durable event kinds currently due."""
    names = [role_name] if role_name in project.roles else [
        name for name in project.roles
        if name in project.config.roles and project.config.roles[name].workspace == "write"]
    kinds = set()
    for name in names:
        wait_probes_completed = (completed_wait_probes is not None
                                 and name in completed_wait_probes)
        try:
            if (not wait_probes_completed
                    and "check_job" in project.config.roles[name].capabilities
                    and check_jobs.wake_ready(project, name)):
                kinds.add("wait")
                if first_only:
                    return frozenset(kinds)
            if (not wait_probes_completed
                    and work_wait_results.shared_events(QueueWorkStore(project), name, limit=1)):
                kinds.add("wait")
                if first_only:
                    return frozenset(kinds)
            # The same subscribed, undelivered failure truth used by event
            # dispatch; self-routing and already-delivered facts stay out.
            subscribed_failures = "unit_failure" in project.config.roles[name].event_wakes
            retry = failure_reaction(project.config).get("retry_seconds", 0)
            if type(retry) is not int or retry < 0:
                retry = 0
            if (subscribed_failures and failure_events.pending(
                    project, name, roles=tuple(project.config.roles),
                    subscribed=subscribed_failures, current_time=time.time(),
                    retry_seconds=retry)["events"]):
                kinds.add("unit_failure")
                if first_only:
                    return frozenset(kinds)
        except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, AttributeError):
            # Existing readiness fails closed on errors; do not turn an
            # uncomputable event projection into a positive wake here.
            continue
    return frozenset(kinds)


def _role_events_due(project: Project, role_name=None, *,
                     completed_wait_probes=None) -> bool:
    """Short-circuit predicate over the exact event-kind projection."""
    return bool(_role_event_kinds_due(project, role_name,
                                      completed_wait_probes=completed_wait_probes,
                                      first_only=True))

def _wake_rule_due(project: Project, name: str, current_time: float, *,
                   event_kinds=(), snapshot=None, cursor=None, observed=None) -> bool:
    """Whether one of the role's configured wake rules fires (never raises).

    Pending counts and the oldest pending age come from the same queue
    truth the message wake reads. An unreadable queue counts as firing,
    exactly as ``queue_facts.due`` refuses to leave its reader asleep.
    ``since_wake`` measures from the role's last finished unit (the
    observed cursor's ``finished_at``); a role that never finished has no
    baseline yet, which the evaluator treats as the first wake.
    """
    from .wake_rules import evaluate
    role = project.config.roles.get(name)
    if role is None or not role.wake_rules:
        return False
    if cursor is None:
        cursor = _role_cursor(project, name)
    return evaluate(role.wake_rules, _rule_facts(
        project, role, role.wake_rules, current_time, event_kinds, cursor, snapshot, observed))


def _rule_facts(project, role, rules, current_time, event_kinds, cursor, snapshot, observed=None):
    from .wake_rules import MAX_PENDING, MAX_SECONDS, WakeFacts
    name = role.name
    if any(rule.event == "code" for rule in rules):
        if observed is None:
            observed = reviews.observed(project, role, cursor, project.snapshots.get() if snapshot is None else snapshot)
        if not observed:
            event_kinds = {*event_kinds, "code"}
    pending_map, oldest_map = {}, {}
    for queue in sorted({rule.queue for rule in rules if rule.queue is not None}):
        try:
            project.prepare_queues(name, project.config)
            view = project.kernel_queues.pending(queue, queue_facts.principal(name), newest=1)
            pending_map[queue] = view["count"]
            rows = view["messages"]
            if rows:
                stamp = dt.datetime.fromisoformat(rows[0]["at"]).timestamp()
                oldest_map[queue] = current_time - stamp
        except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, AttributeError):
            pending_map[queue] = MAX_PENDING
            oldest_map[queue] = float(MAX_SECONDS)
    since = None
    raw = cursor.get("finished_at")
    if isinstance(raw, str):
        try:
            since = current_time - dt.datetime.fromisoformat(raw).timestamp()
        except ValueError:
            since = None
    return WakeFacts(pending_map, oldest_map, frozenset(event_kinds), since)


def wake_rule_deadline(project: Project, name: str, current_time: float | None = None):
    """Earliest exact future time condition for an otherwise eligible rule.

    Queue/count/event conditions that are not yet true have no time-only
    deadline; their queue or event writer supplies the wake edge. When they
    are true, return the latest time condition in that rule. This makes an
    age or interval condition a real deadline rather than a periodic guess.
    """
    current_time = time.time() if current_time is None else current_time
    role = project.config.roles.get(name)
    if role is None or not role.wake_rules:
        return None
    from .wake_rules import delay
    rules = [rule for rule in role.wake_rules if rule.in_seconds or rule.oldest_seconds]
    if not rules:
        return None
    event_kinds = {rule.event for rule in rules if rule.event is not None}
    events = set()
    if event_kinds.intersection({"wait", "unit_failure"}):
        events.update(_role_event_kinds_due(project, name))
    if "queue" in event_kinds and queue_facts.due(project, name):
        events.add("queue")
    cursor = _role_cursor(project, name)
    observer = role.workspace != "write"
    snapshot = project.snapshots.get() if "code" in event_kinds or (
        "operator" in event_kinds and not observer) else None
    if "operator" in event_kinds:
        base = cursor if observer else snapshot
        if _operator_woke(project.control(), base, observer=observer):
            events.add("operator")
    facts = _rule_facts(project, role, rules, current_time, events, cursor, snapshot)
    return min((current_time + remaining for rule in rules
                if (remaining := delay(rule, facts))), default=None)


def should_run(project: Project, snapshot: dict, current_time: float | None = None,
               role_name: str | None = None, config=None) -> bool:
    """Collect daemon signals lazily, following the pure due evaluator's order.

    The evaluator names one next fact at a time. This preserves the
    short-circuit contract: absent receipt-pinned wait evidence, done does not
    read ordinary routed events/progress. Due messages in a queue
    that wakes the role are checked before done. A higher-priority wake does
    not probe lower-priority stores. Named roles only see role-eligible ready work;
    observers use their own completion cursor, never the writer's progress.
    """
    current_time = time.time() if current_time is None else current_time
    control = project.control()
    effective = config if config is not None else getattr(project, "config", None)
    role = effective.roles.get(role_name) if effective is not None and role_name is not None else None
    if role_name is not None and role is None:
        return False
    observer = role is not None and role.workspace != "write"
    role_record = _role_cursor(project, role_name) if observer else snapshot
    if role_name is not None and check_jobs.waiting(project, role_name):
        return False
    facts = _scheduling.DaemonFacts(
        armed=bool(control.get("armed")),
        paused=_scoped_pause.gate_paused(project, role_name, current_time=current_time,
                                       control=control,
                                       facts=lambda: observed_facts(project)),
        draining=bool(control.get("draining")),
        messages_due=None,
        wake_rule_due=(None if role_name is None
                        or (role is not None and role.wake_rules) else False),
    )
    decision = _scheduling.evaluate(facts)
    if (decision.ready is None and role_name in project.roles and role is not None
            and role.workspace == "write"):
        from .continuations import ready as continuation_ready
        if continuation_ready(project.snapshots, role_name) is not None:
            facts = dataclasses.replace(facts, continuation_ready=True)
            decision = _scheduling.evaluate(facts)
    completed_wait_probes = None
    routed_event_kinds = frozenset()
    while decision.ready is None:
        needed = decision.needed
        if needed == "goal_changed":
            value = not observer and digest(project.goal.encode()) != snapshot["goal_digest"]
        elif needed == "operator_woke":
            value = _operator_woke(control, role_record, observer=observer)
        elif needed == "consumer_wake":
            # Lazy queue-consumer wake label (empty means none). Writers
            # never wake here; the installed consumer enforces grants.
            value = project.consumer_wake(role_name, role, role_record, effective) if observer else ""
        elif needed == "wait_due":
            names = [role_name] if role_name in project.roles else [
                name for name in project.roles
                if project.config.roles[name].workspace == "write"]
            try:
                receipt_waits = QueueWorkStore(project)
                value = any(check_jobs.wake_ready(project, name)
                            or work_wait_results.shared_events(receipt_waits, name, limit=1)
                            for name in names)
                if not value:
                    # The identical role set is examined again later by
                    # _role_events_due. Reuse only a fully completed negative
                    # scan; an error leaves it unset so that route retains its
                    # independent retry behavior.
                    completed_wait_probes = frozenset(names)
            except (Denied, LimitExceeded, OSError, ValueError):
                completed_wait_probes = None
                value = False
        elif needed == "messages_due":
            # Without a named role, the project's write roles stand in, as for
            # the other routed facts. A placeholder role name that is not
            # configured for the project has no queues.
            names = ([role_name] if role_name in project.roles else
                     [] if role_name is not None else
                     [name for name in project.roles
                      if name in project.config.roles
                      and project.config.roles[name].workspace == "write"])
            value = False
            for name in names:
                if effective is not None:
                    project.prepare_queues(name, effective)
                if queue_facts.due(project, name):
                    value = True
                    break
        elif needed == "terminal":
            # An observer without a cursor has not finished yet. A named
            # finish without a valid pin cannot authorize ordinary events.
            if observer and not role_record:
                value = False
            else:
                try:
                    effects = recorded_finish_effects(role_record)
                except Denied:
                    return False
                value = effects["terminal"]
                gate = "continuation" if role is not None else "progress"
                facts = dataclasses.replace(facts, progress_eligible=effects[gate])
        elif needed == "routed_events_due":
            rule_names = ([role_name] if role_name in project.roles else
                          [name for name in project.roles if name in project.config.roles])
            has_rules = any(project.config.roles[name].wake_rules for name in rule_names)
            if has_rules:
                routed_event_kinds = _role_event_kinds_due(
                    project, role_name, completed_wait_probes=completed_wait_probes)
                value = bool(routed_event_kinds)
            else:
                value = _role_events_due(
                    project, role_name, completed_wait_probes=completed_wait_probes)
        elif needed == "wait_expired":
            deadline = None if observer else wait_deadline(snapshot, role_name, effects)
            value = deadline is not None and current_time >= deadline
        elif needed == "wake_rule_due":
            names = ([role_name] if role_name in project.roles else
                     [] if role_name is not None else
                     [name for name in project.roles if name in project.config.roles])
            kinds = set(routed_event_kinds)
            if facts.messages_due:
                kinds.add("queue")
            if facts.operator_woke:
                kinds.add("operator")
            if facts.consumer_wake:
                kinds.add(facts.consumer_wake)
            if facts.wait_expired:
                kinds.add("wait")
            value = any(_wake_rule_due(project, name, current_time,
                                       event_kinds=kinds, snapshot=snapshot) for name in names)
        elif needed == "progress_admits":
            if role_name is None:
                value = effects["continuation"]
            else:
                step, progress = self_admission(project, effective, role_name, role_record, current_time)
                value = bool(step) or progress
        else:
            raise RuntimeError(f"scheduler evaluator requested unknown fact: {needed!r}")
        facts = dataclasses.replace(facts, **{needed: value})
        decision = _scheduling.evaluate(facts)
    return bool(decision.ready)

