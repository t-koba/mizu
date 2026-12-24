"""Own bounded role-admission facts and daemon readiness: progress self-admission,
completed-change observation, receipt waits, routed events, due queue messages
and the lazy ``should_run`` evaluator.

Runtime re-exports them for their established seam.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import time
from typing import TYPE_CHECKING

from . import (check_jobs, failure_events, held_fact_events,
               queue_facts, reviews)
from mizu_development import ci_waits
from mizu_development import proposal_waits
from . import scheduling as _scheduling
from . import scoped_pause as _scoped_pause
from .run_health import observed_facts
from .config import failure_reaction, recorded_finish_effects
from mizu_development.ci_observation import wake_ci_failures
from mizu_development.ci_wake import _ci_due_for, _ci_wake_enabled
from .errors import Denied, LimitExceeded
from .fs import digest, shared_lock
from mizu_development.progress import progress_disposition
from .unit_finish import _writer_next_task
from mizu_development import lifecycle
from mizu_development.work_queue_store import QueueWorkStore
from .wake_evidence import _operator_woke, _role_cursor

if TYPE_CHECKING:
    from .project import Project


def _progress_self_admits(record, config, role_name, current_time=None) -> bool:
    """Only validated, role-specific continuation evidence can self-admit."""
    try:
        if not recorded_finish_effects(record)["progress"]:
            return False
    except Denied:
        return False
    progress = record.get("progress")
    if not isinstance(progress, dict) or progress.get("role") != role_name:
        return False
    # Only an explicit self-admission is progress. A reevaluate disposition
    # is an evidence gap and must never admit a run.
    return progress_disposition(record, config, role_name, current_time).startswith("self_admit_")

def _on_change_observed(cursor: dict, snapshot: dict, *, exact_snapshot=False,
                        project=None, config=None, role_name="") -> bool:
    """True when an ``on_change`` role completed its relevant observation.

    A review_verdict capability holder is bound to the observed code digest:
    its observation is complete only when the cursor resolves to a valid typed
    review snapshot and create-only run receipt for that digest. The reviewed
    snapshot stays recorded as evidence, so a same-code successor is unchanged
    while a new digest re-arms review. A verdict-less attempt is not review
    completion; subsequent scheduled/event dispatches may retry at their
    existing cadence, with no internal retry loop. Other roles retain the same
    code-digest deduplication. Failure: never raises; invalid evidence is
    treated as unseen.

    State-only republications do not schedule ordinary ``on_change`` roles.
    Review cursors name the reviewed source, not the separate receipt snapshot.
    """
    try:
        if not isinstance(cursor, dict):
            return False
        if exact_snapshot:
            if project is None or config is None or not role_name:
                return False
            reviews.cursor_review(project, config, role_name, cursor, snapshot)
            return True
        current = snapshot.get("code_digest")
        if not isinstance(current, str) or not current:
            return cursor.get("snapshot") == snapshot.get("id")
        seen = cursor.get("code_digest")
        if isinstance(seen, str) and seen:
            return seen == current
        return cursor.get("snapshot") == snapshot.get("id")
    except Exception:
        return False

def _receipt_wait_due(store, role, *, limit=1) -> bool:
    """Whether a CI or exact proposal wait has a deliverable event for the role.

    Holds ``records.lock`` shared once (read-only, so simultaneous observers do
    not serialize while writers stay excluded) and feeds this role's CI and
    proposal waits from the current-state index to the route-owned read-only
    accumulator; CI evidence and time-dependent readiness are reevaluated each
    poll. Index failures abort. No recovery, writes, syncs or delivery/ack
    observation.
    """
    ci_state = ci_waits.readiness_init(store, role, limit=limit)
    proposal_state = proposal_waits.readiness_init(store, role, limit=limit)
    with shared_lock(store.root / "locks" / "records.lock"):
        for item in store.current_items(statuses=lifecycle.HOLDING, holder=role,
                                        wait_kinds=(*ci_waits.KINDS, proposal_waits.KIND)):
            ci_waits.readiness_feed(ci_state, store, item)
            proposal_waits.readiness_feed(proposal_state, store, item)
        return bool(ci_waits.readiness_events(ci_state)
                    or proposal_waits.readiness_events(proposal_state))


def _held_fact_due(project: Project, role_name, config) -> bool:
    """Whether a configured role has an unacknowledged verdict fact held for it."""
    effective = project.config if config is None else config
    names = [role_name] if role_name in project.roles else [
        name for name in project.roles
        if name in effective.roles and effective.roles[name].workspace == "write"]
    for name in names:
        role = effective.roles.get(name)
        if role is None or not getattr(role, "held_fact_wake", True):
            continue
        if "held_fact" not in role.event_wakes:
            continue
        try:
            if held_fact_events.pending(
                    project, name, roles=tuple(effective.roles))["events"]:
                return True
        except (Denied, LimitExceeded, OSError, ValueError, TypeError, AttributeError):
            pass
    return False


def _role_event_kinds_due(project: Project, role_name=None, *,
                          completed_wait_probes=None, include_held=True,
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
                    and _receipt_wait_due(QueueWorkStore(project), name, limit=1)):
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
            if include_held and _held_fact_due(project, name, project.config):
                kinds.add("held_fact")
                if first_only:
                    return frozenset(kinds)
        except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, AttributeError):
            # Existing readiness fails closed on errors; do not turn an
            # uncomputable event projection into a positive wake here.
            continue
    return frozenset(kinds)


def _role_events_due(project: Project, role_name=None, *,
                     completed_wait_probes=None, include_held=True) -> bool:
    """Compatibility predicate over the exact event-kind projection."""
    return bool(_role_event_kinds_due(project, role_name,
                                      completed_wait_probes=completed_wait_probes,
                                      include_held=include_held,
                                      first_only=True))

def _wake_rule_due(project: Project, name: str, current_time: float, *,
                   event_kinds=()) -> bool:
    """Whether one of the role's configured wake rules fires (never raises).

    Pending counts and the oldest pending age come from the same queue
    truth the message wake reads. An unreadable queue counts as firing,
    exactly as ``queue_facts.due`` refuses to leave its reader asleep.
    ``since_wake`` measures from the role's last finished unit (the
    observed cursor's ``finished_at``); a role that never finished has no
    baseline yet, which the evaluator treats as the first wake.
    """
    from .wake_rules import MAX_PENDING, MAX_SECONDS, WakeFacts, evaluate
    role = project.config.roles.get(name)
    if role is None or not role.wake_rules:
        return False
    pending_map, oldest_map = {}, {}
    for queue in sorted({rule.queue for rule in role.wake_rules if rule.queue is not None}):
        try:
            project.prepare_queues(name, project.config)
            view = project.kernel_queues.pending(queue, queue_facts.principal(name), newest=1)
            pending_map[queue] = view["count"]
            rows = view["messages"]
            if rows:
                stamp = dt.datetime.fromisoformat(rows[0]["at"]).timestamp()
                oldest_map[queue] = max(0.0, current_time - stamp)
        except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, AttributeError):
            pending_map[queue] = MAX_PENDING
            oldest_map[queue] = float(MAX_SECONDS)
    since = None
    raw = _role_cursor(project, name).get("finished_at")
    if isinstance(raw, str):
        try:
            since = max(0.0, current_time - dt.datetime.fromisoformat(raw).timestamp())
        except ValueError:
            since = None
    return evaluate(role.wake_rules,
                    WakeFacts(pending_map, oldest_map, frozenset(event_kinds), since))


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
    event_kinds = {rule.event for rule in role.wake_rules if rule.event is not None}
    events = set()
    if event_kinds.intersection({"wait", "unit_failure", "held_fact"}):
        events.update(_role_event_kinds_due(project, name))
    if "queue" in event_kinds and queue_facts.due(project, name):
        events.add("queue")
    if "operator" in event_kinds and _operator_woke(
            project.control(), _role_cursor(project, name),
            observer=role.workspace != "write"):
        events.add("operator")
    since = None
    raw = _role_cursor(project, name).get("finished_at")
    if isinstance(raw, str):
        try:
            since = max(0.0, current_time - dt.datetime.fromisoformat(raw).timestamp())
        except ValueError:
            pass
    pending_map, oldest_map, queue_stamps = {}, {}, {}
    for queue in sorted({rule.queue for rule in role.wake_rules if rule.queue is not None}):
        try:
            project.prepare_queues(name, project.config)
            view = project.kernel_queues.pending(queue, queue_facts.principal(name), newest=1)
            pending_map[queue] = view["count"]
            rows = view["messages"]
            if rows:
                stamp = dt.datetime.fromisoformat(rows[0]["at"]).timestamp()
                queue_stamps[queue] = stamp
                oldest_map[queue] = max(0.0, current_time - stamp)
        except (Denied, LimitExceeded, OSError, ValueError):
            pending_map[queue] = 1_000_000
            oldest_map[queue] = 1_073_741_824.0
    deadlines = []
    for rule in role.wake_rules:
        if rule.event is not None and rule.event not in events:
            continue
        if rule.pending is not None and pending_map.get(rule.queue, 0) < rule.pending:
            continue
        due_at = []
        if rule.oldest_seconds is not None:
            stamp = queue_stamps.get(rule.queue)
            if stamp is None:
                continue
            due_at.append(stamp + rule.oldest_seconds)
        if rule.in_seconds is not None:
            last = raw
            if isinstance(last, str):
                try:
                    due_at.append(dt.datetime.fromisoformat(last).timestamp() + rule.in_seconds)
                except ValueError:
                    due_at.append(current_time)
            else:
                due_at.append(current_time)
        if due_at:
            next_at = max(due_at)
            if next_at > current_time:
                deadlines.append(next_at)
    return min(deadlines) if deadlines else None


def should_run(project: Project, snapshot: dict, current_time: float | None = None,
               role_name: str | None = None, config=None) -> bool:
    """Collect daemon signals lazily, following the pure due evaluator's order.

    The evaluator names one next fact at a time. This preserves the
    short-circuit contract: absent receipt-pinned CI evidence, done does not
    read events/general CI/progress. Due messages in a queue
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
        elif needed == "ci_wait_due":
            names = [role_name] if role_name in project.roles else [
                name for name in project.roles
                if project.config.roles[name].workspace == "write"]
            try:
                receipt_waits = QueueWorkStore(project)
                value = any(check_jobs.wake_ready(project, name)
                            or _receipt_wait_due(receipt_waits, name, limit=1)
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
                gate = "continuation" if role is not None and not observer else "progress"
                facts = dataclasses.replace(facts, progress_eligible=effects[gate])
        elif needed == "routed_events_due":
            # The daemon and the event gate read the same held-fact truth.
            held_due = _held_fact_due(project, role_name, effective)
            facts = dataclasses.replace(facts, has_held_fact=held_due)
            rule_names = ([role_name] if role_name in project.roles else
                          [name for name in project.roles if name in project.config.roles])
            has_rules = any(project.config.roles[name].wake_rules for name in rule_names)
            if has_rules:
                routed_event_kinds = _role_event_kinds_due(
                    project, role_name, completed_wait_probes=completed_wait_probes,
                    include_held=False)
                value = bool(routed_event_kinds or held_due)
            else:
                value = (_role_events_due(project, role_name,
                                          completed_wait_probes=completed_wait_probes,
                                          include_held=False) or held_due)
        elif needed == "ci_due":
            try:
                effective = config if config is not None else getattr(project, "config", None)
                if role_name is not None and not _ci_wake_enabled(effective, role_name):
                    value = False
                elif role_name is not None:
                    _snapshot_id = snapshot.get("id") if isinstance(snapshot, dict) else None
                    value = bool(_ci_due_for(project, effective, role_name, _snapshot_id, current_time))
                else:
                    value = bool(wake_ci_failures(project, effective))
            except Exception:
                value = False
        elif needed == "wait_expired":
            value = (not observer and effects["waiting"]
                     and snapshot.get("wake_at") is not None
                     and current_time >= snapshot["wake_at"])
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
            if facts.ci_due:
                kinds.add("ci")
            if facts.wait_expired:
                kinds.add("wait")
            value = any(_wake_rule_due(project, name, current_time,
                                       event_kinds=kinds) for name in names)
        elif needed == "progress_admits":
            if observer:
                value = _progress_self_admits(role_record, effective, role_name, current_time)
            elif role_name is None:
                value = effects["continuation"]
            else:
                value = bool(_writer_next_task(project, snapshot, role_name))
        else:
            raise RuntimeError(f"scheduler evaluator requested unknown fact: {needed!r}")
        facts = dataclasses.replace(facts, **{needed: value})
        decision = _scheduling.evaluate(facts)
    return bool(decision.ready)

