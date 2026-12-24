"""Central admission policy for daemon readiness and run dispatch.

Mechanism/policy split: event readers, wait stores, CI caches, progress
records and configuration remain the producers of facts. This module only
orders normalized facts into a readiness/dispatch decision. It
performs no filesystem or project reads, so it stays pure and table-testable.

Two call contexts share event vocabulary but not semantics, so they use
distinct input types evaluated by one :func:`evaluate` entry point:

- :class:`DaemonFacts` -- writer-daemon ``should_run`` readiness.
- :class:`DispatchFacts` -- :meth:`Engine.run` dispatch/on-change gates.

Ordering mirrors ``src/mizu/runtime.py`` exactly; see
``docs/scheduling.md`` for the behavior map.
"""
from __future__ import annotations

import dataclasses


@dataclasses.dataclass(frozen=True)
class DaemonFacts:
    """Normalized facts for the writer-daemon readiness gate."""

    armed: bool = False
    paused: bool = False
    draining: bool = False
    # Exact committed/reserved internal writer intent, never a prepared seal.
    continuation_ready: bool = False
    # ``None`` means the runtime has not collected this next fact yet. The
    # evaluator returns which fact to collect, preserving short-circuit I/O.
    goal_changed: bool | None = None
    operator_woke: bool | None = None
    # Lazy queue-consumer wake label; ``None`` means not yet collected,
    # empty means no wake. The label itself is supplied by the installed
    # consumer. Only observer roles subscribe.
    consumer_wake: str | None = None
    ci_wait_due: bool | None = None
    # Due unacknowledged messages in a queue that wakes this role.
    messages_due: bool | None = False
    # A configured wake rule (``mizu.wake_rules``) fires over recorded facts.
    wake_rule_due: bool | None = False
    # A recorded review verdict held for the author of the reviewed snapshot.
    has_held_fact: bool = False
    terminal: bool | None = None
    progress_eligible: bool = False
    routed_events_due: bool | None = None
    ci_due: bool | None = None
    wait_expired: bool | None = None
    # Runtime resolves writer next-step readiness or the observer progress policy.
    progress_admits: bool | None = None


@dataclasses.dataclass(frozen=True)
class DaemonDecision:
    # ``ready=None`` requests the next fact named by ``needed``; otherwise
    # this is a terminal policy decision.
    ready: bool | None
    reason: str
    needed: str | None = None


@dataclasses.dataclass(frozen=True)
class DispatchFacts:
    """Normalized facts for event-trigger and on-change dispatch gates."""

    event_trigger: bool = False
    continuation: bool = False
    on_change: bool = False
    code_unchanged: bool = False
    # Subscribed code-change event for --event probes: true only for
    # unscheduled on_change roles with an unobserved code digest. Scheduled
    # on_change roles keep timer-based discovery; their --event probes still
    # exit with no-event when no queue message, wait or CI is due.
    has_code_event: bool = False
    has_message: bool = False
    # Queue-consumer wake label supplied by the installed consumer;
    # empty/None means none. Writers mask it.
    consumer_wake: str | None = None
    has_unit_failure: bool = False
    has_held_fact: bool = False
    has_wait: bool = False
    has_ci: bool = False
    wake_rule_due: bool = False
    # Internal service trigger that may admit only the configured rule fact,
    # preserving event batching for all ordinary wake sources.
    wake_rule_only: bool = False
    # Runtime normalizes role-consumable wakes. A role-cursored operator
    # wake may also admit an event probe; snapshot-wide wakes do not.
    explicit_wake: bool = False
    operator_woke: bool = False
    # Runtime resolves the observer-specific persisted progress policy.
    progress_self_admits: bool = False
    # A writer declaration is not an event subscription.
    has_next_task: bool = False


@dataclasses.dataclass(frozen=True)
class DispatchDecision:
    admitted: bool
    skipped: str | None = None
    admission: str | None = None


def _has_event(facts: DispatchFacts) -> bool:
    return bool(facts.has_message or facts.consumer_wake
                or facts.has_unit_failure
                or facts.has_held_fact or facts.has_wait or facts.has_ci
                or facts.wake_rule_due
                or (facts.event_trigger and facts.operator_woke))


def _event_label(facts: DispatchFacts) -> str:
    if facts.has_message:
        return "queue"
    if facts.consumer_wake:
        return facts.consumer_wake
    if facts.has_unit_failure:
        return "unit_failure"
    if facts.has_held_fact:
        return "held_fact"
    if facts.has_wait:
        return "wait"
    if facts.has_ci:
        return "ci"
    if facts.wake_rule_due:
        return "wake_rule"
    if facts.event_trigger and facts.operator_woke:
        return "operator"
    return "schedule"


def evaluate_daemon(facts: DaemonFacts) -> DaemonDecision:
    """Order daemon facts and request only the next signal needed."""
    if not facts.armed or facts.paused or facts.draining:
        return DaemonDecision(ready=False, reason="control")
    if facts.continuation_ready:
        return DaemonDecision(ready=True, reason="continuation")
    if facts.goal_changed is None:
        return DaemonDecision(ready=None, reason="collecting", needed="goal_changed")
    if facts.goal_changed:
        return DaemonDecision(ready=True, reason="goal")
    if facts.operator_woke is None:
        return DaemonDecision(ready=None, reason="collecting", needed="operator_woke")
    if facts.operator_woke:
        return DaemonDecision(ready=True, reason="operator")
    if facts.consumer_wake is None:
        return DaemonDecision(ready=None, reason="collecting", needed="consumer_wake")
    if facts.consumer_wake:
        return DaemonDecision(ready=True, reason=facts.consumer_wake)
    if facts.ci_wait_due is None:
        return DaemonDecision(ready=None, reason="collecting", needed="ci_wait_due")
    if facts.ci_wait_due:
        return DaemonDecision(ready=True, reason="ci_wait")
    if facts.messages_due is None:
        return DaemonDecision(ready=None, reason="collecting", needed="messages_due")
    if facts.messages_due:
        return DaemonDecision(ready=True, reason="queue")
    if facts.terminal is None:
        return DaemonDecision(ready=None, reason="collecting", needed="terminal")
    if facts.terminal:
        # A completed objective ignores ordinary events/CI/wait/progress.
        return DaemonDecision(ready=False, reason="done")
    if facts.routed_events_due is None:
        return DaemonDecision(ready=None, reason="collecting", needed="routed_events_due")
    if facts.routed_events_due or facts.has_held_fact:
        return DaemonDecision(ready=True, reason="events")
    if facts.ci_due is None:
        return DaemonDecision(ready=None, reason="collecting", needed="ci_due")
    if facts.ci_due:
        return DaemonDecision(ready=True, reason="ci")
    if facts.wait_expired is None:
        return DaemonDecision(ready=None, reason="collecting", needed="wait_expired")
    if facts.wait_expired:
        return DaemonDecision(ready=True, reason="wait")
    if facts.wake_rule_due is None:
        return DaemonDecision(ready=None, reason="collecting", needed="wake_rule_due")
    if facts.wake_rule_due:
        return DaemonDecision(ready=True, reason="wake_rule")
    if not facts.progress_eligible:
        return DaemonDecision(ready=False, reason="outcome")
    if facts.progress_admits is None:
        return DaemonDecision(ready=None, reason="collecting", needed="progress_admits")
    if facts.progress_admits:
        return DaemonDecision(ready=True, reason="progress")
    return DaemonDecision(ready=False, reason="parked")


def evaluate_dispatch(facts: DispatchFacts) -> DispatchDecision:
    """Order dispatch facts exactly as ``Engine.run`` does."""
    if facts.wake_rule_only:
        if facts.event_trigger and facts.wake_rule_due:
            return DispatchDecision(admitted=True, admission="wake_rule")
        return DispatchDecision(admitted=False, skipped="no-event", admission=None)
    if facts.continuation:
        return DispatchDecision(admitted=True, admission="continuation")
    if facts.event_trigger and not _has_event(facts) and not facts.has_code_event:
        return DispatchDecision(admitted=False, skipped="no-event", admission=None)
    if (
        facts.code_unchanged
        and not _has_event(facts)
        and not facts.explicit_wake
        and not facts.progress_self_admits
        and not facts.has_next_task
    ):
        return DispatchDecision(admitted=False, skipped="unchanged", admission=None)
    if facts.code_unchanged and _has_event(facts):
        return DispatchDecision(admitted=True, skipped=None, admission=_event_label(facts))
    if facts.event_trigger and _has_event(facts):
        return DispatchDecision(admitted=True, skipped=None, admission=_event_label(facts))
    if (facts.has_next_task and not facts.explicit_wake and not _has_event(facts)
            and not (facts.event_trigger and facts.has_code_event)):
        return DispatchDecision(admitted=True, admission="next_task")
    if facts.on_change:
        return DispatchDecision(admitted=True, skipped=None, admission="change")
    return DispatchDecision(admitted=True, skipped=None, admission="schedule")


def evaluate(facts: DaemonFacts | DispatchFacts) -> DaemonDecision | DispatchDecision:
    """Evaluate one normalized fact set for its own call context."""
    if isinstance(facts, DaemonFacts):
        return evaluate_daemon(facts)
    if isinstance(facts, DispatchFacts):
        return evaluate_dispatch(facts)
    raise TypeError("evaluate requires DaemonFacts or DispatchFacts")
