"""Development wake precedence over live daemon probes and frozen dispatch facts."""
from __future__ import annotations

import dataclasses


def evaluate_daemon(read) -> bool:
    """After host control gates, probe only up to the first decisive fact."""
    if (read('goal_changed') or read('operator_woke') or read('consumer_wake')
            or read('wait_due') or read('messages_due')):
        return True
    effects = read('effects')
    # A held doing item is a recovery signal only after a recorded unsealed
    # unit. The deployment establishes that fact; a successful wait, terminal
    # outcome or no-progress finish must not be undone by held work alone.
    if read('held_work_due'):
        return True
    if effects is None or effects.get('terminal'):
        return False
    return bool(read('routed_events_due') or read('wait_expired') or read('wake_rule_due')
                or (effects.get('continuation') and read('progress_admits')))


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
    # exit with no-event when no queue message or wait is due.
    has_code_event: bool = False
    has_message: bool = False
    # Queue-consumer wake label supplied by the installed consumer;
    # empty/None means none. Writers mask it.
    consumer_wake: str | None = None
    has_unit_failure: bool = False
    has_wait: bool = False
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


def _event_label(facts: DispatchFacts) -> str | None:
    if facts.has_message:
        return "queue"
    if facts.consumer_wake:
        return facts.consumer_wake
    if facts.has_unit_failure:
        return "unit_failure"
    if facts.has_wait:
        return "wait"
    if facts.wake_rule_due:
        return "wake_rule"
    if facts.event_trigger and facts.operator_woke:
        return "operator"
    return None


def evaluate_dispatch(facts: DispatchFacts) -> DispatchDecision:
    """Order dispatch facts exactly as ``Engine.run`` does."""
    if facts.wake_rule_only:
        if facts.event_trigger and facts.wake_rule_due:
            return DispatchDecision(admitted=True, admission="wake_rule")
        return DispatchDecision(admitted=False, skipped="no-event", admission=None)
    if facts.continuation:
        return DispatchDecision(admitted=True, admission="continuation")
    event = _event_label(facts)
    if event and (facts.event_trigger or facts.code_unchanged):
        return DispatchDecision(admitted=True, admission=event)
    if facts.event_trigger and not facts.has_code_event:
        return DispatchDecision(admitted=False, skipped="no-event")
    if (facts.code_unchanged and not facts.explicit_wake
            and not facts.progress_self_admits and not facts.has_next_task):
        return DispatchDecision(admitted=False, skipped="unchanged")
    if (facts.has_next_task and not facts.explicit_wake and not event
            and not (facts.event_trigger and facts.has_code_event)):
        return DispatchDecision(admitted=True, admission="next_task")
    return DispatchDecision(admitted=True, admission="change" if facts.on_change else "schedule")
