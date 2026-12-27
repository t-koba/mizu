"""Engine dispatch preparation: selection preview, bounded state projection and
slot-gated run entry.

This mixin is composed into ``Engine`` by the runtime, which keeps no duplicate
implementation of these methods.
"""
from __future__ import annotations

import dataclasses
import time
from typing import TYPE_CHECKING

from . import (check_jobs, failure_events,
               lock_diagnostics, queue_facts)
from .errors import Denied
from .role_admission import _wait_due, _wake_rule_due

if TYPE_CHECKING:
    from .runtime import Project


class EngineDispatchMixin:
    def preview(self, project: Project, role_name: str, attributes=None) -> dict:
        if role_name not in project.roles:
            raise Denied("Role is not enabled for this project")
        role = self.config.roles[role_name]
        if not role.selector:
            return {"profile": role.profile, "selector": None}
        from .classification import prepare
        return prepare(self, project, role, project.snapshots.get(), attributes, preview=True)

    def _dispatch_state(self, project, role_name, role, *, event_trigger, continuation=False,
                        event_rule_only=False, prepare=True, preflight=False):
        """Recompute scheduling inputs; a skipped attempt never claims execution.

        Used before queueing and again under dispatch locks. No events or
        observed cursors are acknowledged here, so a concurrent consumer can
        make a queued attempt obsolete without losing pending work.
        """
        if event_rule_only and (not event_trigger or not role.wake_rules):
            raise Denied("Wake-rule-only dispatch requires an event trigger and configured wake rules")
        snapshot = project.snapshots.get()
        base = self.config.deployment.wake_base(project, role, snapshot)
        code_unchanged = role.on_change and base.code_observed
        if prepare:
            project.prepare_queues(role_name, self.config, role=role)

        # ``roles.<name>.event_wakes``: a standalone event dispatch sees only the
        # listed wake kinds. Masking the facts here leaves nothing consumed:
        # a skipped attempt acknowledges no event, record or cursor.
        def wakes(kind):
            return not event_trigger or kind in role.event_wakes

        message_wake = wakes("queue") and queue_facts.due(project, role_name)
        failure_page = failure_events.for_role(project, self.config, role, time.time())
        if preflight:
            # Before admission only the skip decision survives. Never freeze a
            # delivery or advance the receipt index for a speculative run.
            has_wait = wakes("wait") and (
                check_jobs.wake_ready(project, role_name) or _wait_due(project, role))
        else:
            source = project.config.wait_source
            wait_events, wait_manifests = ([], {}) if source is None else source.freeze_shared(
                project, role_name, limit=project.config.limits.wait_events_limit)
            has_wait = wakes("wait") and bool(wait_events or check_jobs.wake_ready(project, role_name))
        # A check-result subscription is not a request to start unrelated
        # project work. Explicit-only roles may resume their owned checks,
        # but generic ledger readiness belongs to configured autonomous runs.
        scheduled = bool(role.daemon or role.interval_seconds or role.calendar)
        autonomous = scheduled or bool(role.wake_rules)
        # An explicit code rule does not grant an unconditional change
        # route. Only unscheduled on_change roles have that independent wake.
        has_code_event = role.on_change and not scheduled and not code_unchanged
        operator_woke = base.operator_woke(project.control())
        has_code_event = has_code_event and wakes("code")
        operator_woke = operator_woke and wakes("operator")
        consumer_wake = ""
        if not event_trigger or autonomous:
            consumer_wake = project.consumer_wake(role_name, role, base.record, self.config, allowed=wakes)
        unit_failure_wake = bool(failure_page["events"]) and wakes("unit_failure")
        rule_events = set()
        if message_wake:
            rule_events.add("queue")
        if unit_failure_wake:
            rule_events.add("unit_failure")
        if has_wait:
            rule_events.add("wait")
        if operator_woke:
            rule_events.add("operator")
        if consumer_wake:
            rule_events.add(consumer_wake)
        wake_rule_due = bool(role.wake_rules and _wake_rule_due(
            base, time.time(), event_kinds=rule_events))
        facts = self.config.deployment.dispatch_facts(
            event_trigger=bool(event_trigger), continuation=continuation,
            on_change=role.on_change, code_unchanged=code_unchanged,
            has_code_event=has_code_event, has_message=message_wake,
            consumer_wake=consumer_wake, has_unit_failure=unit_failure_wake,
            has_wait=has_wait, wake_rule_due=wake_rule_due,
            wake_rule_only=event_rule_only, operator_woke=operator_woke and base.observer)
        if event_trigger and self.config.deployment.evaluate_dispatch(facts).skipped == "no-event":
            return {"skip": {"skipped": "no-event", "snapshot": snapshot["id"],
                    "code_digest": snapshot["code_digest"]}}
        goal_changed = base.goal_changed()
        deadline = base.wait_deadline()
        prior_wait_expired = deadline is not None and time.time() >= deadline
        next_task, progress_self_admits = base.self_admission(self.config)
        _dispatch = self.config.deployment.evaluate_dispatch(dataclasses.replace(
            facts, explicit_wake=operator_woke or goal_changed or prior_wait_expired,
            progress_self_admits=bool(progress_self_admits), has_next_task=bool(next_task)))
        if _dispatch.skipped == "unchanged":
            return {"skip": {"skipped": "unchanged", "snapshot": snapshot["id"],
                    "code_digest": snapshot["code_digest"]}}
        if preflight:
            return {}
        failure_page = failure_events.delivery(role_name, failure_page)
        return {'wake_base': base, 'next_task': next_task, 'wait_manifests': wait_manifests,
                'snapshot': snapshot,
                'failure_events': failure_page['events'], 'failure_page': failure_page,
                'wait_events': wait_events, 'prior_wait_expired': prior_wait_expired,
                '_dispatch': _dispatch}

    def run(self, project: Project, role_name: str, *, attributes=None, retry_busy: bool = False,
                enqueue_busy: bool = False, event_trigger: bool = False,
                event_rule_only: bool = False, probes_serviced: bool = False) -> dict:
        with self.config.runtime_policy(), lock_diagnostics.collect(self.config.limits.lock_diagnostics):
            return self._run(project, role_name, attributes=attributes, retry_busy=retry_busy,
                             enqueue_busy=enqueue_busy, event_trigger=event_trigger,
                             event_rule_only=event_rule_only, probes_serviced=probes_serviced)
