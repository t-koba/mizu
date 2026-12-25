"""Engine dispatch preparation: selection preview, bounded state projection and
slot-gated run entry.

This mixin is composed into ``Engine`` by the runtime, which keeps no duplicate
implementation of these methods.
"""
from __future__ import annotations

import time
from typing import TYPE_CHECKING

from . import (check_jobs, failure_events, held_fact_events,
               lock_diagnostics, queue_facts)
from mizu_development import ci_waits
from mizu_development import proposal_waits
from . import scheduling as _scheduling
from mizu_development.ci_conclusions import deliverable
from mizu_development.ci_wake import _ci_due_for, _ci_due_for_with_facts
from .config import failure_reaction, recorded_finish_effects
from .errors import Denied, LimitExceeded
from .fs import digest
from .role_admission import _on_change_observed, _progress_self_admits, _wake_rule_due
from .unit_finish import _writer_next_task
from .wake_evidence import _operator_woke, _role_cursor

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
                        event_rule_only=False, prepare=True):
        """Recompute scheduling inputs; a skipped attempt never claims execution.

        Used before queueing and again under dispatch locks. No events or
        observed cursors are acknowledged here, so a concurrent consumer can
        make a queued attempt obsolete without losing pending work.
        """
        if event_rule_only and (not event_trigger or not role.wake_rules):
            raise Denied("Wake-rule-only dispatch requires an event trigger and configured wake rules")
        snapshot = project.snapshots.get()
        cursor = _role_cursor(project, role_name)
        review_holder = "review_verdict" in getattr(role, "capabilities", ())
        code_unchanged = role.on_change and _on_change_observed(
            cursor, snapshot, exact_snapshot=review_holder,
            project=project if review_holder else None,
            config=self.config if review_holder else None, role_name=role_name)
        if prepare:
            project.prepare_queues(role_name, self.config, role=role)
        queues = queue_facts.opening(project, role_name)
        message_due = queue_facts.due(project, role_name)
        work_items = project.work_items
        subscribed_failures = "unit_failure" in role.event_wakes
        retry = failure_reaction(self.config).get("retry_seconds", 0)
        if type(retry) is not int or retry < 0:
            retry = 0
        failure_page = failure_events.delivery(
            role_name, failure_events.pending(
                project, role_name, roles=tuple(self.config.roles),
                subscribed=subscribed_failures, current_time=time.time(),
                retry_seconds=retry))
        failure_events_rows = failure_page["events"]
        # A held verdict wakes the trusted author of the reviewed snapshot by
        # default; both the role declaration and its wake-kind filter can
        # refuse it. Unsubscribed roles read no fact files.
        subscribed_held = (bool(getattr(role, "held_fact_wake", True))
                           and "held_fact" in role.event_wakes)
        held_fact_unavailable = False
        try:
            held_page = held_fact_events.delivery(
                role_name, held_fact_events.pending(
                    project, role_name, roles=tuple(self.config.roles),
                    subscribed=subscribed_held))
        except (Denied, LimitExceeded, OSError, ValueError, TypeError, RecursionError):
            # A damaged held-fact route is unknown, not an empty proof; keep it
            # closed without suppressing independent queue/wait admissions.
            held_fact_unavailable = True
            held_page = {"role": role_name,
                         "subscribed": (held_fact_events.SOURCE,) if subscribed_held else (),
                         "events": []}
        held_fact_rows = held_page["events"]
        wait_limit = project.config.limits.wait_events_limit
        if role_name == "worker":
            # Receipt-backed wait results for the operational work holder are
            # host-produced queue messages; never expose the legacy shared
            # delivery side channel to that role. Other holders retain their
            # configured shared-record route.
            ci_events, ci_manifest = [], ()
            proposal_events, proposal_manifest = [], ()
        else:
            ci_events, ci_manifest = ci_waits.delivery(work_items, role_name, limit=wait_limit)
            proposal_events, proposal_manifest = proposal_waits.delivery(
                work_items, role_name, limit=wait_limit)
        wait_events = [*ci_events, *proposal_events]
        has_wait = bool(wait_events or check_jobs.wake_ready(project, role_name))
        # Cached CI contributes only through its declared queue event; do not
        # read or admit on red cache facts for unrelated triggers. Timers still
        # invoke without event-trigger admission so scheduled discovery runs
        # at its configured interval.
        ci_queue = self.config.vcs.get("ci_wake_queue", "")
        ci_queue_due = any(row.get("queue") == ci_queue and row.get("count", 0) > 0
                           for row in queues if isinstance(row, dict))
        if ci_queue_due:
            try:
                ci_present = _ci_due_for(project, self.config, role)
            except Exception:
                ci_present = []
            try:
                _ci_snapshot_id = snapshot.get("id") if isinstance(snapshot, dict) else None
                ci_failures, external_check_wake_facts = _ci_due_for_with_facts(
                    project, self.config, role, _ci_snapshot_id, time.time())
            except Exception:
                ci_failures, external_check_wake_facts = [], []
        else:
            ci_present, ci_failures, external_check_wake_facts = [], [], []
        try:
            ci_conclusions = deliverable(project, self.config, role_name)
        except Exception:
            ci_conclusions = []
        # A check-result subscription is not a request to start unrelated
        # project work. Explicit-only roles may resume their owned checks,
        # but generic ledger readiness belongs to configured autonomous runs.
        scheduled = bool(role.daemon or role.interval_seconds or role.calendar)
        autonomous = scheduled or bool(role.wake_rules)
        # Wake rules add an admission source; they do not turn an on-change
        # role into a scheduled one or suppress its existing code-change route.
        unscheduled = not scheduled
        rule_code_event = any(rule.event == "code" for rule in role.wake_rules)
        code_event_eligible = rule_code_event or (role.on_change and unscheduled)
        has_code_event = bool(code_event_eligible and not code_unchanged)
        # Only publishers consume snapshot-wide generations. Observers consume
        # operator wakes independently, even when no new code is published.
        wake_base = snapshot if role.workspace == "write" else cursor
        operator_woke = _operator_woke(project.control(), wake_base, observer=role.workspace != "write")
        # ``roles.<name>.event_wakes``: a standalone event dispatch sees only the
        # listed wake kinds. Masking the facts here leaves nothing consumed:
        # a skipped attempt acknowledges no event, record or cursor.
        def wakes(kind):
            return not event_trigger or kind in role.event_wakes
        has_code_event = has_code_event and wakes("code")
        operator_woke = operator_woke and wakes("operator")
        has_wait = has_wait and wakes("wait")
        consumer_wake = ""
        if role.workspace != "write" and (not event_trigger or autonomous):
            consumer_wake = project.consumer_wake(role_name, role, cursor, self.config, allowed=wakes)
        message_wake = message_due and wakes("queue")
        unit_failure_wake = bool(failure_events_rows) and wakes("unit_failure")
        held_fact_wake = bool(held_fact_rows) and wakes("held_fact")
        rule_events = set()
        if message_wake:
            rule_events.add("queue")
        if unit_failure_wake:
            rule_events.add("unit_failure")
        if held_fact_wake:
            rule_events.add("held_fact")
        if has_wait:
            rule_events.add("wait")
        if operator_woke:
            rule_events.add("operator")
        if has_code_event:
            rule_events.add("code")
        if consumer_wake:
            rule_events.add(consumer_wake)
        wake_rule_due = bool(role.wake_rules and _wake_rule_due(
            project, role_name, time.time(), event_kinds=rule_events))
        if event_trigger:
            event_gate = _scheduling.evaluate(_scheduling.DispatchFacts(
                event_trigger=True,
                continuation=continuation,
                on_change=bool(role.on_change),
                code_unchanged=bool(code_unchanged),
                has_code_event=bool(has_code_event),
                operator_woke=operator_woke and role.workspace != "write",
                explicit_wake=operator_woke and role.workspace != "write",
                has_message=message_wake,
                consumer_wake=consumer_wake,
                has_unit_failure=unit_failure_wake,
                has_held_fact=held_fact_wake,
                has_wait=has_wait,
                wake_rule_due=wake_rule_due,
                wake_rule_only=event_rule_only,
            ))
            if event_gate.skipped == "no-event":
                return {"skip": {"skipped": "no-event", "snapshot": snapshot["id"],
                        "code_digest": snapshot["code_digest"]}}
        # Only publishers consume snapshot-wide goal/run-wait input.
        goal_changed = role.workspace == "write" and digest(project.goal.encode()) != snapshot["goal_digest"]
        _dispatch_now = time.time()
        prior_wait_expired = (recorded_finish_effects(snapshot)["waiting"]
                              and snapshot.get("wake_at") is not None
                              and _dispatch_now >= snapshot["wake_at"])
        next_task = _writer_next_task(project, snapshot, role_name) if role.workspace == "write" else None
        if role.workspace == "write":
            # Writers never self-admit on bare progress here: a consumed
            # continue/progress record must not re-dispatch without a new
            # handoff. The durable handoff arrives via ``has_next_task``;
            # exact wait and subscribed event facts use their own gates.
            # Derived ready-work observations never admit a writer.
            progress_self_admits = False
        else:
            progress_self_admits = _progress_self_admits(cursor, self.config, role_name)
        explicit_wake = operator_woke or (role.workspace == "write" and (
            goal_changed or prior_wait_expired))
        _dispatch = _scheduling.evaluate(_scheduling.DispatchFacts(
            event_trigger=bool(event_trigger),
            continuation=continuation,
            on_change=bool(role.on_change),
            code_unchanged=bool(code_unchanged),
            has_code_event=bool(has_code_event),
            explicit_wake=bool(explicit_wake),
            has_message=message_wake,
            consumer_wake=consumer_wake,
            has_unit_failure=unit_failure_wake,
            has_held_fact=held_fact_wake,
            has_wait=has_wait,
            wake_rule_due=wake_rule_due,
            wake_rule_only=event_rule_only,
            operator_woke=bool(operator_woke and role.workspace != "write"),
            progress_self_admits=bool(progress_self_admits),
            has_next_task=bool(next_task),
        ))
        if _dispatch.skipped == "unchanged":
            return {"skip": {"skipped": "unchanged", "snapshot": snapshot["id"],
                    "code_digest": snapshot["code_digest"]}}
        return {'next_task': next_task, 'ci_manifest': ci_manifest,
                'proposal_manifest': proposal_manifest, 'queues': queues, 'snapshot': snapshot,
                'failure_events': failure_events_rows, 'failure_page': failure_page,
                'held_fact_events': held_fact_rows, 'held_fact_page': held_page,
                'held_fact_unavailable': held_fact_unavailable,
                'wait_events': wait_events, 'ci_present': ci_present, 'ci_failures': ci_failures, 'prior_wait_expired': prior_wait_expired,
                'ci_conclusions': ci_conclusions,
                'external_check_wake_facts': external_check_wake_facts,
                '_dispatch': _dispatch}

    def run(self, project: Project, role_name: str, *, attributes=None, retry_busy: bool = False,
                enqueue_busy: bool = False, event_trigger: bool = False,
                event_rule_only: bool = False, probes_serviced: bool = False) -> dict:
        with self.config.runtime_policy(), lock_diagnostics.collect(self.config.limits.lock_diagnostics):
            return self._run(project, role_name, attributes=attributes, retry_busy=retry_busy,
                             enqueue_busy=enqueue_busy, event_trigger=event_trigger,
                             event_rule_only=event_rule_only, probes_serviced=probes_serviced)
