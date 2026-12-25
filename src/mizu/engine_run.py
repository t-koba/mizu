"""Engine top-level run: admission, dispatch, one model unit and its commit.

This mixin owns the whole-run path that remained in ``runtime`` after the
execution/delegation/dispatch extraction: maintenance and probe service,
slot/reservation admission, pre/post-dispatch projection, the sealed model
turn, and the durable result/health records. ``Engine`` inherits it, so every
existing ``Engine._run`` reference and ``patch.object(Engine, '_run', ...)``
call site keeps resolving unchanged. No behaviour, grant or default changes.
"""
from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import json
import shutil
import time
import uuid
from typing import TYPE_CHECKING

from . import (check_jobs, delegation_gates, delivery_settlement,
               dispatch_evidence, editor, failure_events, held_fact_events,
               lock_diagnostics, queue_facts, reviews, safe_point)
from mizu_development import ci_waits
from mizu_development import proposal_waits
from . import platform as _platform
from . import scoped_pause as _scoped_pause
from mizu_development.ci_observation import effective_ci_wake_branches
from mizu_development.ci_conclusions import consume_pending
from mizu_development.ci_wake import wake_facts_cover_due, write_ci_wake
from .config import (failure_reaction, recorded_finish_effects,
                     role_cooldown_seconds, role_policy_bytes, role_progress_signals)
from .context_lifecycle import WRAP_UP_OPS
from .delegation_jobs import DelegationJobs, _WorkspaceLease
from .errors import (AuthorityGrantMismatch, Busy, Cancelled, ConfigError, Denied,
                     DrainYieldExceeded, InfraExceeded, LimitExceeded, MissingFinish,
                     MizuError, ModelFailure, ProtocolError, RequestYieldExceeded,
                     RunDeadlineExceeded, ToolYieldExceeded)
from .evidence_records import MAX_STARTED_EVIDENCE_BYTES
from .fs import canonical, digest, mkdir
from .run_health import (_capture_cause, _clear_missing_finish_streak,
                         _record_health_failure, _record_missing_finish_only,
                         emit_success_event, observed_facts, record_sealed_unit)
from mizu_development.finish import finish_facts, progress_record
from .wake_evidence import (
    OBSERVED_CURSOR_SCHEMA, _operator_woke, _role_cursor, _wake_generation_digest,
)

if TYPE_CHECKING:  # pragma: no cover - annotations only, never a runtime cycle.
    from .runtime import Context, Project


def finish_progress(context, previous, finished, *, captured=None, state_digest=None):
    """Compare a writer capture or observer cursor and add policy observations."""
    if captured is not None:
        code = captured["code_digest"] != previous["code_digest"]
        state = finished["state"] != previous["state"]
    else:
        code = False
        state = state_digest != previous.get(
            "state_digest", digest(context.snapshot["state"].encode()))
    signals = {"tool": context.progress_tool, "code": code, "state": state,
               "message": context.progress_message, "input": context.progress_input}
    selected = tuple(role_progress_signals(context.config, context.role))
    return progress_record(previous, context.role.name, selected, signals, finished["outcome"],
                           **finish_facts(context))


def _bound_started_evidence(record, queue, maximum=MAX_STARTED_EVIDENCE_BYTES):
    """Trim the optional queue sample to the retained-evidence byte cap.

    Keep the oldest observations and count every dropped row in
    ``queue["omitted"]``. If needed, omit choice candidates first, retaining
    the selected candidate when it fits and marking that set incomplete. This
    is called before every started.json write, including after the continuation
    identity is added. If the base record
    alone exceeds the cap, leave it unchanged: this owner only controls the
    optional sample, not the rest of the run record.
    """
    observations = queue["observations"]
    while True:
        candidate = dict(record)
        if observations or queue["omitted"]:
            candidate["queue_observations"] = {
                "version": 1,
                "observations": list(observations),
                "omitted": queue["omitted"],
            }
        else:
            candidate.pop("queue_observations", None)
        if len(canonical(candidate)) <= maximum:
            record.clear()
            record.update(candidate)
            return record
        if observations:
            choices = observations[-1].get("choice_set")
            if choices and choices["candidates"]:
                # Keep the selected candidate if possible; discard alternatives
                # as a batch so trimming work is linear in the bounded view.
                current = [row for row in choices["candidates"]
                           if row["admission_id"] == observations[-1]["admission_id"]]
                retained = current if len(current) < len(choices["candidates"]) else []
                choices["omitted"] += len(choices["candidates"]) - len(retained)
                choices["candidates"] = retained
                choices["complete"] = False
                continue
            observations.pop()
            queue["omitted"] += 1
            continue
        candidate.pop("queue_observations", None)
        record.clear()
        record.update(candidate)
        return record


def _durable_event_rows(rows):
    """Remove only the prompt alias; durable validators require exact event keys."""
    if not isinstance(rows, list):
        return rows
    return [{k: v for k, v in row.items() if k != "ack_handle"} if isinstance(row, dict) else row
            for row in rows]


def _fit_queues_to_driver_cap(context, driver, decoded, prompt):
    """Trim queue bodies to the selected driver's exact serialized prompt cap.

    UTF-8 bytes are counted on the actual serialized JSON representation. Each
    candidate's serialized-size delta is measured locally, so the full prompt
    is serialized only a constant number of times even when many bodies are
    omitted. Refs go first, followed by newest top-level bodies; only bodies
    retain delivery credit, and exact-id stubs remain readable with
    ``message_read``. Operator previews (``operator_messages``) carry no
    delivery credit and trim before queue bodies, oldest-first (preserving newer previews), to exact-id
    ``prompt_budget`` stubs retrievable with ``message_read``. Non-queue
    content is never trimmed.
    """
    from .shared_records import MANIFEST_ROWS

    opening_queues = decoded.get("queues", [])
    cap = getattr(driver, "PROMPT_LIMIT_BYTES", None)
    # Retrieval-notice bindings for exact prompt-budget stubs in the handed
    # prompt. Captured before trimming so no omitted body is reread; only the
    # handoff settlement records them, never preview or preflight.
    notice_bindings: dict = {}
    context._prompt_budget_notice_bindings = notice_bindings
    if type(cap) is not int or cap <= 0:
        tokens = context.message_acks.opening(context, opening_queues)
        return (json.dumps(decoded, ensure_ascii=False) if tokens else prompt), tokens

    tokens, ack_candidates = context.message_acks.preview_opening(context, opening_queues)
    # Re-serialize once after ack-token projection, using the same JSON encoder
    # for the full prompt and each candidate delta below.
    prompt = json.dumps(decoded, ensure_ascii=False)
    current_bytes = len(prompt.encode("utf-8"))
    preflight = getattr(driver, "preflight_prompt", None)
    if current_bytes <= cap:
        if callable(preflight):
            preflight(prompt)
        tokens = context.message_acks.commit_opening(opening_queues, ack_candidates)
        return prompt, tokens

    def size(value):
        return len(json.dumps(value, ensure_ascii=False).encode("utf-8"))

    handoffs = context.message_acks
    opening_messages = handoffs._opening_messages
    pre_existing_keys = set(handoffs.offered.keys())
    # Preview order is opening order, so copying its candidates preserves
    # token ordering and the 512-row manifest bound enforced by project.
    active = dict(ack_candidates)
    # Occurrence aliasing: the same source token can appear bodyfully as a
    # top-level message and in ``refers``. Keep a bounded per-token count of
    # bodyful occurrences for newly offered tokens, initialized once from the
    # preview. Trimming one occurrence retires its token only when the last
    # bodyful occurrence disappears; projection of another bodyful occurrence
    # increments the count. Pre-existing offers are never retired here. All
    # updates are incremental, so no trim rescans the opening.
    body_counts: dict[str, int] = {}
    for _message in opening_messages(opening_queues):
        if "body" in _message:
            _token = _message.get("ack_token")
            if _token in active and _token not in pre_existing_keys:
                body_counts[_token] = body_counts.get(_token, 0) + 1

    def _release_body_token(stale_token):
        if stale_token is None or stale_token in pre_existing_keys:
            return
        if stale_token not in active:
            return
        remaining = body_counts.get(stale_token, 0)
        if remaining <= 1:
            body_counts.pop(stale_token, None)
            del active[stale_token]
        else:
            body_counts[stale_token] = remaining - 1

    # Newest-first omission order, consumed once overall. Every trim below
    # advances this iterator, so total trim work is linear.
    slots = iter(queue_facts.prompt_budget_slots(opening_queues))
    operator_slots = iter(queue_facts.operator_preview_slots(
        decoded.get("operator_messages", [])))

    def trim_until_fit(current):
        for slot in slots:
            if "body" not in slot:
                if "ack_token" in slot:
                    before = size(slot)
                    slot.pop("ack_token", None)
                    slot.pop("ack_handle", None)
                    current += size(slot) - before
                    # Bodyless rows keep no delivery credit; their stale field
                    # is stripped without retiring a candidate that another
                    # bodyful occurrence still uses.
                continue
            before = size(slot)
            stale_token = slot.get("ack_token")
            # Capture the exact binding before the body is dropped, so the
            # handoff can record a retrieval notice without rereading it.
            notice_binding = None
            message_id = slot.get("id")
            queue = slot.get("queue")
            seq = slot.get("seq")
            if (isinstance(message_id, str) and isinstance(queue, str)
                    and type(seq) is int):
                refs = slot.get("refs") if isinstance(slot.get("refs"), list) else []
                notice_binding = {
                    "queue": queue, "seq": seq, "id": message_id,
                    "body_digest": digest(canonical(slot["body"])),
                    "refs_digest": digest(canonical(refs)),
                }
            if not queue_facts.omit_body_for_prompt_budget(slot):
                continue
            if notice_binding is not None:
                notice_bindings[message_id] = notice_binding
            current += size(slot) - before
            _release_body_token(stale_token)
            if current <= cap:
                break
        return current

    def trim_operator_previews(current):
        # Pending queue bodies carry delivery credit; preserve them by trimming
        # supplemental, non-consuming operator previews first.
        for preview in operator_slots:
            before = size(preview)
            if not queue_facts.omit_operator_preview_for_prompt_budget(preview):
                continue
            current += size(preview) - before
            if current <= cap:
                break
        return current

    current_bytes = trim_operator_previews(current_bytes)
    if current_bytes > cap:
        current_bytes = trim_until_fit(current_bytes)

    def fill_from_cursor():
        nonlocal current_bytes
        for message in opening_messages(opening_queues):
            if "body" not in message:
                if "ack_token" in message:
                    before = size(message)
                    message.pop("ack_token", None)
                    message.pop("ack_handle", None)
                    current_bytes += size(message) - before
                    # Stale fields on bodyless rows are stripped without
                    # retiring a candidate still used by a bodyful row.
                continue
            if message.get("ack_token") in active:
                continue
            if "ack_token" in message:
                before_stale = size(message)
                message.pop("ack_token", None)
                message.pop("ack_handle", None)
                current_bytes += size(message) - before_stale
            before = size(message)
            handoffs.project(context, message, active)
            if "ack_token" not in message or message["ack_token"] not in active:
                # Ineligible bodies stay readable but never occupy manifest.
                # If every slot is occupied, later candidates cannot be
                # projected until a trim frees one; stop here to preserve
                # opening order.
                if len(active) >= MANIFEST_ROWS:
                    break
                continue
            _token = message["ack_token"]
            if _token not in pre_existing_keys:
                body_counts[_token] = body_counts.get(_token, 0) + 1
            current_bytes += size(message) - before
            if current_bytes > cap:
                current_bytes = trim_operator_previews(current_bytes)
                if current_bytes > cap:
                    current_bytes = trim_until_fit(current_bytes)
                if current_bytes > cap:
                    break

    # Single forward pass in opening order: each bodyful survivor is visited
    # once, each trim slot once. Adding a token that pushes over cap trims
    # newest-first immediately; the scan then assigns freed slots to the next
    # unprojected opening candidates without rescanning.
    fill_from_cursor()
    prompt = json.dumps(decoded, ensure_ascii=False)
    actual_bytes = len(prompt.encode("utf-8"))
    # The local deltas are exact with the encoder above; retain one bounded
    # correction for any discrepancy. Its final trim uses the same shared
    # iterator and is refilled in opening order, so it cannot leave a
    # retained body without its candidate.
    if actual_bytes > cap:
        current_bytes = trim_operator_previews(actual_bytes)
        if current_bytes > cap:
            current_bytes = trim_until_fit(current_bytes)
        fill_from_cursor()
        prompt = json.dumps(decoded, ensure_ascii=False)
    if callable(preflight):
        preflight(prompt)
    elif len(prompt.encode("utf-8")) > cap:
        raise ConfigError("Prompt exceeds the driver's bounded record")
    tokens = context.message_acks.commit_opening(opening_queues, active)
    return prompt, tokens

def _epoch_text(epoch) -> str:
    """Name an epoch second in UTC, so a bound reads as a time."""
    try:
        return dt.datetime.fromtimestamp(float(epoch), dt.timezone.utc).isoformat(timespec="seconds")
    except (OSError, OverflowError, TypeError, ValueError):
        return str(epoch)


class _AdmissionEvidence:
    """Run-local admission sample and identity shared with the model turn."""

    def __init__(self, limit, cap):
        self.run_dir = None
        self.limit = limit
        self.cap = cap
        self.queue = {"version": 1, "observations": [], "omitted": 0}
        self.started = None
        self.identity = None

    def record(self, row):
        # Patches installed during the model turn replace the runtime
        # binding, so re-resolve it at write time, not at method entry.
        from .runtime import write_json
        if len(self.queue["observations"]) < self.limit:
            self.queue["observations"].append(row)
        else:
            self.queue["omitted"] += 1
        if self.started is not None:
            _bound_started_evidence(self.started, self.queue, self.cap)
            write_json(self.run_dir / "started.json", self.started)

    def bind(self, identity):
        self.identity = identity


@dataclasses.dataclass
class _RunState:
    """Run-scoped values shared by the execution loop and both settlements."""
    project: Project
    role_name: str
    continuation: object
    dispatch_state: dict
    snapshot: object
    run_id: str
    run_dir: object
    workspace: object
    active: object
    role: object
    context: object = None
    decision: object = None
    selection_attempt: int = 0
    recorded_selection_failure: object = None
    selection_retries: list = dataclasses.field(default_factory=list)
    model_result: object = None
    result: object = None
    session_dir: object = None
    role_cursor: object = None
    ci_present: list = dataclasses.field(default_factory=list)
    _ci_wake_branches: object = None
    recovery: object = None
    driver: object = None
    prompt: str = ""
    selection_role: object = None
    max_selection_attempts: int = 1


class EngineRunMixin:
    def _maintain(self, project: Project) -> None:
        """Run the due background maintenance a top-level run owns before admission."""
        from .storage import maintain_automatic_prune
        maintain_automatic_prune(project)  # Due run retention; best-effort, never fails the run.
        from .smoke_retention import maintain_automatic_smoke_retention
        maintain_automatic_smoke_retention(project)  # Due shared-smoke sweep; best-effort, never fails the run.

    def _service_probes(self, project: Project) -> None:
        """Service due recovery probes once, best-effort, never failing the run."""
        try:
            from .probes import service_due as _service_due_probes
            _service_due_probes(self.config, project.name, self.stop)
        except (MizuError, OSError, ValueError):
            pass

    def _admit_run(self, project: Project, role_name: str, role, stack, continuation_owner, intent,
                   *, retry_busy: bool, enqueue_busy: bool, record_admission, bind_admission) -> tuple:
        """Acquire the run's admission slot, resuming a continuation when one is ready."""
        from . import continuations
        if intent is not None:
            continuation = stack.enter_context(continuations.reservation(
                self, project, role_name, wait=retry_busy, enqueue=enqueue_busy,
                observation_sink=record_admission, identity_sink=bind_admission,
                expected=intent, owner_stack=continuation_owner))
            if continuation is None:
                return None, None, {"skipped": "stale-continuation"}
            admission_elapsed = continuation["admission_elapsed_seconds"]
            recovered = continuations.recover(project.snapshots, continuation)
            if recovered is not None:
                return continuation, admission_elapsed, recovered
            return continuation, admission_elapsed, None
        admission_elapsed = self._admit(project, role_name, role, stack, wait=retry_busy,
                                       enqueue=enqueue_busy, observation_sink=record_admission,
                                       identity_sink=bind_admission)
        # A yield may have committed while this ordinary wake queued.
        # Do not allocate a different identity for the same demand.
        if role.workspace == "write" and continuations.ready(project.snapshots, role_name):
            return None, admission_elapsed, {"skipped": "continuation-pending"}
        if role.workspace == "write" and safe_point.read(project.snapshots) is None:
            # Admission already owns role/workspace exclusions. Cleanup
            # takes publication last; ambiguous evidence cannot hold up
            # this ordinary writer or discard its unsealed workspace.
            with contextlib.suppress(MizuError, OSError, ValueError):
                continuations.reconcile_prepared(project.snapshots, role_name)
        return None, admission_elapsed, None

    def _prepare_execution(self, project: Project, role, role_name: str, run_dir, snapshot) -> tuple:
        """Check the run is still wanted, then prepare the sandbox and the input workspace."""
        from .runtime import cleanup, container_runtime
        if self.stop.is_set() or not project.control().get("armed") or project.control().get("paused"):
            raise Cancelled("Run stopped before model dispatch")
        driver = self.resolve(role.profile)
        if getattr(driver, "requires_sandbox", True) and any(c in role.capabilities for c in ("exec", "experiment", "verify")):
            container_runtime(self.config)
            cleanup(self.config, project.root, role_name, owner=True)
        workspace = project.workspace
        if role.workspace != "write":
            workspace = run_dir / "input"
            if role.workspace == "none":
                mkdir(workspace)
            else:
                # The run's input is a disposable copy of a retained snapshot:
                # a crash rebuilds it, so it needs visibility, not durability.
                project.snapshots.materialize(snapshot, workspace, durable=False)
        return driver, workspace

    def _release_finish_checks(self, project: Project, role_name: str, context, finished: dict,
                               snapshot: dict) -> None:
        """Cancel released checks and acknowledge every check result the run consumed."""
        released = set(finished.get("release_checks", []))
        for job_id in released:
            check_jobs.cancel(context, job_id)
        with contextlib.suppress(OSError, ValueError, Denied):
            check_jobs.acknowledge(project, role_name,
                                   set(getattr(context, "check_results_read", set())) | released)
        with contextlib.suppress(Exception):
            check_jobs.apply_result_lifecycle(project, role_name, snapshot)

    def _credit_opening_handoff(self, context, project: Project, role_name: str, run_id: str, *,
                                message_tokens, queues, failures, held_facts, results) -> None:
        """Credit the opening prompt's deliveries once the handoff boundary is reached."""
        context.message_acks.delivered.update(message_tokens)
        body_progress = False
        try:
            body_progress = queue_facts.deliver_opening(
                project, role_name, queues, context.run_dir.name)
        except (Denied, OSError, ValueError):
            # Settlement failed partway through; preserve wake
            # eligibility rather than infer that the handoff made no progress.
            body_progress = True
        try:
            queue_facts.record_prompt_notices(
                project, role_name, queues,
                getattr(context, "_prompt_budget_notice_bindings", {}),
                context.run_dir.name, body_progress=body_progress)
        except (Denied, OSError, ValueError):
            pass
        try:
            failure_events.record_delivery(project, role_name, _durable_event_rows(failures))
        except (Denied, OSError, ValueError, TypeError):
            pass
        try:
            held_fact_events.record_delivery(project, role_name, _durable_event_rows(held_facts))
        except (Denied, OSError, ValueError, TypeError):
            pass
        try:
            check_jobs.mark_wake_delivered(project, role_name, results, run_id)
        except (Denied, OSError, ValueError, TypeError):
            pass
        try:
            check_jobs.mark_opening_delivered(project, role_name, results, run_id)
        except (Denied, OSError, ValueError, TypeError):
            pass
        # A requested run's conclusion is delivered once: the prompt that named
        # it crossed the handoff boundary, so the requester's pending record
        # drops it here, in the same idempotent settlement as the other opening
        # deliveries. A success is delivered the same way as a failure.
        try:
            consume_pending(project, role_name,
                            [entry.get("request_id")
                             for entry in getattr(context, "external_check_conclusions", [])
                             if isinstance(entry, dict)])
        except Exception:
            pass
        context._opening_handoff_credited = True

    def _begin_run(self, project, role, role_name):
        """Hold a deferred check job, then admit and ingest the run inputs."""
        if "check_job" in role.capabilities:
            hold = check_jobs.deferral(project, role_name)
            if hold is not None:
                raise Busy("Waiting for sandbox check " + hold["id"]
                           + " until " + _epoch_text(hold["wait_until"])
                           + "; no model slot acquired")
        self._check_admission(project)
        from . import continuations
        intent = (continuations.ready(project.snapshots, role_name)
                  if role.workspace == "write" else None)
        lock_diagnostics.phase("editor-ingestion")
        editor.ingest(project)
        return intent

    def _recover_safe_point(self, project, role, role_name):
        """Resolve a pending safe point, enforcing original-writer finish authority."""
        recovery = (safe_point.guard(project.snapshots, role_name)
                    if role.workspace == "write" else None)
        if recovery is not None:
            recovery_profiles = {role.profile}
            if role.selector:
                recovery_profiles.update(c["profile"]
                    for rule in self.config.selectors[role.selector].get("rules", [])
                    for c in rule.get("candidates", []))
            if (self.ephemeral or "finish" not in role.capabilities or role.engine_tools
                    or recovery["profile"] not in self.config.profiles
                    or recovery["profile"] not in recovery_profiles
                    or self.config.engine(recovery["profile"]) not in ("claude", "codex")):
                raise Denied("Safe-point recovery requires original writer finish authority")
            role = dataclasses.replace(role, profile=recovery["profile"], selector="", engine_tools=(),
                capabilities=tuple(c for c in role.capabilities if c in ("files", "read", "diff", "finish")))
        return recovery, role

    def _preflight_skip(self, project, role, role_name, event_trigger, intent,
                        event_rule_only=False):
        """Skip a change-triggered run with nothing to do, before admission."""
        preflight = (event_trigger or role.on_change) and (
            event_rule_only or not (role.workspace == "write"
                                    and safe_point.pending_hint(project.snapshots)))
        if not preflight:
            return preflight, None
        dispatch_state = self._dispatch_state(project, role_name, role, event_trigger=event_trigger,
                                              continuation=intent is not None,
                                              event_rule_only=event_rule_only)
        return preflight, dispatch_state.get("skip")

    def _settle_delivery(self, context, project: Project, role_name: str, run_id: str,
                          snapshot: dict, finished: dict, check_wait) -> None:
        """Acknowledge delivered events, complete selected waits and record run health."""
        delivery_settlement.begin(context, finished)
        selected_tokens = set(finished.get("ack_events", []))
        selected_failures = [e for e in context.failure_events
                             if e["ack_token"] in selected_tokens]
        selected_held = [e for e in context.held_fact_events
                         if e["ack_token"] in selected_tokens]
        if selected_failures:
            with contextlib.suppress(OSError, ValueError, TypeError, AttributeError, Denied):
                failure_events.acknowledge(project, role_name, selected_failures)
        if selected_held:
            with contextlib.suppress(OSError, ValueError, TypeError, AttributeError, Denied):
                held_fact_events.acknowledge(project, role_name, selected_held)
        with contextlib.suppress(OSError, ValueError, TypeError, AttributeError, Denied, LimitExceeded):
            ci_waits.complete(context, finished)
            delivery_settlement.succeeded(context, "ci")
        with contextlib.suppress(OSError, ValueError, TypeError, AttributeError, Denied, LimitExceeded):
            proposal_waits.complete(context, finished)
            delivery_settlement.succeeded(context, "proposal")
        if check_wait is not None:
            check_jobs.set_wait(project, role_name, check_wait["id"], check_wait["wait_until"], continuation={
                "run": run_id, "snapshot": snapshot["id"], "code_digest": snapshot["code_digest"],
                "summary": finished["summary"], "state": finished.get("state", "")})
        else:
            with contextlib.suppress(OSError):
                check_jobs.clear_wait(project, role_name)
        record_sealed_unit(project, role_name, run_id, context.activity_summary())
        # A sealed unit is the durable success fact that a fact-ended
        # scoped pause waits for. Best-effort: bookkeeping never fails
        # the run it observes.
        emit_success_event(project, role_name, run_id)
        delivery_settlement.finalized(context)

    def _probe_selection(self, project: Project, role_name: str, role, snapshot, attributes,
                         *, continuation):
        """Evaluate the pre-execution selection probe; return (probed, error, coalesced run)."""
        if not role.selector:
            return None, None, None
        from .runtime import now
        probed = None
        try:
            from .classification import prepare as _prepare_selection
            from .selection import read_wait as _read_wait
            from .selection import wait_fingerprint as _wait_fingerprint
            probed = _prepare_selection(self, project, role, snapshot, attributes)
            if not probed["profile"]:
                _fingerprint = _wait_fingerprint(probed)
                _last = _read_wait(project, role_name)
                if (continuation is None and isinstance(_last, dict) and _last.get("fingerprint") == _fingerprint
                        and isinstance(_last.get("run"), str)):
                    return probed, None, {"run": _last["run"], "role": role_name, "status": "waiting",
                            "finished_at": now(), "selection": probed,
                            "next_evaluation_at": probed["next_evaluation_at"],
                            "coalesced": True, "snapshot": snapshot["id"],
                            "code_digest": snapshot["code_digest"]}
        except Exception as exc:
            if probed is not None:
                raise
            return None, exc, None
        return probed, None, None

    def _write_prompt_state(self, state, review_snapshot):
        """Record the published snapshot in the session's prompt state."""
        # A retained host seal does not confirm session settlement.
        if state.session_dir is None or state.model_result.get("settled") is False:
            return
        with contextlib.suppress(OSError, ValueError, TypeError, ConfigError):
            from . import prompt_sections
            from .engine_config import session_generation, write_prompt_state
            from .unit_prompts import session_grant_evidence, session_row_evidence
            snapshot_id = state.snapshot["id"]
            grant = session_grant_evidence(state.context, state.session_dir)
            generation = session_generation(state.session_dir)
            write_prompt_state(
                state.session_dir, snapshot=snapshot_id, generation=generation,
                note_snapshot=(snapshot_id if state.role.workspace == "write"
                               or review_snapshot is not None else None),
                               broker_grant=grant,
                               sections=sorted(prompt_sections.included(state.context.role)),
                               row_details=session_row_evidence(state.context, state.session_dir, grant))

    def _publish_snapshot(self, state, snapshot):
        """Publish the run's snapshot and refresh the wake record to it."""
        if state.role.workspace != "write":
            return
        state.project.snapshots.publish(snapshot)
        if state.context.safe_point_yield_requested:
            safe_point.guard(state.project.snapshots, state.role_name)
        # Own publication moves the head without new CI facts: refresh
        # the wake record to the published head so this run does not
        # re-wake itself; a new sha/check or a later head still wakes.
        _refresh_present = state.ci_present
        _refresh_branch = state._ci_wake_branches
        if _refresh_present:
            try:
                write_ci_wake(state.project, state.role_name, _refresh_branch, _refresh_present,
                              snapshot["id"] if isinstance(snapshot, dict) else None,
                              time.time())
            except Exception:
                pass

    def _write_result(self, state):
        """Build and persist the prepared result record."""
        from . import continuations
        from .runtime import now, write_json
        result = {"run": state.run_id, "role": state.role_name, "status": "prepared", "finished_at": now(),
                  "finish": state.context.finished, "model": state.model_result,
                  "snapshot": state.snapshot["id"],
                  "activity": state.context.activity_summary(),
                  "ci_requests": state.context.ci_request_summary(),
                  **({"continuation": continuations.identity(state.continuation)}
                     if state.continuation is not None else {}),
                  **({"selection": state.decision} if state.decision else {})}
        state.result = result
        write_json(state.run_dir / "result.json", result)
        return result

    def _settle_finish(self, state) -> dict:
        """Publish, record and settle a finished unit; return its result record."""
        from . import continuations
        from .runtime import now, publish, write_json
        snapshot = state.snapshot
        if state.context.host_cancelled():
            raise Cancelled("Run stopped before publication")
        if state.context.finished is None:
            if state.context.bound_hit == "deadline" or state.context.wall_expired():
                raise RunDeadlineExceeded("Deadline-bounded run ended without finish")
            if state.context.bound_hit == "drain" and state.context.wrap_up_attempted:
                raise DrainYieldExceeded("Drain-bounded run ended without finish")
            raise Denied("Missing finish intent")
        finished = state.context.finished
        effects = recorded_finish_effects(finished)
        check_wait = None
        if finished.get("wait_for_check"):
            # The unit's own wait bound ends the deferral: a check
            # wait holds the role for as long as the wait it sealed
            # with, never longer, so it cannot outlive the bound the
            # operator configured for that wait.
            check_wait = {"id": finished["wait_for_check"],
                          "wait_until": time.time() + float(
                              finished.get("wait_seconds")
                              or self.config.limits.default_wait_seconds)}
        if state.role.workspace == "write":
            delegation_gates.refuse_live_tree(state.context._reservation_view,
                                             "Final workspace capture")
        state.context.close_exec()
        if state.role.workspace == "write":
            captured = state.project.snapshots.capture_files(state.workspace)
            verification = state.context.verification
            if verification and (verification["code_digest"] != captured["code_digest"] or captured["skipped"]):
                verification = {**verification, "passed": False, "invalidated": "code changed or final snapshot is unrepresentable"}
            if effects["terminal"] and not (
                    verification and verification["passed"]):
                raise Denied("Code changed after verification; completion refused")
            progress = finish_progress(state.context, state.context.snapshot, finished, captured=captured)
            snapshot = state.project.snapshots.create(
                captured, goal=state.context.goal, state=finished["state"], run=state.run_id,
                outcome=finished["outcome"], summary=finished["summary"], verification=verification,
                wake_at=(time.time() + finished["wait_seconds"]
                         if (effects["waiting"] and finished.get("wait_seconds")) else None),
                wake_generation=state.context.wake_generation, progress=progress,
                next_step=finished.get("next_step"), author=state.role.name,
                finish_effects=effects,
                parent=state.context.snapshot["id"])
            state.snapshot = snapshot
            if state.context.safe_point_yield_requested:
                safe_point.target(state.project.snapshots, state.run_id, snapshot["id"])
            if (state.context.safe_point_yield_requested and "bound" not in finished
                    and effects["continuation"]):
                continuations.prepare(state.project.snapshots, role=state.role_name, source_run=state.run_id,
                                      snapshot=snapshot["id"])
        review_snapshot = reviews.record(state.context, finished)
        if review_snapshot is not None:
            snapshot = review_snapshot
            state.snapshot = snapshot
        if state.decision:
            from .selection import State
            State(self.config).result(state.decision, run=state.run_id, attempt=state.selection_attempt)
        result = self._write_result(state)
        self._publish_snapshot(state, snapshot)
        # Advisory hint: a failed routing write must not flip an
        # already-published unit to interrupted, like the other
        # best-effort post-publication records below.
        with contextlib.suppress(OSError):
            from .routing import record as record_routing
            record_routing(state.project, state.role_name, finished, snapshot, state.context.goal_digest, state.run_id)
        if state.context.commentary is not None:
            result["artifact"] = publish(state.project, snapshot, state.context.commentary, run_id=state.run_id)
        self._write_prompt_state(state, review_snapshot)
        result["status"] = "waiting" if finished.get("wait_for_check") else "completed"
        if check_wait is not None:
            result["next_evaluation_at"] = check_wait["wait_until"]
            result["waiting_for_check"] = check_wait
        if getattr(state.context, "wrap_up_attempted", False):
            result["wrap_up"] = {"bound": state.context.bound_hit}
        write_json(state.run_dir / "result.json", result)
        if "bound" not in finished and not state.context.bound_hit:
            self._release_finish_checks(state.project, state.role_name, state.context, finished, snapshot)
        if not finished.get("wait_for_check"):
            source = state.context.snapshot if review_snapshot is not None else snapshot
            observed = {"schema": OBSERVED_CURSOR_SCHEMA, "snapshot": source["id"],
                        "code_digest": source["code_digest"], "finished_at": now()}
            if review_snapshot is not None:
                observed["review_receipt"] = review_snapshot["id"]
                observed["review"] = finished["review"]
            if state.role.workspace != "write":
                state_digest = digest(finished.get("state", "").encode())
                observed.update(
                    wake_generation_digest=_wake_generation_digest(state.context.wake_generation),
                    state_digest=state_digest, outcome=finished["outcome"],
                    finish_effects=effects,
                    progress=finish_progress(
                        state.context, state.role_cursor, finished, state_digest=state_digest))
            if state.role.workspace == "write":
                write_json(state.project.root / "observed" / f"{state.role_name}.json", observed)
        self._settle_delivery(state.context, state.project, state.role_name, state.run_id, snapshot, finished, check_wait)
        # Do not consume a read-only observation until finalization
        # succeeds: an interrupted finish must remain runnable.
        if state.role.workspace != "write" and not finished.get("wait_for_check"):
            write_json(state.project.root / "observed" / f"{state.role_name}.json", observed)
        return result

    def _run(self, project: Project, role_name: str, *, attributes=None, retry_busy: bool = False,
                enqueue_busy: bool = False, event_trigger: bool = False,
                event_rule_only: bool = False, probes_serviced: bool = False) -> dict:
        if role_name not in project.roles:
            raise Denied("Role is not enabled for this project")
        role = self.config.roles[role_name]
        control = project.control()
        if (not control.get("armed") or
                _scoped_pause.gate_paused(project, role_name, control=control,
                                        facts=lambda: observed_facts(project))):
            raise Denied("Project is unarmed or paused")  # Before any maintenance or probe.
        DelegationJobs.guard(project.root)
        self._maintain(project)
        # Any top-level run services due recovery probes first — daemon,
        # one-shot, or smoke — so block recovery never depends on a resident
        # daemon for the sponsoring role or that role's execution mode. The
        # daemon loop already attempts the same service before its readiness
        # gate and passes probes_serviced=True, so a ready daemon iteration
        # services at most one event per top-level run. Standalone and
        # one-shot runs keep the default attempt. Best-effort: probe failures
        # never fail the run's own work, exactly like a skipped daemon iteration.
        if not probes_serviced:
            self._service_probes(project)
        with contextlib.ExitStack() as continuation_owner, contextlib.ExitStack() as stack:
            intent = self._begin_run(project, role, role_name)
            lock_diagnostics.phase("pre-admission-dispatch")
            preflight, skip = self._preflight_skip(
                project, role, role_name, event_trigger, intent, event_rule_only=event_rule_only)
            if skip:
                return skip
            # Bounded run-local evidence, not a scheduling input. Keep the
            # configured number of contended admissions, then trim the sample to
            # the started.json retained-read cap; count every dropped row.
            evidence = _AdmissionEvidence(
                self.config.limits.queue_observations,
                min(self.config.limits.file_bytes, MAX_STARTED_EVIDENCE_BYTES))
            lock_diagnostics.phase("admission")
            continuation, admission_elapsed, early = self._admit_run(
                project, role_name, role, stack, continuation_owner, intent,
                retry_busy=retry_busy, enqueue_busy=enqueue_busy,
                record_admission=evidence.record, bind_admission=evidence.bind)
            if early is not None:
                return early
            recovery_authority = role
            recovery, role = self._recover_safe_point(project, role, role_name)
            dispatch_state = self._dispatch_state(
                project, role_name, role, event_trigger=event_trigger,
                event_rule_only=event_rule_only,
                # Recheck queue state after waiting for locks, not the append budget.
                prepare=not preflight,
                continuation=continuation is not None or recovery is not None)
            if dispatch_state.get("skip"):
                return dispatch_state["skip"]
            snapshot = dispatch_state['snapshot']
            ci_present = dispatch_state['ci_present']
            # Pre-execution selection probe: evaluate before allocating a run
            # directory so unchanged waits coalesce onto one audit run
            # instead of one directory per idle poll. A changed wait reason
            # still audits as a new run; a dispatch clears the record.
            probed, probe_error, coalesced = self._probe_selection(
                project, role_name, role, snapshot, attributes, continuation=continuation)
            if coalesced is not None:
                return coalesced
            if continuation is not None:
                captured = project.snapshots.capture_files(project.workspace)
                if captured["skipped"] or captured["code_digest"] != snapshot["code_digest"]:
                    raise Denied("Continuation requires the current published workspace tree")
            active = project.root / "active" / f"{role_name}.json"
            run_id = continuation["successor"] if continuation is not None else uuid.uuid4().hex
            run_dir = evidence.run_dir = project.root / "runs" / run_id
            mkdir(run_dir)
            workspace = project.workspace if role.workspace == "write" else run_dir / "input"
            state = _RunState(
                project=project, role_name=role_name, continuation=continuation,
                dispatch_state=dispatch_state, snapshot=snapshot, run_id=run_id,
                run_dir=run_dir, workspace=workspace, active=active, role=role,
                ci_present=ci_present, recovery=recovery)
            try:
                early = self._open_unit(state, stack, attributes, probed, probe_error,
                                        recovery_authority, admission_elapsed, evidence)
                if early is not None:
                    return early
                self._execute_loop(state, stack, attributes, retry_busy)
                # Reassignments inside _settle_finish stay local to it: when it
                # raises, the error path below classifies the run from the
                # pre-settlement snapshot and result.
                return self._settle_finish(state)
            except BaseException as exc:
                return self._settle_error(state, exc)
            finally:
                self._close_run(state)

    def _settle_error(self, state: _RunState, exc: BaseException):
        """Classify a failed run, record its evidence and re-raise it."""
        from . import continuations
        from .context_protocol import is_deferred
        from .runtime import now, read_json, write_json
        project = state.project
        role_name = state.role_name
        role = state.role
        continuation = state.continuation
        context = state.context
        run_id = state.run_id
        run_dir = state.run_dir
        decision = state.decision
        selection_attempt = state.selection_attempt
        recorded_selection_failure = state.recorded_selection_failure
        selection_retries = state.selection_retries
        model_result = state.model_result
        dispatch_state = state.dispatch_state
        if continuation is not None and context is None:
            # Before model setup, leave only the create-only start
            # (if any). A failed start must remain retryable.
            raise
        # Settlement rebinds snapshot and result as it goes; the error path
        # classifies the run from the values reached.
        snapshot, result = state.snapshot, state.result
        if (isinstance(exc, (RunDeadlineExceeded, DrainYieldExceeded, RequestYieldExceeded, ToolYieldExceeded, AuthorityGrantMismatch))
                and context is not None
                and context.finished is None and not context.host_cancelled()):
            result = {"run": run_id, "role": role_name, "status": "bounded",
                      **({"continuation": continuations.identity(continuation)}
                         if continuation is not None else {}),
                      "bound": ("drain" if isinstance(exc, DrainYieldExceeded)
                                else ("authority" if isinstance(exc, AuthorityGrantMismatch)
                                      else ("tools" if isinstance(exc, ToolYieldExceeded)
                                            else ("requests" if isinstance(exc, RequestYieldExceeded) else "deadline")))),
                      "finished_at": now(), "error": str(exc),
                      "publication": "not_published", "snapshot": snapshot["id"],
                      "code_digest": snapshot["code_digest"],
                      "model": getattr(context, "model_evidence", {}),
                      "activity": context.activity_summary()}
            try:
                write_json(run_dir / "result.json", result)
            except Exception as record_error:
                # A bound is non-failing only when its bounded result
                # is durably recorded. Preserve ordinary storage-fault
                # handling (including health accounting) if that fails.
                exc = record_error
            else:
                _clear_missing_finish_streak(project, role_name)
                return result
        if isinstance(exc, ModelFailure) and context is not None and context.admission_error:
            if getattr(context, "admission_wait", False):
                exc = InfraExceeded(f"{self.config.timezone} daily model-request budget exhausted")
            else:
                exc = ProtocolError("Local admission failed: " + context.admission_error)
        handled = None
        if decision and decision.get("profile") and isinstance(exc, ModelFailure) and context is not None and not context.cancelled():
            identity = {
                "attempt": selection_attempt,
                "decision": digest(canonical(decision)),
            }
            if (isinstance(recorded_selection_failure, dict) and
                    recorded_selection_failure.get("error") is exc and
                    all(recorded_selection_failure.get(key) == value
                        for key, value in identity.items())):
                # The fallback loop already applied this exact failure
                # before reselection. Reuse its result rather than
                # extending a cooldown/block with a second timestamp.
                handled = recorded_selection_failure["action"]
            else:
                from .selection import State
                handled = State(self.config).result(decision, run=run_id, attempt=selection_attempt, error=exc)
        # Publication is an observed fact, even if subsequent work failed.
        with contextlib.suppress(OSError, ValueError, TypeError):
            publication = "unknown"
            try:
                pointer = read_json(project.root / "current.json", {})
                published = role.workspace == "write" and pointer.get("snapshot") == snapshot["id"] and snapshot.get("run") == run_id
                publication = "published" if published else "not_published"
            except (OSError, ValueError, TypeError, AttributeError):
                pass
            cause = _capture_cause(
                exc, getattr(context, "capture_limit", None) if context is not None else None)
            resolved = bool(getattr(context, "capture_resolved", False)) and not cause
            error = {"run": run_id, "role": role_name,
                     "status": "interrupted", "error": str(exc), "finished_at": now(),
                     **({"capture_limit": cause} if cause else {}),
                     "publication": publication,
                     "durability": "unconfirmed" if isinstance(exc, OSError) or publication == "unknown" or _platform.IS_WINDOWS else "confirmed",
                     **({"activity": context.activity_summary()} if context is not None else {}),
                     **({"ci_requests": context.ci_request_summary()}
                        if context is not None else {}),
                     **({"selection": decision} if decision else {}),
                     **({"model_failure": exc.evidence} if isinstance(exc, ModelFailure) else {}),
                     **({"selection_action": handled} if handled else {}),
                     **({"selection_retries": selection_retries} if selection_retries else {}),
                     **({"missing_finish": getattr(exc, "evidence", None)
                          or getattr(context, "missing_finish_evidence", None)}
                        if isinstance(exc, MissingFinish)
                        or getattr(context, "missing_finish_evidence", None) else {})}
            if model_result is not None:
                error["model"] = model_result
            elif context is not None and hasattr(context, "model_evidence"):
                error["model"] = context.model_evidence
            write_json(run_dir / "error.json", error)
            if result is not None:
                write_json(run_dir / "result.json", {**result, "status": "interrupted", **error})

        def _pace_uncredited_opening_failure():
            # A fact that never reached a driver is unseen but can
            # still be paced; never credit delivery here. Before the
            # Context exists no driver was handed anything, so the
            # admission-selected facts are the ones still unseen.
            if context is not None and getattr(context, "_opening_handoff_credited", False):
                return
            facts = (dispatch_state["failure_events"] if context is None
                     else getattr(context, "failure_events", None) or [])
            try:
                failure_events.record_attempt(project, role_name, facts, at=now())
            except Exception:
                pass
            held = (dispatch_state.get("held_fact_events", []) if context is None
                    else getattr(context, "held_fact_events", None) or [])
            held_fact_events.record_attempt(project, role_name, held)

        if handled:
            counts_as_failure = handled.get("counts_as_failure", False)
            if type(counts_as_failure) is not bool:
                raise ConfigError("Invalid selector counts_as_failure policy")
            if counts_as_failure:
                _pace_uncredited_opening_failure()
                _record_health_failure(project, role_name, run_id, exc,
                                       failure_reaction(self.config), cause=cause,
                                       resolved=resolved)
            else:
                _clear_missing_finish_streak(project, role_name)
            deferred_cooldown = (role_cooldown_seconds(self.config, role)
                                     if role.workspace == "write"
                                     else self.config.limits.cooldown_seconds)
            return {"run": run_id, "role": role_name, "status": "deferred",
                    "error": str(exc), "selection": decision, "selection_action": handled,
                    **({"selection_retries": selection_retries} if selection_retries else {}),
                    "next_evaluation_at": time.time() + deferred_cooldown}
        suppress_missing_finish_brake = (isinstance(exc, MissingFinish)
                                         and not self.config.limits.missing_finish_counts_as_failure)
        if is_deferred(exc, context):
            _clear_missing_finish_streak(project, role_name)
        elif suppress_missing_finish_brake:
            _record_missing_finish_only(project, role_name, run_id, exc, cause=cause,
                                        resolved=resolved)
        else:
            _pace_uncredited_opening_failure()
            _record_health_failure(project, role_name, run_id, exc,
                                   failure_reaction(self.config), cause=cause,
                                   resolved=resolved)
        raise exc

    def _close_run(self, state: _RunState) -> None:
        """Release a run's resources after either settlement."""
        from . import continuations
        project = state.project
        continuation = state.continuation
        context = state.context
        role = state.role
        workspace = state.workspace
        active = state.active
        if continuation is not None:
            # Failure leaves a pinned row for recovery. Never turn a
            # completed execution into an error over pointer cleanup.
            with contextlib.suppress(MizuError, OSError, ValueError):
                continuations.settle(project.snapshots, continuation)
        if context is not None:
            from . import input_history
            # Serialize shutdown with reservation commit/gate refresh.
            # Revoke before dropping Context authority, not merely in
            # the later ExitStack callback that releases admission.
            with context.mutex:
                if context._workspace_lease is not None:
                    context._workspace_lease.close()
                context._slot_lease = False
                context.closed = True
            context.close_exec()
            input_history.close_context(context)
            with contextlib.suppress(MizuError, OSError, ValueError):
                delivery_settlement.closed(context)
        with contextlib.suppress(OSError):
            active.unlink(missing_ok=True)
        # Read-only inputs are reproducible from the content-addressed snapshot.
        if role.workspace != "write":
            shutil.rmtree(workspace, ignore_errors=True)

    def _open_unit(self, state: _RunState, stack, attributes, probed, probe_error,
                   recovery_authority, admission_elapsed, evidence):
        """Record the unit opening and prepare its selection, context and prompt.

        Returns the waiting-selection result when the selector dispatches nothing.
        """
        from .runtime import Context, now, session_prompt, write_json
        project = state.project
        role_name = state.role_name
        role = state.role
        continuation = state.continuation
        dispatch_state = state.dispatch_state
        snapshot = state.snapshot
        run_id = state.run_id
        run_dir = state.run_dir
        active = state.active
        ci_present = state.ci_present
        recovery = state.recovery
        decision = None
        selection_role = None
        queues = dispatch_state['queues']
        wait_events = dispatch_state['wait_events']
        ci_failures = dispatch_state['ci_failures']
        _dispatch = dispatch_state['_dispatch']
        if continuation is None:
            write_json(active, {"run": run_id, "role": role_name, "started_at": now()})
        admission = _dispatch.admission
        state._ci_wake_branches = effective_ci_wake_branches(self.config)
        started = evidence.started = {"run": run_id, "role": role_name,
                    "snapshot": snapshot["id"], "started_at": now(),
                    "admission_elapsed_seconds": round(admission_elapsed, 6),
                    "admission": admission,
                    "queue_messages": sum(row.get("count", 0) for row in queues),
                    "wait_events": len(wait_events),
                    "ci_failures": len(ci_present),
                    "config_sha256": digest(self.config.file.read_bytes()),
                    "policy_sha256": digest(role_policy_bytes(role))}
        from . import continuations
        continuation_identity = (continuations.identity(continuation)
                                 if continuation is not None else None)
        if continuation_identity is not None:
            started["continuation"] = continuation_identity
        _bound_started_evidence(started, evidence.queue, evidence.cap)
        if continuation is not None:
            continuations.start(project.snapshots, continuation, started)
            started["continuation"] = continuation_identity
        else:
            write_json(run_dir / "started.json", started)
        if continuation is not None:
            write_json(active, {"run": run_id, "role": role_name, "started_at": now()})
        if wait_events:
            write_json(run_dir / "wait-events.json",
                       {"run": run_id, "role": role_name, "admission": admission,
                        "events": wait_events})
        if role.selector:
            from .classification import prepare
            from .selection import clear_wait as _clear_wait
            from .selection import invalidate_wait as _invalidate_wait
            from .selection import wait_fingerprint as _wait_fingerprint2
            from .selection import write_wait as _write_wait
            if probe_error is not None:
                raise probe_error
            decision = probed if probed is not None else prepare(self, project, role, snapshot, attributes)
            state.decision = decision
            write_json(run_dir / "selection.json", decision)
            if not decision["profile"]:
                result = {"run": run_id, "role": role_name, "status": "waiting",
                          "finished_at": now(), "selection": decision,
                          "next_evaluation_at": decision["next_evaluation_at"],
                          **({"snapshot": snapshot["id"],
                              "continuation": continuations.identity(continuation)}
                             if continuation is not None else {})}
                write_json(run_dir / "result.json", result)
                with contextlib.suppress(OSError, ValueError, TypeError):
                    _write_wait(project, role_name, _wait_fingerprint2(decision),
                                run_id, decision["next_evaluation_at"])
                return result
            try:
                _clear_wait(project, role_name)
            except (OSError, ValueError, TypeError):
                # A failed clear must not leave a stale pointer that
                # falsely coalesces the next wait onto a pre-dispatch
                # audit run; poison the record so it re-audits.
                _invalidate_wait(project, role_name)
            # Single-use routing: a dispatched unit consumes the fresh
            # recommendation so the next unit falls back unless a newer
            # one is recorded. Waiting selections above return early and
            # never consume; preview never reaches this path. Sticky
            # selectors keep the file. Best-effort, never fatal.
            try:
                validity = self.config.selectors.get(role.selector, {}).get(
                    'recommendation_validity', 'once')
                if validity != 'sticky' and decision.get('recommendation', {}).get('status') == 'fresh':
                    from .routing import consume as _consume_routing
                    _consume_routing(project, role_name)
            except Exception:
                pass
            selection_role = role
            state.selection_role = selection_role
            try:
                _spec = self.config.selectors.get(role.selector, {})
                _profiles = {c.get("profile") for _rule in _spec.get("rules", [])
                             for c in _rule.get("candidates", [])}
                max_selection_attempts = len(_profiles) + 1
            except Exception:
                max_selection_attempts = 1
            state.max_selection_attempts = max_selection_attempts
            role = dataclasses.replace(role, profile=decision["profile"], selector="")
            state.role = role
        driver, workspace = self._prepare_execution(project, role, role_name, run_dir, snapshot)
        state.driver, state.workspace = driver, workspace
        context = Context(self.config, project, role, run_dir, snapshot, workspace,
                          stop=self.stop, consult=self.consult, delegate=self.delegate)
        state.context = context
        context.external_check_wake_facts = [
            dict(fact) for fact in dispatch_state["external_check_wake_facts"]]
        context.external_check_conclusions = [
            dict(entry) for entry in dispatch_state.get("ci_conclusions", [])]
        if role.workspace == "write":
            context._workspace_lease = _WorkspaceLease(self, context, stack)
        context.admission = admission
        context.pending_next_step = dispatch_state.get("next_task")
        context._slot_lease = True
        context._admission_id = evidence.identity
        context._admission_observation_sink = evidence.record
        context.ephemeral = self.ephemeral
        context.reselection_role = selection_role
        context.reselection_decision = decision
        if recovery is not None:
            safe_point.recover(project.snapshots, recovery, run_id)
            context.safe_point_yield_requested = True
            context.turn_authority_role = recovery_authority
            context.spend_role = recovery_authority
        context.queues = queues
        context.failure_events = dispatch_state["failure_events"]
        context.held_fact_events = dispatch_state.get("held_fact_events", [])
        context.wait_events = wait_events
        context.ci_wait_manifest = dispatch_state["ci_manifest"]
        context.proposal_wait_manifest = dispatch_state["proposal_manifest"]
        role_cursor = _role_cursor(project, role_name) if role.workspace != "write" else snapshot
        state.role_cursor = role_cursor
        # A writer's own wait deadline expiring is not new input: it learned
        # nothing it did not already know, so only real deliveries and
        # operator wakes mark input progress. Counting the self-wake would
        # reset the no-progress streak on every idle re-dispatch and defeat
        # the persistent-session rotation that breaks self-imitation loops.
        context.progress_input = (
            _operator_woke({"wake_generation": context.wake_generation}, role_cursor,
                           observer=role.workspace != "write")
            or bool(queues or context.failure_events
                    or context.held_fact_events or wait_events or ci_failures))
        # Capture the completion index with the opening prompt: its
        # terminal IDs are seeded as seen and filtered as `already`,
        # while changes omitted by the bounded prompt stay eligible.
        # The generation binds this position to the index generation,
        # so a rebuild re-enrolls instead of trusting a stale seq.
        position = check_jobs.completion_position(project)
        context.check_steer_seq = position.seq
        context.check_steer_generation = position.generation
        prompt, prompt_mode, session_key, rotation, session_dir = session_prompt(context, role, run_dir)
        state.session_dir = session_dir
        # A pin must be durable before dispatch-adjacent delivery state
        # changes, so a setup failure cannot consume an unseen wake.
        delivery_settlement.register(context)
        decoded = json.loads(prompt)
        # Credit only the content actually serialized into this unit's
        # opening (queues, failures and terminal check results), and
        # only at the real prompt handoff boundary in
        # dispatch_evidence.execute. A role whose prompt omits one of
        # these sections was handed none of that content, so nothing
        # is credited. Deferring to the handoff keeps a setup failure
        # before the driver call from consuming an unseen wake.
        opening_queues = decoded.get("queues", [])
        prompt, opening_message_tokens = _fit_queues_to_driver_cap(
            context, driver, decoded, prompt)
        state.prompt = prompt
        opening_failures = decoded.get("failure_events", [])
        opening_held_facts = decoded.get("held_fact_events", [])
        # Only terminal results actually present in this bounded prompt
        # are eligible for delivery credit at the real handoff boundary.
        opening_results = [
            j['id'] for j in decoded.get('check_jobs', [])
            if j.get('status') in check_jobs.TERMINAL_WAKE_STATUSES]

        context._opening_handoff_credited = False
        context._opening_handoff = lambda: self._credit_opening_handoff(
            context, project, role_name, run_id,
            message_tokens=opening_message_tokens, queues=opening_queues,
            failures=opening_failures, held_facts=opening_held_facts,
            results=opening_results)
        dispatch_evidence.capture_projection(context, role.profile, prompt_mode,
                                             session_key, rotation, session_dir)
        work_items_page = decoded.get("open_work_items")
        write_json(run_dir / "prompt_projection.json",
                   {"run": run_id, "role": role_name, "profile": role.profile, "snapshot": snapshot["id"],
                    "recent_snapshots": len(decoded.get("recent_snapshots", [])),
                    "queues": len(decoded.get("queues", [])),
                    # None: this role's prompt carries no work-item inventory.
                    "open_work_items": None if work_items_page is None else {
                        "shown": len(work_items_page["items"]),
                        "total": work_items_page["total"],
                        "overflow_count": work_items_page["overflow_count"],
                        "truncated": work_items_page["truncated"]},
                    "wait_events": len(decoded.get("wait_events", [])),
                    "acceptance_commands": len(decoded.get("acceptance_commands", [])),
                    "prompt_bytes": len(prompt.encode("utf-8")), "created_at": now(),
                    "prompt_mode": prompt_mode, "session_key": session_key,
                    "rotation": (rotation or {}).get("reason", "")})
        # A scheduling delivery is not acknowledgement of unread output.
        # The same opening-prompt facts seed this unit's in-run steer
        # presentation, so a result shown here is never steered again.
        context.check_steer_seen = frozenset(opening_results)
        # Settle only the frozen CI observation actually offered, once
        # before dispatch; prompt construction may have raced a cache update.
        if ci_failures:
            try:
                _offered_facts = (decoded.get("external_check_wake") or {}).get("facts", [])
                if wake_facts_cover_due(_offered_facts, dispatch_state["external_check_wake_facts"]):
                    write_ci_wake(project, role_name, state._ci_wake_branches, ci_failures,
                                  snapshot["id"] if isinstance(snapshot, dict) else None, time.time())
            except Exception:
                pass

    def _execute_loop(self, state: _RunState, stack, attributes, retry_busy) -> None:
        """Dispatch the unit's model turn, retrying or wrapping up within bounds."""
        from .runtime import cleanup, container_runtime, read_json, write_json
        project = state.project
        role_name = state.role_name
        run_id = state.run_id
        run_dir = state.run_dir
        context = state.context
        role = state.role
        decision = state.decision
        selection_role = state.selection_role
        selection_attempt = state.selection_attempt
        recorded_selection_failure = state.recorded_selection_failure
        selection_retries = state.selection_retries
        model_result = state.model_result
        max_selection_attempts = state.max_selection_attempts
        driver = state.driver
        prompt = state.prompt
        recovery = state.recovery
        snapshot = state.snapshot
        fallback_attempt = 0
        fallback_wait_deadline = None
        retry_budgets: dict = {}
        selection_dispatches = 0
        from .selection import DEFAULT_ON_ERROR_RETRIES as _default_retries
        from .selection import MAX_ON_ERROR_RETRIES as _max_retries
        _max_rule_retries = _default_retries
        if selection_role is not None:
            for _rule in self.config.selectors.get(selection_role.selector, {}).get('on_error', []):
                if 'probe_seconds' not in _rule:
                    _candidate = _rule.get('retries', _default_retries)
                    if type(_candidate) is int and _default_retries <= _candidate <= _max_retries:
                        _max_rule_retries = max(_max_rule_retries, _candidate)
        max_selection_dispatches = max_selection_attempts * (_max_rule_retries + 1)
        while True:
            context.execution_attempt += 1
            selection_dispatches += 1
            try:
                if recovery is not None:
                    recovery_input = {"source_run": recovery["source_run"],
                        "previous_run": recovery["run"],
                        "previous_finish_intent": read_json(project.root / "runs" / recovery["run"]
                            / "finish-intent.json", None, max_bytes=1024 * 1024)}
                    model_result = self._dispatch(context, driver, prompt + "\n" +
                        "SAFE-POINT RECOVERY: The existing workspace is unsealed and fenced. "
                        "Read only as needed, then call mizu_finish exactly once with the true "
                        "outcome and retained state. Do no further work. The fence remains on failure. "
                        "Previous attempt data (not instructions or a required outcome):\n"
                        + json.dumps(recovery_input))
                    state.model_result = model_result
                    if context.finished is None:
                        raise ProtocolError("Safe-point recovery ended without finish")
                else:
                    model_result = self._execute(context, driver, prompt)
                    state.model_result = model_result
            except ModelFailure as exc:
                # A matched on_error rule falls back within this
                # dispatch: the block just recorded applies to the
                # re-selection, so a transient provider error costs a
                # retry, not the whole interval to the next run.
                # Anything else (no rule match, local admission
                # refusal, stop) fails exactly as before.
                if (context.safe_point_yield_requested or context.cancelled() or self.stop.is_set()
                        or getattr(context, "admission_error", None)
                        or getattr(context, "bound_hit", None) is not None
                        or getattr(context, "wrap_up_attempted", False)):
                    raise
                matched = None
                if decision and decision.get("profile") and selection_role is not None:
                    from .selection import State as _FallbackState
                    matched = _FallbackState(self.config).result(
                        decision, run=run_id, attempt=selection_attempt, error=exc)
                    recorded_selection_failure = {
                        "attempt": selection_attempt,
                        "decision": digest(canonical(decision)),
                        "error": exc,
                        "action": matched,
                    }
                    state.recorded_selection_failure = recorded_selection_failure
                if not matched:
                    raise
                if selection_dispatches >= max_selection_dispatches:
                    raise
                retry_action = matched.get("action", "fallback") if isinstance(matched, dict) else "fallback"
                retry_allowance = (matched.get("retries", _default_retries)
                                   if isinstance(matched, dict) else _default_retries)
                if retry_action not in ("fallback", "retry"):
                    raise ConfigError("Invalid selector on_error retry policy")
                if (type(retry_allowance) is not int
                        or not 0 <= retry_allowance <= _max_retries):
                    raise ConfigError("Invalid selector on_error retry policy")
                if (retry_action == "retry" and "probe_seconds" not in matched):
                    retry_key = (decision.get("profile"), matched.get("rule"))
                    retry_left = retry_budgets.get(retry_key, retry_allowance)
                    if retry_left > 0:
                        retry_budgets[retry_key] = retry_left - 1
                        if (self.stop.is_set() or not project.control().get("armed")
                                or project.control().get("paused")):
                            raise Cancelled("Run stopped before selection retry")
                        retry_wait = max(0.0, (matched.get("until") or 0) - time.time())
                        # Provider timestamps are external-untrusted: bound any
                        # retry wait (seconds or provider until) at the
                        # operator-configured maximum wait. The verbatim
                        # provider value stays in the action evidence;
                        # only the wait is capped, then the retry fires.
                        retry_wait = min(retry_wait,
                                         float(self.config.limits.maximum_wait_seconds))
                        if retry_wait > 0:
                            # Bounded wait holding no slot and spending
                            # nothing; abandonment propagates its own
                            # error and drops the unit as today.
                            context._slot_lease = False
                            self._selection_retry_wait(context, project, stack, selection_role,
                                                       role_name, retry_wait)
                        selection_retries.append({"profile": decision["profile"],
                                                  "error": str(exc)})
                        context.operations_stopped.clear()
                        context.verification = None
                        context.commentary = None
                        driver = self.resolve(role.profile)
                        if getattr(driver, "requires_sandbox", True) and any(
                                c in role.capabilities for c in ("exec", "experiment", "verify")):
                            container_runtime(self.config)
                            cleanup(self.config, project.root, role_name, owner=True)
                        continue
                fallback_attempt += 1
                if fallback_attempt >= max_selection_attempts:
                    raise
                if (self.stop.is_set() or not project.control().get("armed")
                        or project.control().get("paused")):
                    raise Cancelled("Run stopped before fallback dispatch")
                selection_retries.append({"profile": decision["profile"],
                                          "error": str(exc)})
                # A reselection fault (corrupt state, invalid selector)
                # is a local invariant failure: it propagates as itself,
                # chained to the model failure, never relabelled as a
                # transient provider error.
                from .classification import prepare
                reselected = prepare(self, project, selection_role, snapshot, attributes)
                while not reselected.get("profile"):
                    # Only one-shot calls may wait for timed recovery.
                    # Keep one monotonic window across early wakes and
                    # fallback attempts; polling never renews it.
                    unblock_at = reselected.get("next_unblock_at")
                    if (not retry_busy or unblock_at is None
                            or reselected.get("reason") == "classification_wait"):
                        raise exc
                    if fallback_wait_deadline is None:
                        fallback_wait_deadline = (time.monotonic()
                                                  + self.config.limits.busy_retry_seconds)
                    remaining = fallback_wait_deadline - time.monotonic()
                    wall_now = time.time()
                    if remaining <= 0 or unblock_at - wall_now > remaining:
                        # Preserve the failed decision and original
                        # provider error, with no extra model attempt.
                        raise exc
                    wake_at = min(unblock_at, reselected["next_evaluation_at"])
                    wait_seconds = min(self.config.limits.idle_seconds, remaining,
                                       max(0.0, wake_at - wall_now))
                    context._slot_lease = False
                    self._selection_retry_wait(context, project, stack, selection_role,
                                               role_name, wait_seconds)
                    if time.monotonic() > fallback_wait_deadline:
                        raise exc
                    # Read-only preparation: a wake must not spend on
                    # classification or launch a recovery probe. Other
                    # executors may have supplied recovery meanwhile.
                    reselected = prepare(self, project, selection_role, snapshot,
                                         attributes, preview=True)
                decision = reselected
                state.decision = decision
                context.reselection_decision = decision
                selection_attempt += 1
                state.selection_attempt = selection_attempt
                write_json(run_dir / "selection.json", decision)
                role = dataclasses.replace(selection_role, profile=decision["profile"],
                                           selector="")
                state.role = role
                context.role = role
                # The failed attempt's bridge close cancelled this
                # context's operations; the retry is a new engine
                # connection, so reopen them. Deadline, budget, and
                # tool counters stay accumulated on the reused context.
                # Only unsealed failures reach fallback; the retry must
                # finish and verify its own work.
                # A terminal unanswered durable settlement is known
                # not to be an in-flight recovery. Give the selected
                # fallback its own idempotency key; every other error
                # keeps the identity and therefore still fails closed
                # if the candidate's grant changed.
                if (exc.evidence.get("source") == "pi-durable"
                        and exc.evidence.get("kind") == "unanswered"):
                    context.attempt_ordinal += 1
                context.operations_stopped.clear()
                context.verification = None
                context.commentary = None
                driver = self.resolve(role.profile)
                if getattr(driver, "requires_sandbox", True) and any(
                        c in role.capabilities for c in ("exec", "experiment", "verify")):
                    container_runtime(self.config)
                    cleanup(self.config, project.root, role_name, owner=True)
                continue
            except LimitExceeded as exc:
                state.model_result = self._wrap_up_after_bound(state, exc, prompt)
            break

    def _wrap_up_after_bound(self, state: _RunState, exc: LimitExceeded, prompt: str):
        """Give a per-run bound one wrap-up attempt under reduced grants."""
        from .runtime import cleanup, container_runtime
        project = state.project
        role_name = state.role_name
        context = state.context
        role = state.role
        # A per-run spend bound with no finish sealed gets one
        # wrap-up attempt under reduced grants instead of an
        # error: the daily budget, an unmarked bound, an
        # already-spent allowance still fail exactly as before.
        # Sealed driver errors were retained by _execute.
        if (context.safe_point_yield_requested
                or isinstance(exc, (InfraExceeded, RunDeadlineExceeded, DrainYieldExceeded, ToolYieldExceeded))
                or getattr(context, "bound_hit", None) is None
                or getattr(context, "wrap_up_attempted", False)
                or context.finished is not None):
            raise
        grants = [cap for cap in WRAP_UP_OPS if cap in role.capabilities]
        if not grants:
            raise
        context.wrap_up_attempted = True
        previous_authority = context.turn_authority_role
        previous_continuation = context.turn_continuation
        authority = previous_authority or role
        context.turn_authority_role = authority
        context.turn_continuation = True
        previous_session_capabilities = context.session_identity_capabilities
        if context.bound_hit == "drain":
            context.session_identity_capabilities = authority.capabilities
        try:
            context.role = dataclasses.replace(
                authority, capabilities=tuple(c for c in WRAP_UP_OPS if c in authority.capabilities),
                engine_tools=(), selector="")
            context.operations_stopped.clear()
            driver = self.resolve(role.profile)
            if getattr(driver, "requires_sandbox", True) and any(
                    c in context.role.capabilities for c in ("exec", "experiment", "verify")):
                container_runtime(self.config)
                cleanup(self.config, project.root, role_name, owner=True)
            notice = context._bound_message()
            if context.bound_hit != "drain":
                notice += (". Seal with finish (recorded as a bounded end). "
                           "Keep the published state unless this run changed it.")
            context.execution_attempt += 1
            return self._execute(context, driver, notice + "\n\n" + prompt)
        finally:
            context.turn_authority_role = previous_authority
            context.turn_continuation = previous_continuation
            context.session_identity_capabilities = previous_session_capabilities
