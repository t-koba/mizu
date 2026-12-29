"""The execution mechanism: bounded work, immutable inputs and explicit commit points.

There is no research/plan/implement state machine here. The role policy decides
what work is valuable. This module only validates authority and records outcomes.
"""
from __future__ import annotations

import contextlib
import dataclasses
import json
import shutil
import signal
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .delegation_jobs import DelegationJobs, _WorkspaceLease
from . import delegation_gates, delivery_settlement, editor
from . import platform as _platform
from . import workspace_reads, lock_diagnostics
from .admission import admission, has_live_demand, role_exclusion
from . import check_jobs, message_acks, run_health, tool_results, unit_handoffs
from . import dispatch_evidence, safe_point
from .budget import Budget
from .config import (MAX_NO_PROGRESS_BACKOFF_SECONDS,
                     Config, Role, load,
                     role_policy_bytes, role_requests_per_run,
                     role_run_seconds, role_tools_per_run,
                     role_wrap_up_requests,
                     role_wrap_up_tools)
from .doctor import container_runtime
from .drivers import DriverCheckpoint, driver_for
from . import driver_tools as _driver_tools
from .context_driver import ContextDriverMixin
from . import context_protocol
from .context_kernel_tools import ContextKernelToolsMixin
from .context_evidence import ContextEvidenceMixin
from .context_web_tools import ContextWebToolsMixin
from .context_check_tools import ContextCheckToolsMixin
from .context_read_tools import ContextReadToolsMixin
from .context_role_tools import ContextRoleToolsMixin
from . import context_join_tools
from .context_grant_read_tools import ContextGrantReadToolsMixin
from .engine_admission import EngineAdmissionMixin
from .engine_dispatch import EngineDispatchMixin
from .engine_delegation import EngineDelegationMixin
from .engine_collaboration import EngineCollaborationMixin
from .engine_execution import EngineExecutionMixin
from .engine_run import EngineRunMixin, _bound_started_evidence, _epoch_text
from .errors import RequestYieldExceeded, ToolYieldExceeded
from .errors import (AuthorityGrantMismatch, Busy, Cancelled, CaptureLimitExceeded,
                      ConfigError, Denied, InfraExceeded, LimitExceeded, RunDeadlineExceeded,
                      DeadlineWrapUp, DrainYieldExceeded, MissingFinish, MizuError, ModelFailure,
                      ProtocolError)
from .fs import (canonical, digest, loads_finite, lock, mkdir, now, read_json, relative_parts,
                   safe_read, safe_write, sync_dir, write_json, PREVIEW_BYTES, READ_PAGE_CHARS,
                   text_preview, ID)
from .project import Project
from .protocol import (DRIVER_CALL_OPERATION, DRIVER_CALL_SCHEMA, DEFINITIONS,
                      operation_allowed, tool_definitions, validate)
from .report import publish
from .sandbox import Sandbox, cleanup
from .web import Web
from .web_worker import sandbox_decoder
# Deferred-fault classification belongs to the protocol owner; runtime keeps
# the established re-export seam for existing callers and tests.
from .context_protocol import INFRA_WAIT, is_deferred, is_infra_wait
from .role_state_ops import _reject_constant  # preserve the established runtime seam
from .context_lifecycle import (ContextLifecycleMixin, WRAP_UP_OPS)
from .unit_finish import ContextFinishMixin
from .unit_prompts import (_prompt_capture_limit,
                            _prompt_clock, _prompt_research_state, _prompt_run_identity,
                            _prompt_tool_surface,
                            prompt_delta_for, prompt_for, session_prompt)
from .wake_evidence import _normalized_wake_generation
from .role_admission import _role_events_due, should_run


@contextlib.contextmanager
def slot(config: Config):
    """Fail-fast slot admission, respecting older pending work (also probes)."""
    with admission(config):
        yield


#: Fixed memory bounds for run-local pre-send admission identities.
MAX_ENGINE_TOOL_INVOCATIONS = 4096
MAX_ENGINE_TOOL_ID = 256
MAX_READ_IDENTITIES = workspace_reads.MAX_READ_IDENTITIES


#: Reads of existing state are useful observation, not harness-observable progress.
OBSERVATIONAL_OPS = frozenset({
    "files", "read", "diff", "research_read", "input_history_list",
    "input_history_read",
    "command_evidence_read", "experiment_evidence_read",
    "queue_read", "queue_query", "message_read", "message_refs",
    "result_read", "report_read",
    "snapshot_note_read",
})
REPLAYABLE_READ_ARGUMENTS = {"fetch": "receipt_id", "probe": "receipt_id", "search": "result_id"}


def _is_observational_operation(operation: str, arguments: dict, result=None, deployment=None) -> bool:
    """Identify pure reads of existing data, which do not reset progress."""
    if operation == "check_job":
        if arguments.get("action") in ("list", "logs"):
            return True
        if arguments.get("action") == "result":
            return not (isinstance(result, dict) and result.get("status") in check_jobs.TERMINAL_WAKE_STATUSES)
    if operation in OBSERVATIONAL_OPS or (deployment is not None
            and deployment.is_observational_tool(operation, result)):
        return True
    replay_argument = REPLAYABLE_READ_ARGUMENTS.get(operation)
    return replay_argument is not None and replay_argument in arguments


@dataclasses.dataclass
class _SpendLedger:
    """One run's aggregate spend; Context admission holds lock through debit.

    Daily request admission runs under the same lock, before any debit, so a
    refusal leaves both ordinary and wrap-up capacity available to the caller.
    Deadlines, invocation identities and refusal state remain Context-local.
    """
    lock: object = dataclasses.field(default_factory=threading.RLock)
    request_count: int = 0
    tool_count: int = 0
    wrap_up_requests: int = 0
    wrap_up_tools: int = 0
    delegated_wrap_up_requests: int = 0
    delegated_wrap_up_tools: int = 0


def _bump_counter(context, name: str, delta: int = 1) -> int:
    """Advance one Context counter through its property seam; return the value."""
    value = getattr(context, name) + delta
    setattr(context, name, value)
    return value


def _bump_wrap_up_requests(context, delegated: bool) -> None:
    name = "delegated_wrap_up_requests" if delegated else "wrap_up_requests"
    setattr(context, name, getattr(context, name) + 1)


def _state_field(context, name: str, absent=None) -> context_protocol.Field:
    """Bind one named Context state slot for the protocol owner."""
    return context_protocol.Field(
        name, lambda: getattr(context, name, absent),
        lambda value, name=name: setattr(context, name, value), absent)


def _spend_counter(name):
    # Preserve Context's counter interface for records and driver adapters.
    # Read/modify/write admission sequences additionally hold the ledger lock.
    def get(self):
        with self._spend.lock:
            return getattr(self._spend, name)

    def set(self, value):
        with self._spend.lock:
            setattr(self._spend, name, value)

    return property(get, set)


class Context(ContextFinishMixin, ContextDriverMixin, ContextLifecycleMixin,
                ContextKernelToolsMixin,
                ContextEvidenceMixin, ContextWebToolsMixin,
                ContextCheckToolsMixin, ContextReadToolsMixin,
                ContextRoleToolsMixin,
                ContextGrantReadToolsMixin):
    request_count = _spend_counter("request_count")
    tool_count = _spend_counter("tool_count")
    wrap_up_requests = _spend_counter("wrap_up_requests")
    wrap_up_tools = _spend_counter("wrap_up_tools")
    delegated_wrap_up_requests = _spend_counter("delegated_wrap_up_requests")
    delegated_wrap_up_tools = _spend_counter("delegated_wrap_up_tools")

    def __init__(self, config: Config, project: Project, role: Role, run_dir: Path,
                 snapshot: dict, workspace: Path, *, stop: threading.Event | None = None,
                 request_child=None, goal: str | None = None,
                 reservation_view=None, spend_from: Context | None = None, draft_joiner=None):
        # Trusted host injection only; never populated from model arguments.
        self._lock_diagnostics = lock_diagnostics.capture()
        self._reservation_view = reservation_view
        self._workspace_lease = None
        self.config, self.project, self.role = config, project, role
        self.run_dir, self.snapshot, self.workspace = run_dir, snapshot, workspace
        self.goal = (project.goal if role.workspace == "write" else snapshot["goal"]) if goal is None else goal
        self.goal_digest = digest(self.goal.encode())
        # Normalized cause selected by dispatch; exposed to the unit prompt only.
        self.admission: str | None = None
        # Validated writer handoff copied from dispatch, even if an event wins.
        self.pending_next_step: str | None = None
        self.continuation_source_snapshot: str | None = None
        self.wake_generation = _normalized_wake_generation(
            project.control().get("wake_generation", ""))
        self.stop = stop or threading.Event()
        self.run_seconds = role_run_seconds(config, role)
        started = time.monotonic()
        self.deadline = started + self.run_seconds if self.run_seconds else None
        # Reserve a final logical-request window, capped to one of the
        # ordinary + wrap-up windows so short runs still do useful work.
        self.wrap_up_at = (self.deadline - min(config.limits.model_request_seconds,
                                             self.run_seconds / (role_wrap_up_requests(config, role) + 1))
                           if self.deadline is not None else None)
        self.request_deadlines: dict[tuple[int, int], float] = {}
        # Bounded aggregate activity evidence: these buckets are exclusive,
        # with joins over tools and tools over logical model-request spans.
        self._activity_origin = started
        self._activity_last = started
        self._activity_current = "other"
        self._activity_seconds: dict[str, float] = {}
        self._activity_counts: dict[str, int] = {}
        self._activity_published: str | None = None
        self._activity_operation: str | None = None
        self._activity_join: str | None = None
        self._activity_max_requests = 0
        self._activity_reaped_requests = 0
        self.request_failure_pending = False
        self.driver_activity = config.deployment.new_run_activity()
        self.transport_idle_deadline = started + config.limits.model_request_seconds
        # Never hold mutex in transport polling: handle holds it while joining.
        self.joins_idle = threading.Event()
        self.joins_idle.set()
        self.operation_active = threading.Event()
        # Mizu-owned driver channels created for this context, retained only
        # for bounded teardown proof of an in-process delegation child.
        self._driver_channels: list = []
        self.mutex = threading.RLock()
        self.hello = threading.Event()
        # Bind the aggregate, its limits and the child's wrap-up share together.
        # Keep no parent context reference: deadlines and invocation IDs are local.
        self.delegated_child = spend_from is not None
        self._spend = spend_from._spend if spend_from is not None else _SpendLedger()
        self.spend_role = (spend_from.spend_role or spend_from.role) if spend_from is not None else None
        # Provider adapters restart their local sequence for each execute;
        # scope it to the reused Context's engine invocation.
        self.execution_attempt = 0
        # Stable address of the active unit prompt in private input-history;
        # set by the shared dispatch boundary, cleared when no capture succeeds.
        self._input_history_prompt_id: str | None = None
        self.driver_checkpoint: DriverCheckpoint | None = None
        self.completed_driver_units = 0
        self.safe_point_yield_requested = False
        self.checkpoint_seal_only = False
        self._checkpoint_launch_pending = False
        self._checkpoint_driver_started = False
        self._checkpoint_invocation_attempted = False
        self._checkpoint_finish_attempted = False
        self._checkpoint_seal_error = None
        self._checkpoint_settled = False
        self._checkpoint_unit = None
        self._checkpoint_engine = None
        self.request_sequences: set[tuple[int, int]] = set()
        self.invocation_usage: dict[tuple[str, int], list[dict]] = {}
        self.durable_attempt_evidence: dict[int, dict] = {}
        self.runtime_usage: dict[tuple[int, int], dict] = {}
        self.runtime_models: dict[tuple[int, int], dict] = {}
        # IDs returned by _check_steer whose durable submission the adapter has
        # not confirmed yet. Replaced per notification batch, never accumulated.
        self._check_steer_pending: set[str] = set()
        # Exact host-generated steer texts for the pending batch, keyed by job
        # id. Replaced with the pending set per _check_steer batch so transient
        # memory stays bounded to the current notification batch; retained
        # history rows (not this dict) survive rotation. Never adapter text.
        self._check_steer_messages: dict[str, str] = {}
        # Adapter pre-send identities; never supplied by model tool arguments.
        self.engine_tool_invocations: dict[tuple[int, str], str] = {}
        # One conditional-close adapter dispatch per work unit prevents a
        # later conditional result from replacing its retained receipt.
        self.conditional_close_attempted = False
        self.progress_tool = False
        self.progress_message = False
        self.progress_input = False
        # Per-run wrap-up: which bound was reached plus the spent allowance.
        # Set by a requests/tools refusal or the reserved wall window, so the
        # unit can seal `bounded` instead of failing.
        self.bound_hit: str | None = None
        self.wrap_up_attempted = False
        self.finished: dict | None = None
        self.missing_finish_evidence: dict | None = None
        # The capture-limit cause of this unit, when the workspace could not
        # be represented, and whether a capture proved it representable
        # again. The cause reaches the writer, the run record and health; it
        # stays while it applies and is cleared when a capture succeeds.
        self.capture_limit: str | None = None
        self.capture_resolved: bool = False
        # Temporary follow-up grants do not fork an otherwise identical saved session.
        self.session_identity_capabilities: tuple[str, ...] | None = None
        # Host-only authority and permission for a reduced-grant continuation.
        self.turn_authority_role = None
        self.turn_continuation = False
        self.admission_error: str | None = None
        self.admission_exception: MizuError | None = None
        # Pending host tool refusal for this adapter invocation only. Successful
        # admission/work clears it; provider text never creates this evidence.
        self.tool_admission_exception: LimitExceeded | None = None
        self.read_content_ids: dict[str, str] = {}
        self.draft_edits: list[dict] | None = None
        self.draft_bytes = 0
        self.admission_wait = False
        # Selector failover identity for durable submissions. Retries and
        # recovery of this candidate keep the same ordinal; only a proven
        # terminal pi-durable unanswered settlement can advance it.
        self.attempt_ordinal = 0
        self.wait_manifests = {}
        self.message_acks = message_acks.UnitHandoffs()
        #: Queue facts stated in this unit's opening (queue_facts.opening).
        self.queues: list = []
        #: Newly delivered bodies and prompt-budget notices, released on an unsealed run.
        self.queue_deliveries: list[tuple[str, int]] = []
        self.queue_notices: list[tuple[str, int]] = []
        self._input_handoff_open = False
        #: Current operator-authored previews for this unit opening (queue_facts.operator_messages).
        self.operator_messages: list = []
        self._operator_messages_ready: bool = False
        self.failure_events: list = []
        self.wait_events: list = []
        self.closed = False
        # Host-only lease: set by Engine.run while its admission stack owns
        # an execution slot. Ephemeral children never lend that slot onward.
        self._slot_lease = False
        self._run_started_at = None
        self.role_cursor = None
        self.operations_stopped = threading.Event()
        self.verification: dict | None = None
        self.commentary: dict | None = None
        self.request_child = request_child
        self.draft_joiner = draft_joiner
        self.draft_cancel: threading.Event | None = None
        # Asynchronous draft jobs started by this context and not yet joined.
        # Non-empty blocks finishing and checkpoint seals; synchronous joins
        # keep using joins_idle, so driver turns never wait on draft editors.
        self._pending_drafts: dict = {}
        self.ephemeral = self.delegated_child
        self.exec_session = None
        self.sandbox = Sandbox(config, project.root, role.name, run_dir, cancel=self.tools_cancelled)
        self.web = Web(config.web, config.data / "web-cache", run_dir / "sources", role.name,
                       decoder=sandbox_decoder(config.sandbox, project.root, run_dir, role.name,
                                               cancel=self.tools_cancelled),
                       run=run_dir.name)

    def _begin_input_handoff(self) -> bool:
        """Durably mark this unit unsealed before any prompt input is consumed."""
        if self.ephemeral:
            return False
        if self._input_handoff_open:
            return True
        if not run_health.record_unsealed_unit(self.project, self.role.name, self.run_dir.name):
            return False
        self._input_handoff_open = True
        return True

    def _record_input_handoff(self, family: str, item: dict) -> None:
        """Journal root-unit wake facts before their durable delivery markers."""
        if self.ephemeral:
            # Ephemeral units have no root handoff to recover. Queue tools
            # keep their reads non-consuming rather than recording delivery
            # facts under the target role.
            return
        if not self._begin_input_handoff():
            raise Denied("Could not persist unsealed unit handoff")
        unit_handoffs.record(self.project, self.role.name, self.run_dir.name, family, item)

    def _protocol_inputs(self, operation: str, arguments: dict) -> context_protocol.ProtocolInputs:
        """Compose one host call's inputs from live gate and state holders."""
        config, spend_role = self.config, self.spend_role or self.role
        fields = context_protocol.Fields(
            usage_tail=_state_field(self, "_usage_tail"),
            request_failure_pending=_state_field(self, "request_failure_pending"),
            check_steer_seen=_state_field(self, "check_steer_seen", ()),
            check_steer_pending=_state_field(self, "_check_steer_pending"),
            check_steer_messages=_state_field(self, "_check_steer_messages"),
            bound_hit=_state_field(self, "bound_hit"),
            wrap_up_attempted=_state_field(self, "wrap_up_attempted"),
            tool_admission_exception=_state_field(self, "tool_admission_exception"),
            drain_admission_refused=_state_field(self, "drain_admission_refused"),
            request_bound_exhausted=_state_field(self, "request_bound_exhausted"),
            request_admission_refused=_state_field(self, "request_admission_refused"),
            admission_wait=_state_field(self, "admission_wait"),
            admission_error=_state_field(self, "admission_error"),
            admission_exception=_state_field(self, "admission_exception"),
        )

        def capture_check_steer(message: str, job_id: str):
            from . import input_history
            return input_history.capture_check_steer(
                self, message, job_id, source="pi-durable")

        hooks = context_protocol.Hooks(
            end_request=self.end_request,
            enter_drain_wrap_up=self.enter_drain_wrap_up,
            drain_refusal=self.drain_refusal,
            start_request=self.start_request,
            bound_message=self._bound_message,
            model_evidence=lambda: getattr(self, "model_evidence", None),
            write_json=write_json,
            read_request_count=lambda: self.request_count,
            wrap_up_request_used_limit=self._wrap_up_request_used_limit,
            add_tool_count=lambda delta: _bump_counter(self, "tool_count", delta),
            add_request_count=lambda delta: _bump_counter(self, "request_count", delta),
            add_wrap_up_requests=lambda delegated: _bump_wrap_up_requests(self, delegated),
            capture_check_steer=capture_check_steer,
            credit_check_steer=lambda key, text: check_jobs.credit_steer(self, key, text),
        )
        budget = context_protocol.BudgetInputs(
            root=config.data / "budget",
            daily=config.limits.daily_requests,
            retention_days=config.limits.retention_days,
            shared_daily=config.limits.shared_daily_requests,
            timezone=config.timezone,
            day_file_bytes=config.limits.budget_day_file_bytes,
            project_name=self.project.name,
        )
        limits = context_protocol.Limits(
            requests=role_requests_per_run(config, spend_role),
            tools=role_tools_per_run(config, spend_role),
            engine_tool_invocations=MAX_ENGINE_TOOL_INVOCATIONS,
            engine_tool_id=MAX_ENGINE_TOOL_ID,
        )
        state = context_protocol.State(
            spend=self._spend,
            runtime_usage=self.runtime_usage,
            runtime_models=self.runtime_models,
            engine_tool_invocations=self.engine_tool_invocations,
            request_sequences=self.request_sequences,
            hello=self.hello,
            usage_path=self.run_dir / "runtime-usage.jsonl",
            admission_path=self.run_dir / "admission.json",
            run_name=self.run_dir.name,
            project=self.project,
            role_name=self.role.name,
            check_job="check_job" in self.role.capabilities,
            engine_tools=self.role.engine_tools,
            delegated_child=bool(getattr(self, "delegated_child", False)),
            budget=budget,
            fields=fields,
            hooks=hooks,
        )
        return context_protocol.ProtocolInputs(
            operation=operation, arguments=arguments,
            execution_attempt=self.execution_attempt, limits=limits, state=state)

    def handle(self, operation: str, arguments: dict) -> dict:
        if not self.checkpoint_seal_only or operation != "finish":
            return self._handle(operation, arguments)
        with self.mutex:
            try:
                return self._handle(operation, arguments)
            except Exception as exc:
                # Preserve the first failed seal even if the adapter masks the
                # tool error. Neither another finish nor a normal return repairs it.
                if self._checkpoint_finish_attempted and self.finished is None and self._checkpoint_seal_error is None:
                    self._checkpoint_seal_error = exc
                raise

    def _handle(self, operation: str, arguments: dict) -> dict:
        if not isinstance(operation, str) or not isinstance(arguments, dict):
            raise Denied("Invalid operation")
        with self.config.runtime_policy(), self.mutex, lock_diagnostics.bind(self._lock_diagnostics):
            delegation_gates.check_access(self._reservation_view, self.role.name,
                                          self.snapshot, operation, arguments,
                                          deployment=self.config.deployment)
            checkpoint_protocol = self.checkpoint_seal_only and operation in ("_model_usage", "_request_done")
            if self.host_cancelled() or (self.operations_stopped.is_set() and not checkpoint_protocol):
                raise Cancelled("Run is stopped or paused")
            post_seal_done = self.finished is not None and operation == "_request_done"
            if self.wall_expired() and not post_seal_done:
                raise RunDeadlineExceeded("Whole-unit wall deadline exhausted")
            # A seal is irreversible. Refuse before admission-error bookkeeping,
            # counters, handshake or dispatch. Usage adds evidence; _request_done
            # only retires an already-admitted request timer.
            if self.finished is not None and operation not in ("_model_usage", "_request_done"):
                raise Denied("This work unit is sealed; no model requests or tools may run after finish")
            # A request timer is never renewed by bookkeeping or another
            # admission. Usage after a seal remains evidence-only.
            if self.finished is None:
                self.check_deadlines()
            self.enter_deadline_wrap_up()
            if self.checkpoint_seal_only:
                handshake = (operation == "_hello" and self._checkpoint_driver_started
                             and not self._checkpoint_invocation_attempted and not self.hello.is_set())
                if operation != "finish" and not checkpoint_protocol and not handshake:
                    raise Denied("Only finish is allowed in the checkpoint seal phase")
                if operation == "finish":
                    if (not self._checkpoint_driver_started
                            or self.invocation_admitted_attempt != self.execution_attempt
                            or self._checkpoint_finish_attempted):
                        raise Denied("Checkpoint finish requires its one admitted model unit")
                    self._checkpoint_finish_attempted = True
            self.driver_checkpoint = None
            if context_protocol.is_host_operation(operation):
                return context_protocol.handle(self._protocol_inputs(operation, arguments))
            if self.bound_hit == "drain" and not self.wrap_up_attempted:
                # Fence this transport after latching the boundary. Even a
                # wrap-up tool must wait for the reduced-grant invocation;
                # otherwise polling could reap it while that tool dispatches.
                raise Denied(self._bound_message())
            if not operation_allowed(operation, self.role.capabilities, self.config.deployment):
                raise Denied(f"Role has no capability: {operation}")
            if self.bound_hit is not None and operation not in WRAP_UP_OPS:
                raise Denied(self._bound_message())
            with self._spend.lock:
                self.tool_count += 1
                if self.bound_hit in ("deadline", "drain") or self.tool_count > role_tools_per_run(self.config, self.spend_role or self.role):
                    self.bound_hit = self.bound_hit or "tools"
                    tools_used, tools_limit = self._wrap_up_used_limit("tools")
                    if operation not in WRAP_UP_OPS or tools_used >= tools_limit:
                        refusal = LimitExceeded("Per-run tool limit exceeded")
                        if tools_used >= tools_limit:
                            if self.bound_hit == "drain":
                                refusal = DrainYieldExceeded("Drain wrap-up tool allowance exhausted")
                            elif self.bound_hit == "deadline":
                                refusal = RunDeadlineExceeded("Deadline wrap-up tool allowance exhausted")
                            elif self.wrap_up_attempted:
                                if self.bound_hit == "requests":
                                    refusal = RequestYieldExceeded("Request wrap-up tool allowance exhausted")
                                else:
                                    refusal = ToolYieldExceeded("Tool wrap-up allowance exhausted")
                        self.tool_admission_exception = refusal
                        raise refusal
                    if self.delegated_child:
                        self.delegated_wrap_up_tools += 1
                    else:
                        self.wrap_up_tools += 1
            if operation == DRIVER_CALL_OPERATION:
                validate(arguments, DRIVER_CALL_SCHEMA)
            elif operation != "finish" and not self.config.deployment.has_tool_handler(operation):
                # Seal and installed handlers validate on direct dispatch too.
                validate(arguments, DEFINITIONS[operation][1])
            self.operation_active.set()
            self._activity_change(lambda: setattr(self, "_activity_operation", operation),
                                  count="tool_call:" + operation)
            try:
                result = self.dispatch(operation, arguments)
                if operation != "finish" and not _is_observational_operation(
                        operation, arguments, result, deployment=self.config.deployment):
                    self.progress_tool = True
                self.tool_admission_exception = None
                bounded_result = tool_results.bounded(self, operation, result)
                if "input_history" in self.role.capabilities:
                    try:
                        from . import input_history as _input_history
                        _input_history.capture_tool(self, operation, bounded_result)
                    except Exception:
                        pass
                return bounded_result
            except (MizuError, ValueError, TypeError, KeyError, OSError) as exc:
                if "input_history" in self.role.capabilities:
                    try:
                        from . import input_history as _input_history
                        _input_history.capture_tool(self, operation, {"ok": False, "error": str(exc)})
                    except Exception:
                        pass
                raise
            except Exception:
                if "input_history" in self.role.capabilities:
                    try:
                        from . import input_history as _input_history
                        _input_history.capture_tool(
                            self, operation,
                            {"ok": False, "error": "Internal tool failure; inspect the run record"})
                    except Exception:
                        pass
                raise
            finally:
                # Completion of actual admitted work is not a heartbeat and
                # never resets an active request (Claude query / Codex turn).
                self.transport_idle_deadline = time.monotonic() + self.config.limits.model_request_seconds
                self._activity_change(lambda: setattr(self, "_activity_operation", None))
                self.operation_active.clear()

    def dispatch(self, op: str, args: dict) -> dict:
        # Direct host dispatch shares the handoff boundary with handle().
        with self.mutex:
            delegation_gates.check_access(self._reservation_view, self.role.name,
                                          self.snapshot, op, args,
                                          deployment=self.config.deployment)
            handler = self._DISPATCH.get(op)
            if handler is None:
                handler = self.config.deployment.tool_handlers().get(op)
            if handler is None:
                raise Denied("Unknown operation")
            result = handler(self, args)
            if op in message_acks.READS and not self.operation_active.is_set():
                self.message_acks.handoff(self.message_acks.result(self, op, result))
            return result

    def _op_read(self, args: dict) -> dict:
        return workspace_reads.op_read(
            self, args, max_identities=MAX_READ_IDENTITIES)

    def _op_edit(self, args: dict) -> dict:
        path, old, new = args["path"], args["match"], args["replacement"]
        if self.role.workspace != "write" or self.project.snapshots.excluded(path):
            raise Denied("Path is not writable")
        if not old or old == new:
            raise Denied("Edit requires a nonempty match and a change")
        if self.draft_edits is not None:
            # Exact manifest spelling prevents aliases hiding overlapping edits.
            if path not in self.snapshot["files"]:
                raise Denied("Draft edit requires an exact input path")
            size = len(canonical(args))
            if self.draft_bytes + size > self.config.limits.tool_response_bytes:
                raise LimitExceeded("Draft edits exceed tool_response_bytes")
        self.close_exec()
        maximum = self.config.limits.file_bytes
        data = safe_read(self.workspace, path, maximum)
        if digest(data) != args["content_id"]:
            raise Denied("Edit file changed; read again")
        try:
            source = data.decode("utf-8")
            start = source.find(old)
            if start < 0 or source.find(old, start + 1) >= 0:
                raise Denied("Match must occur exactly once")
            result = source.replace(old, new, 1).encode("utf-8")
        except UnicodeError:
            raise Denied("Edit requires UTF-8 text") from None
        if len(result) > maximum:
            raise LimitExceeded("Edited file exceeds file_bytes")
        safe_write(self.workspace, path, result, replace_only=True)
        if self.draft_edits is not None:
            self.draft_edits.append(dict(args))
            self.draft_bytes += size
        return {"path": path, "content_id": digest(result), "bytes": len(result)}

    def _op_report(self, args: dict) -> dict:
        self.commentary = args
        write_json(self.run_dir / "commentary.json", args)
        return {"staged": True}


    _DISPATCH = {
        "edit": _op_edit,
        "diff": ContextReadToolsMixin._op_diff, "files": ContextReadToolsMixin._op_files, "read": _op_read, "result_read": ContextReadToolsMixin._op_result_read,
        "input_history_list": ContextReadToolsMixin._op_input_history_list,
        "input_history_read": ContextReadToolsMixin._op_input_history_read,
        "command_evidence_read": ContextEvidenceMixin._op_command_evidence_read,
        "experiment_evidence_read": ContextEvidenceMixin._op_experiment_evidence_read,
        "exec": ContextReadToolsMixin._op_exec, "experiment": ContextReadToolsMixin._op_experiment,
        "verify": ContextCheckToolsMixin._op_verify, "check_job": ContextCheckToolsMixin._op_check_job,
        "fetch": ContextWebToolsMixin._op_fetch, "probe": ContextWebToolsMixin._op_probe, "search": ContextWebToolsMixin._op_search, "feed_updates": ContextWebToolsMixin._op_feed_updates,
        "snapshot_note_read": ContextGrantReadToolsMixin._op_snapshot_note_read,
        "report_read": ContextGrantReadToolsMixin._op_report_read,
        "queue_write": ContextKernelToolsMixin._op_queue_write,
        "queue_read": ContextKernelToolsMixin._op_queue_read,
        "queue_query": ContextKernelToolsMixin._op_queue_query,
        "message_read": ContextKernelToolsMixin._op_message_read,
        "message_refs": ContextKernelToolsMixin._op_message_refs,
        "queue_remove": ContextKernelToolsMixin._op_queue_remove,
        "materialize": ContextRoleToolsMixin._op_materialize,
        "driver_call": _driver_tools.op_driver_call,
        **context_join_tools.TOOLS, "report": _op_report,
        "research_read": ContextRoleToolsMixin._op_research_read, "research": ContextRoleToolsMixin._op_research,
        "finish": ContextFinishMixin._op_finish,
    }


#: Poll coordination and daemon orchestration live in daemon_runtime;
#: re-exported here to preserve the established runtime seams.
from .daemon_runtime import daemon, run_log_line


class Engine(EngineAdmissionMixin, EngineDelegationMixin, EngineCollaborationMixin,
              EngineExecutionMixin, EngineDispatchMixin, EngineRunMixin):
    def __init__(self, config: Config, *, driver=None, stop: threading.Event | None = None, ephemeral: bool = False):
        self.config = config
        self.driver = driver
        self.ephemeral = ephemeral
        self.stop = stop or threading.Event()
        self._drivers: dict[str, object] = {}
