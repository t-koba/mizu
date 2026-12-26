"""Revalidate run authority and acquire Engine admission locks."""
from __future__ import annotations

import contextlib
import shutil
import time
import uuid

from . import continuations, pending_units, delegation_gates, dispatch_evidence, lock_diagnostics, safe_point
from .admission import admission, role_exclusion
from .budget import Budget
from .config import MEBIBYTE_BYTES, Role
from .delegation_jobs import DelegationJobs, _WorkspaceLease
from .errors import Busy, Cancelled, Denied, InfraExceeded, RunDeadlineExceeded
from .fs import ID, held, mkdir, sync_dir, write_json
from .project import Project
from .wake_evidence import read_cursor


def workspace_digest(project):
    """Inspect the admitted tree without storing unpublished objects."""
    if not held(project.root / "locks" / "workspace.lock"):
        raise Denied("Workspace inspection requires writer exclusion")
    captured = project.snapshots.capture_files(project.workspace, persist=False)
    if captured["skipped"]:
        raise Denied("Cannot establish workspace identity with skipped files")
    return captured["code_digest"]


def fresh_directory(project, run_id=None):
    """Acquire evidence and cleanup authority only over a newly created run."""
    directory = project.root / "runs" / (uuid.uuid4().hex if run_id is None else run_id)
    try:
        directory.mkdir(mode=0o700, parents=True)
    except FileExistsError as exc:
        raise Denied("Run directory already exists") from exc
    return directory


def start_unit(store, intent, started):
    """Create the durable top-level start before activation or model execution."""
    if intent is not None:
        directory = continuations.require_unstarted(store, intent, started)
        mkdir(directory)
        started["continuation"] = pending_units.identity(intent)
    else:
        directory = store.root / "runs" / started["run"]
    sync_dir(directory.parent)
    write_json(directory / "started.json", started, exclusive=True)


class EngineAdmissionMixin:
    def _check_admission(self, project: Project) -> None:
        """Fresh authority and spend guards; neither selects nor consumes a request."""
        if self.stop.is_set():
            raise Busy("Run stopped before execution admission")
        control = project.control()
        if not control.get("armed") or control.get("paused"):
            raise Denied("Project is unarmed or paused")
        if control.get("draining"):
            raise Busy("Project is draining; no new runs admitted")
        usage = Budget(self.config.data / "budget", self.config.limits.daily_requests,
                       self.config.limits.retention_days,
                       self.config.limits.shared_daily_requests, self.config.timezone,
                       day_file_bytes=self.config.limits.budget_day_file_bytes).usage(project.name)
        if usage["limit"] <= usage["used"]:
            raise InfraExceeded(f"{self.config.timezone} daily model-request budget unavailable for project '{project.name}'")
        if usage["shared_limit"] > 0 and usage["shared_used"] >= usage["shared_limit"]:
            raise InfraExceeded(f"{self.config.timezone} daily model-request shared budget unavailable")
        if shutil.disk_usage(project.root).free < self.config.limits.free_disk_mb * MEBIBYTE_BYTES:
            raise InfraExceeded("Free disk space is below the configured reserve")

    def _admit(self, project: Project, role_name: str, role: Role, stack: contextlib.ExitStack,
               *, wait: bool, enqueue: bool = False, observation_sink=None, identity_sink=None) -> tuple[float, dict | None]:
        """Hold dispatch locks after FIFO admission and return elapsed time and any recovery fence."""
        resources = [role_exclusion(project.root, role_name)]
        if role.workspace == "write":
            resources.append(project.root / "locks" / "workspace.lock")
        # Only fixed configuration is known before admission. A selector's
        # eventual dispatch profile is not a hint about this queue transaction.
        hints = {"profile": None, "engine": None,
                 "profile_engine_reason": "selector_not_resolved_at_admission" if role.selector
                                          else "configured_hint_unavailable"}
        if observation_sink is not None and not role.selector:
            with contextlib.suppress(Exception):
                if isinstance(role.profile, str) and ID.fullmatch(role.profile):
                    hints = {"profile": role.profile, "engine": self.config.engine(role.profile),
                             "profile_engine_reason": None}
        def observe(row):
            observation_sink({**row, **hints})
        admission_kwargs = {
            "stop": self.stop,
            "check": lambda: self._check_admission(project),
        }
        # Ticket metadata is needed only if this request queues or a contended
        # transaction records its alternatives. Defer identity work until then.
        admission_kwargs["evidence_source_factory"] = lambda: dispatch_evidence.AdmissionSource(
            self.config, project, role, ephemeral=self.ephemeral)
        admission_kwargs["capture_choices"] = self.config.limits.queue_observations > 0
        if identity_sink is not None:
            admission_kwargs["identity_sink"] = identity_sink
        if observation_sink is not None:
            admission_kwargs["observation_sink"] = observe
        elapsed = stack.enter_context(admission(self.config, resources, wait=wait, enqueue=enqueue,
                                                **admission_kwargs))
        lock_diagnostics.phase("post-admission")
        # Trusted starts hold workspace.lock too. Recheck after admission has
        # acquired it, before safe-point inspection or any live-tree work.
        DelegationJobs.guard(project.root)
        recovery = safe_point.guard(project.snapshots, role_name) if role.workspace == "write" else None
        return elapsed, recovery

    @staticmethod
    def _activate(stack, project, role_name, run_id, started_at):
        """The role lock owns the active pointer, including across selector retries."""
        from .runtime import write_json
        path = project.root / "active" / f"{role_name}.json"
        def clear():
            with contextlib.suppress(OSError):
                path.unlink(missing_ok=True)
        stack.callback(clear)
        write_json(path, {"run": run_id, "role": role_name, "started_at": started_at})

    def _selection_retry_wait(self, context, project: Project, stack: contextlib.ExitStack,
                              selection_role: Role, role_name: str, wait_seconds: float,
                              *, next_delay=None) -> None:
        """Bounded retry wait holding no execution slot and spending nothing.

        Mechanism: releases dispatch admission (slot plus role/workspace
        locks), polls at idle_seconds with stop wake, revalidates
        authority/budget without consuming anything, then fail-fast
        re-admits. Waiting never renews deadlines, consumes budget or
        requests, or holds a slot. Budget, stop, wall/deadline or
        re-admission failure abandons the retry; the caller then drops the
        unit through the existing path for the raised error (original
        failure deferred, or the infra/authority/bound error itself).
        """
        deadline = time.monotonic() + max(0.0, wait_seconds)
        writer = selection_role.workspace == "write"
        with context.mutex:
            context._slot_lease = False
            context._admission_id = None
            if writer:
                delegation_gates.refuse_live_tree(context._reservation_view, "Writer retry")
                context.close_exec()
                before = workspace_digest(project)
        stack.close()
        idle = self.config.limits.idle_seconds
        while True:
            if self.stop.is_set() or context.host_cancelled():
                raise Cancelled("Run stopped before selection retry")
            if context.wall_expired():
                raise RunDeadlineExceeded("Whole-unit wall deadline exhausted before selection retry")
            self._check_admission(project)
            remaining = deadline - time.monotonic()
            if remaining > 0:
                self.stop.wait(min(idle, remaining))
                continue
            # A read-only preview can extend the released interval;
            # it cannot grant admission or select the dispatch profile.
            delay = next_delay() if next_delay else None
            if delay is None:
                break
            deadline = time.monotonic() + delay
        identities = []
        _, recovery = self._admit(
            project, role_name, selection_role, stack, wait=False,
            observation_sink=getattr(context, "_admission_observation_sink", None),
            identity_sink=identities.append)
        if writer:
            if (recovery is not None or project.snapshots.current_id() != context.snapshot["id"]
                    or workspace_digest(project) != before):
                raise Denied("Writer input changed during selection retry; start a new unit")
            _WorkspaceLease.bind(self, context, stack)
        elif read_cursor(project, role_name) != context.role_cursor:
            raise Denied("Observer completion changed during selection retry; start a new unit")
        if context._run_started_at is not None:
            self._activate(stack, project, role_name, context.run_dir.name, context._run_started_at)
        context._admission_id = identities[-1] if identities else None
        context._slot_lease = True
