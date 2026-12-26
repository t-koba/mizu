"""Consultation over retained inputs and live-workspace child execution."""
from __future__ import annotations

import contextlib
import shutil
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover - annotations only, never a runtime cycle.
    from .runtime import Context


def child_directory(parent, run_id=None):
    """Claim the run before any child evidence write or cleanup scope."""
    from .errors import Denied

    directory = parent.project.root / "runs" / (uuid.uuid4().hex if run_id is None else run_id)
    try:
        directory.mkdir(mode=0o700)
    except FileExistsError as exc:
        raise Denied("Child run directory already exists") from exc
    return directory


def child_start(parent, role, snap, run_dir, *, live):
    from .runtime import now, write_json

    attempt = {"run": run_dir.name, "parent_run": parent.run_dir.name,
               "role": role.name, "snapshot": snap["id"], "profile": role.profile,
               "started_at": now()}
    if live:
        attempt.update(delegation=True, workspace=str(parent.workspace))
    write_json(run_dir / "started.json", attempt)
    return attempt


def delegate_guard(parent, role):
    from .runtime import Busy, Denied, lock, role_exclusion

    guard = contextlib.ExitStack()
    try:
        guard.enter_context(lock(role_exclusion(parent.project.root, role.name), blocking=False))
    except Busy as exc:
        raise Denied("The delegate role is active; delegation needs the role free") from exc
    return guard


def _capture_input(parent: Context, kind: str):
    """Only for admitted callers with no outstanding workspace loan."""
    parent.close_exec()
    store = parent.project.snapshots
    return store.create(store.capture_files(parent.workspace), goal=parent.goal,
                        state=parent.snapshot["state"], run=parent.run_dir.name,
                        outcome="wait", summary=f"{kind} input")


def observe_child(parent: Context, result: dict, *, job_id=None):
    """Report only the caller-visible result, never task, state or error details."""
    if not parent.role.child_queue:
        return
    body = {key: result[key] for key in ("role", "run", "snapshot", "status")}
    body["parent_run"] = parent.run_dir.name
    if "answer" in result:
        body["summary"] = result["answer"]
    if job_id is not None:
        body["job_id"] = job_id
    # As for top-level observations, delivery is not execution authority.
    with contextlib.suppress(Exception):
        parent.project.kernel_queues.append(parent.role.child_queue, body, "host")


class EngineCollaborationMixin:
    def _check_lender(self, parent: Context, operation: str) -> None:
        from .errors import Busy, Denied

        if not parent._slot_lease or parent.closed or parent.finished is not None:
            raise Busy(f"{operation} requires a live admitted caller execution slot")
        if parent.config is not self.config or operation not in parent.role.capabilities:
            raise Denied(f"Child invocation requires the admitted caller's {operation} grant")

    def consult(self, parent: Context, args: dict) -> dict:
        from .runtime import (DEFINITIONS, Denied,
                              delegation_gates, text_preview, validate, write_json)

        # Direct callers must pass the same fence as Context dispatch.
        validate(args, DEFINITIONS["consult"][1])
        delegation_gates.check_access(parent._reservation_view, parent.role.name,
                                      parent.snapshot, "consult", args)
        if args.get("roles") is not None and args.get("role"):
            raise Denied("Consultation takes roles or role, not both")
        if args.get("roles") is not None:
            role_names = list(args.get("roles") or [])
            if (not role_names or len(set(role_names)) != len(role_names)
                    or any(not isinstance(n, str) for n in role_names)):
                raise Denied("Consultation requires unique answering roles")
        else:
            single = args.get("role") or getattr(self.config, "consult_role", "")
            if not single:
                raise Denied("Consultation role requires explicit roles or a configured consult_role")
            role_names = [single]
        roles = [self._child_role(name) for name in role_names]
        self._check_lender(parent, "consult")
        reserved = parent._reservation_view is not None
        if reserved:
            # get validates the retained manifest and its content-addressed ID.
            # Never touch the parent's live execution or workspace on this path.
            snap = parent.project.snapshots.get(args["source_snapshot"])
        else:
            snap = _capture_input(parent, "Consultation")

        @self.config.runtime_policy()
        def ask(role) -> dict:
            run_dir = child_directory(parent)
            return self._run_child(parent, role, args["request"],
                                   snap, run_dir, live=False, pinned_input=reserved)

        with ThreadPoolExecutor(max_workers=self.config.limits.parallel_consults) as pool:
            results = list(pool.map(ask, roles))
        record = {"snapshot": snap["id"], "question": args["request"], "roles": role_names,
                  "answers": [{k: r[k] for k in ("run", "role", "profile", "error") if k in r}
                              for r in results]}
        write_json(parent.run_dir / "consultations" / f"{uuid.uuid4().hex}.json", record)
        answers = []
        for result in results:
            observe_child(parent, result)
            answer = {k: result[k] for k in ("run", "role", "profile", "snapshot", "answer") if k in result}
            if "error" in result:
                answer["error"], answer["error_truncated"] = text_preview(result["error"], 2048)
            answers.append(answer)
        return {**record, "answers": answers}

    def delegate(self, parent: Context, args: dict) -> dict:
        from .runtime import DEFINITIONS, Denied, delegation_gates, validate

        validate(args, DEFINITIONS["delegate"][1])

        role = self._child_role(args.get("role"), lender=parent.role)
        task = args.get("task") or ""
        if not task.strip():
            raise Denied("Delegation needs a self-contained task")
        self._check_lender(parent, "delegate")
        delegation_gates.refuse_live_tree(parent._reservation_view, "Delegation capture")
        if args.get("async_mode") is True:
            # Opt-in only, and the caller must be able to join what it starts:
            # refuse before any reservation or child launch when the grant is
            # absent, never leaving an unjoinable child holding the tree.
            if "delegate_join" not in parent.role.capabilities:
                raise Denied("Async delegation requires the delegate_join capability")
            # The durable reservation pins the caller's own admitted snapshot;
            # no extra live capture competes with the child. The default path
            # below stays byte-for-byte synchronous.
            from .delegation_async import start
            snap = parent.snapshot
            return start(self, parent, parent.run_dir.name, role.name, task, snap)
        snap = _capture_input(parent, "Delegation")
        with delegate_guard(parent, role):
            result, _ = self._delegate_child(parent, role, task, snap, child_directory(parent))
        observe_child(parent, result)
        return result

    def _delegate_child(self, parent: Context, role, task: str, snap: dict, run_dir,
                        *, started=False, context_sink=None) -> tuple[dict, str]:
        """Return the delivery record and the independent child execution outcome."""
        from .errors import MizuError
        from .runtime import now, write_json

        result = self._run_child(parent, role, task, snap, run_dir, live=True,
                                 context_sink=context_sink, started=started)
        if "error" in result:
            return result, "failed"
        record = {"task": task, **{k: result[k] for k in (
            "role", "run", "snapshot", "profile", "answer", "status", "bound", "check_jobs") if k in result}}
        try:
            write_json(parent.run_dir / "delegations" / f"{uuid.uuid4().hex}.json", record)
        except (MizuError, OSError, TypeError, ValueError) as exc:
            # Delivery failed, not execution. Keep the one child terminal
            # record (including usage) and do not report a delivered answer.
            return {**{k: result[k] for k in ("run", "parent_run", "role", "profile", "snapshot")},
                    "status": "interrupted", "finished_at": now(), "error": str(exc)}, "succeeded"
        return record, "succeeded"

    def _run_child(self, parent, role, task, snap, run_dir, *, live, pinned_input=False,
                   started=False, context_sink=None):
        """Execute one admitted child. Only the live-tree caller lends write authority."""
        from .runtime import (AuthorityGrantMismatch, Cancelled, Denied,
                              DrainYieldExceeded, RequestYieldExceeded,
                              RunDeadlineExceeded, ToolYieldExceeded, Context,
                              check_jobs, cleanup, container_runtime, now,
                              prompt_for, write_json)

        workspace = parent.workspace if live else run_dir / "input"
        kind = "Delegation" if live else "Consultation"
        identity = {"run": run_dir.name, "parent_run": parent.run_dir.name,
                    "role": role.name, "snapshot": snap["id"],
                    "profile": role.profile}
        ctx = None
        try:
            # Async launch already recorded the exclusively created run with
            # its validated profile before claiming the reservation.
            if not started:
                attempt = child_start(parent, role, snap, run_dir, live=live)
                if role.selector:
                    route = snap if pinned_input else parent.project.snapshots.get()
                    role = self._child_profile(parent.project, role, route)
                    identity["profile"] = role.profile
                    write_json(run_dir / "started.json", {**attempt, "profile": role.profile})
            if not live:
                parent.project.snapshots.materialize(snap, workspace, durable=False)
            driver = self.resolve(role.profile)
            if live and getattr(driver, "requires_sandbox", True) and any(
                    c in role.capabilities for c in ("exec", "experiment", "verify")):
                container_runtime(self.config)
                cleanup(self.config, parent.project.root, role.name, owner=True)
            ctx = Context(self.config, parent.project, role, run_dir, snap, workspace,
                          stop=parent.stop, goal=parent.goal)
            ctx.ephemeral = True
            ctx.parent_run = parent.run_dir.name
            ctx.dispatch_class = "delegate" if live else "consult"
            if live:
                ctx.consult = None
                ctx.spend_role = parent.role
                ctx.delegated_child = True
                ctx._spend = parent._spend
                if context_sink is not None:
                    context_sink(ctx)
                request = "Task:\n" + task
            else:
                request = "Request:\n" + task
            try:
                model = self._execute(ctx, driver, prompt_for(ctx) + "\n\n" + request, profile=role.profile)
            finally:
                # Only shared spend bounds constrain the caller's seal.
                if live and ctx.bound_hit != "deadline":
                    parent.bound_hit = parent.bound_hit or ctx.bound_hit
            if ctx.host_cancelled() or (ctx.finished is None and ctx.cancelled()):
                raise Cancelled(f"{kind} cancelled before completion")
            if ctx.finished is None:
                raise Denied(f"{kind} did not finish")
            result = {**identity, "status": "completed", "finished_at": now(),
                      "answer": ctx.finished["summary"], "model": model, **ctx.run_evidence()}
            if "bound" in ctx.finished:
                result.update(status="bounded", bound=ctx.finished["bound"])
            if live:
                result["check_jobs"] = [j for j in check_jobs.list_jobs(parent.project, parent.role.name)
                                        if j["run"] == run_dir.name]
            write_json(run_dir / ("delegation.json" if live else "consultation.json"), result)
            return result
        except Exception as exc:
            bound = next((kind for error, kind in (
                (RunDeadlineExceeded, "deadline"), (RequestYieldExceeded, "requests"),
                (ToolYieldExceeded, "tools"), (DrainYieldExceeded, "drain"),
                (AuthorityGrantMismatch, "authority")) if isinstance(exc, error)), None)
            result = {**identity, "status": "bounded" if bound is not None else "interrupted",
                      **({"bound": bound} if bound is not None else {}),
                      "finished_at": now(), "error": str(exc)}
            if ctx is not None:
                result.update(ctx.run_evidence())
                if hasattr(ctx, "model_evidence"):
                    result["model"] = ctx.model_evidence
            try:
                write_json(run_dir / "error.json", result)
            except (OSError, ValueError, TypeError, AttributeError):
                pass
            return result
        finally:
            try:
                if ctx is not None:
                    from . import input_history
                    ctx.closed = True
                    ctx.close_exec()
                    input_history.close_context(ctx)
            finally:
                if not live:
                    shutil.rmtree(workspace, ignore_errors=True)
