"""Consultation over retained inputs and live-workspace child execution."""
from __future__ import annotations

import contextlib
import shutil
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover - annotations only, never a runtime cycle.
    from .runtime import Context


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
    def consult(self, parent: Context, args: dict) -> dict:
        from .runtime import (Busy, ConfigError, DEFINITIONS, Denied, check_consult_role,
                              delegation_gates, text_preview, validate, write_json)

        # Direct callers must pass the same fence as Context dispatch.
        validate(args, DEFINITIONS["consult"][1])
        delegation_gates.check_access(parent._reservation_view, parent.role.name,
                                      parent.snapshot, "consult", args)
        # The child unit takes its model from each answering role's own
        # profile or selector, exactly as a scheduled run of that role would:
        # fixed profiles run directly, selector roles resolve through a
        # bounded preview (no routing consumption, no classifier inference),
        # so retry/on_error/fallback apply with no new mechanism and the model
        # is stated once on the role instead of twice (role plus allowlist).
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
        for role_name in role_names:
            if role_name not in self.config.roles:
                raise ConfigError(f"Consultation role is not configured: {role_name}")
            check_consult_role(role_name, self.config.roles[role_name])
        if not parent._slot_lease or parent.closed:
            raise Busy("Consultation requires a live admitted caller execution slot")
        reserved = parent._reservation_view is not None
        if reserved:
            # get validates the retained manifest and its content-addressed ID.
            # Never touch the parent's live execution or workspace on this path.
            snap = parent.project.snapshots.get(args["source_snapshot"])
        else:
            parent.close_exec()
            capture = parent.project.snapshots.capture_files(parent.workspace)
            snap = parent.project.snapshots.create(capture, goal=parent.goal, state=parent.snapshot["state"],
                                                  run=parent.run_dir.name, outcome="wait", summary="Consultation input")

        @self.config.runtime_policy()
        def ask(role_name: str) -> dict:
            run_dir = parent.project.root / "runs" / uuid.uuid4().hex
            return self._run_child(parent, self.config.roles[role_name], args["request"],
                                   snap, run_dir, live=False, pinned_input=reserved)

        with ThreadPoolExecutor(max_workers=self.config.limits.parallel_consults) as pool:
            results = list(pool.map(ask, role_names))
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
        from .runtime import (Busy, Denied, delegation_gates)
        from .fs import canonical, digest

        # One-shot implementation child in the caller's live workspace. The
        # caller waits holding its workspace lock, so exactly one writer
        # touches the tree; verification and publication stay with the
        # caller. The child takes grants, profile or selector, and policy
        # from the delegate role's own configuration, minus the forbidden
        # set, plus a mechanism-provided terminal finish seal that returns
        # to the caller. Spend counts against the caller's unit through the
        # shared counters; nested delegation and consultation stay disabled
        # so no spend escapes the unit.
        role = self._delegate_role(parent.role, args.get("role"))
        task = args.get("task") or ""
        if not task.strip():
            raise Denied("Delegation needs a self-contained task")
        if not parent._slot_lease or parent.closed:
            raise Busy("Delegation requires a live admitted caller execution slot")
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
            key = digest(canonical([parent.run_dir.name, role.name, task, snap["id"]]))[:32]
            return start(self, parent, key, role.name, task, snap)
        parent.close_exec()
        capture = parent.project.snapshots.capture_files(parent.workspace)
        snap = parent.project.snapshots.create(capture, goal=parent.goal, state=parent.snapshot["state"],
                                              run=parent.run_dir.name, outcome="wait", summary="Delegation input")
        run_dir = parent.project.root / "runs" / uuid.uuid4().hex
        result = self._delegate_child(parent, role, task, snap, run_dir)
        observe_child(parent, result)
        return result

    def _delegate_child(self, parent: Context, role, task: str, snap: dict, run_dir,
                        *, context_sink=None,
                        role_guard=None) -> dict:
        """One ephemeral child execution, shared by sync and in-process async."""
        from .errors import MizuError
        from .runtime import Busy, Denied, lock, now, role_exclusion, write_json

        role_name = role.name
        # The child is an invocation of its own role, so it takes that role's
        # exclusion for its whole life: a sibling cleanup cannot remove the
        # child's containers while it runs, and a role runs once at a time in
        # a project, delegated children included.
        guard = role_guard
        if guard is None:
            guard = contextlib.ExitStack()
            try:
                guard.enter_context(lock(role_exclusion(parent.project.root, role_name),
                                         blocking=False))
            except Busy as exc:
                guard.close()
                raise Denied("The delegate role is active; delegation needs the role free") from exc
        with guard:
            result = self._run_child(parent, role, task, snap, run_dir, live=True,
                                     context_sink=context_sink, started=role_guard is not None)
            if "error" in result:
                return result
            record = {"task": task, **{k: result[k] for k in (
                "role", "run", "snapshot", "profile", "answer", "status", "bound", "check_jobs") if k in result}}
            try:
                write_json(parent.run_dir / "delegations" / f"{uuid.uuid4().hex}.json", record)
            except (MizuError, OSError, TypeError, ValueError) as exc:
                # Delivery failed, not execution. Keep the one child terminal
                # record (including usage) and do not report a delivered answer.
                return {**{k: result[k] for k in ("run", "parent_run", "role", "profile", "snapshot")},
                        "status": "interrupted", "finished_at": now(), "error": str(exc)}
            return record

    def _run_child(self, parent, role, task, snap, run_dir, *, live, pinned_input=False,
                   started=False, context_sink=None):
        """Execute one admitted child. Only the live-tree caller lends write authority."""
        from .runtime import (AuthorityGrantMismatch, Cancelled, Denied,
                              DrainYieldExceeded, RequestYieldExceeded,
                              RunDeadlineExceeded, ToolYieldExceeded, Context,
                              check_jobs, cleanup, container_runtime, mkdir, now,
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
                mkdir(run_dir)
                attempt = {**identity, "started_at": now()}
                if live:
                    attempt.update(delegation=True, workspace=str(workspace))
                write_json(run_dir / "started.json", attempt)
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
                request = ("Task:\n" + task + "\n\nThis delegation returns the finish summary "
                           "to the caller; it publishes nothing.")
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
                mkdir(run_dir)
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
