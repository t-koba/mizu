"""Consultation over retained inputs and live-workspace child execution."""
from __future__ import annotations

import contextlib
import contextvars
import shutil
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, NamedTuple

from . import platform
from .admission import admission, session_exclusion
from .fs import shared_lock
from .engine_admission import fresh_directory

if TYPE_CHECKING:  # pragma: no cover - annotations only, never a runtime cycle.
    from .runtime import Context


def driver_teardown(context):
    """Native evidence for returning changes from an implementation child."""
    channels = tuple(context._driver_channels) if context is not None else ()
    return {
        "drivers_quiescent": all(channel.quiescent is True for channel in channels),
        "process_groups_absent": all(platform.process_group_absent(channel.process) for channel in channels),
    }


def child_identity(parent, run_dir, role, profile, snapshot):
    return {"run": run_dir.name, "parent_run": parent.run_dir.name,
            "role": role, "snapshot": snapshot, "profile": profile}


def child_start(parent, run_dir, identity, *, live):
    from .runtime import now, write_json

    attempt = {**identity, "started_at": now()}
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


class _Draft(NamedTuple):
    task: str
    snapshot: str
    roles: list[str]
    futures: list
    cancel: threading.Event
    resources: contextlib.ExitStack

    def abandon(self, parent, job_id):
        self.resources.close()  # Drain before inspecting any terminal replies.
        # A failed launch may have no run to cite. Never invent an identity
        # or mask the parent failure with a second exception from a future.
        replies = [f.result() for f in self.futures if not f.cancelled() and f.exception() is None]
        if replies:
            deliver_children(parent, self.task, replies, job_id=job_id, abandoned=True)


def _draft_response(snapshot, roles, results, parent=None):
    response = {"snapshot": snapshot, "roles": roles, "answers": results}
    seen, conflicts, bases = set(), set(), {}
    for answer in results:
        paths = set()
        for edit in answer.get("edits", ()):
            path = edit["path"]
            paths.add(path)
            # Later edits to this path carry intermediate, not captured, ids.
            bases.setdefault(path, edit["content_id"])
        conflicts.update(seen & paths)
        seen.update(paths)
    if parent is not None:
        from .errors import MizuError
        from .workspace_reads import current_content_id

        for path, content_id in bases.items():
            try:
                current = current_content_id(parent, path)
            except (MizuError, OSError):
                conflicts.add(path)
            else:
                if current != content_id:
                    conflicts.add(path)
    response["conflicts"] = sorted(conflicts)
    return response


def child_reply(result: dict) -> dict:
    """Project terminal evidence onto the child tool's wire fields."""
    from .fs import text_preview

    reply = {key: result[key] for key in ("run", "role", "profile", "snapshot", "status")}
    if result.get("bound") is not None:
        reply["bound"] = result["bound"]
    if "error" in result:
        reply["error"], reply["error_truncated"] = text_preview(result["error"], 2048)
    else:
        reply["answer"] = result["answer"]
        if "edits" in result:
            reply["edits"] = result["edits"]
    return reply


def deliver_children(parent: Context, request: str, results: list[dict], *,
                     job_id=None, abandoned=False) -> list[dict]:
    """Cite all returned children, including failures, without copying their text."""
    from .errors import MizuError
    from .runtime import write_json

    links = [{k: r[k] for k in ("run", "role", "profile", "status", "bound") if k in r}
             for r in results]
    record = {"snapshot": results[0]["snapshot"], "request": request, "answers": links}
    if abandoned:
        record["abandoned"] = True
    try:
        write_json(parent.run_dir / "children" / f"{job_id or uuid.uuid4().hex}.json", record)
    except (MizuError, OSError, TypeError, ValueError) as exc:
        # Delivery failed, not execution. Preserve each child's terminal
        # record and usage, but do not return any unlinked answers.
        return [child_reply({**r, "status": "interrupted", "error": str(exc), "bound": None})
                for r in results]
    return results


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
    parent.project.observe_run(parent.config, parent.role, "child_queue", body)


class EngineCollaborationMixin:
    def request_child(self, parent: Context, operation: str, args: dict) -> dict:
        """Serialize even direct requests with lease revocation and workspace handoff."""
        from .config import child_mode
        from .protocol import child_schema
        from .runtime import Busy, Denied, delegation_gates, validate

        with parent.mutex:
            mode = child_mode(operation, isinstance(args, dict) and args.get("async_mode") is True)
            validate(args, child_schema((mode.grant,), "delegate_join" in parent.role.capabilities))
            if mode.live:
                delegation_gates.refuse_live_tree(parent._reservation_view, "Delegation capture")
            else:
                delegation_gates.check_access(parent._reservation_view, parent.role.name,
                                              parent.snapshot, "child", {"mode": operation, **args},
                                              deployment=parent.config.deployment)
            task = args["request"]
            if not task.strip():
                raise Denied("Child execution needs a nonblank request")
            names = args.get("roles", (None,))
            roles = [mode.target(self.config, parent.role, name) for name in names]
            if not parent._slot_lease or parent.closed or parent.finished is not None:
                raise Busy(f"{operation} requires a live admitted caller execution slot")
            if parent.config is not self.config:
                raise Denied("Child invocation requires the admitting configuration")
            mode.owner(self.config, parent.project, parent.role.name, parent.role)
            if mode.asynchronous:
                from .delegation_async import start
                return start(self, parent, parent.run_dir.name, roles[0].name, task, parent.snapshot)
            if mode.draft:
                # Like a consultation the caller waits and lends its slot.
                # Additional editors use FIFO admission, never pending tickets.
                roles = [self._child_profile(parent.project, role, parent.snapshot) for role in roles]
                if any(self.config._raw_profile(role.profile)["mcp_servers"] for role in roles):
                    raise Denied("Draft children cannot use MCP servers")
                if args.get("async_mode") is True:
                    return self._start_draft(parent, mode, roles, task)
                with contextlib.ExitStack() as slots:
                    for _ in roles[1:]:
                        slots.enter_context(admission(self.config, stop=parent.stop,
                                                      check=lambda: self._check_admission(parent.project)))
                    return self._sync_children(parent, mode, roles, task, None)
            return self._sync_children(parent, mode, roles, task, args.get("source_snapshot"))

    def _sync_children(self, parent, mode, roles, task, source):
        if parent._reservation_view is not None:
            # Only a pinned isolated request passed the reservation gate.
            snap = parent.project.snapshots.get(source)
        else:
            snap = _capture_input(parent, mode.label)

        @self.config.runtime_policy()
        def execute(role):
            return self._run_child(parent, role, task, snap, fresh_directory(parent.project), mode)

        def isolated(role):
            # Don't inherit caller-local lock reuse, even when running inline.
            return contextvars.Context().run(execute, role)

        with delegate_guard(parent, roles[0]) if mode.live else contextlib.nullcontext():
            workers = len(roles) if mode.draft else min(len(roles), self.config.limits.parallel_consults)
            if mode.live:
                replies = [execute(roles[0])]
            elif workers == 1:
                replies = list(map(isolated, roles))
            else:
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    replies = list(pool.map(isolated, roles))
            results = deliver_children(parent, task, replies)
        for result in results:
            observe_child(parent, result)
        if mode.live:
            return results[0]
        if mode.draft:
            return _draft_response(snap["id"], [r.name for r in roles], results, parent)
        return {"snapshot": snap["id"], "roles": [r.name for r in roles], "answers": results}

    def _start_draft(self, parent, mode, roles, task):
        """The caller owns the editors and leases until join or cancellation."""
        with contextlib.ExitStack() as resources:
            for _ in roles:
                resources.enter_context(admission(self.config, stop=parent.stop,
                    check=lambda: self._check_admission(parent.project)))
            snap = _capture_input(parent, mode.label)
            cancel = threading.Event()

            @self.config.runtime_policy()
            def execute(role):
                return self._run_child(parent, role, task, snap, fresh_directory(parent.project),
                                       mode, draft_cancel=cancel)

            # LIFO: even partial submission failure signals cancellation, drains
            # every started editor, then releases the admission slots.
            pool = resources.enter_context(ThreadPoolExecutor(max_workers=len(roles)))
            resources.callback(cancel.set)
            futures = [pool.submit(contextvars.Context().run, execute, role) for role in roles]
            job_id = uuid.uuid4().hex
            names = [role.name for role in roles]
            parent._pending_drafts[job_id] = _Draft(task, snap["id"], names, futures,
                                                    cancel, resources.pop_all())
            return {"job_id": job_id, "snapshot": snap["id"], "roles": names, "status": "running"}

    def join_draft(self, parent, job_id):
        from .runtime import Denied

        with parent.mutex:
            job = parent._pending_drafts.pop(job_id, None)
            if job is None:
                raise Denied("Unknown draft job")
            with job.resources:
                replies = [future.result() for future in job.futures]
            results = deliver_children(parent, job.task, replies, job_id=job_id)
            for result in results:
                observe_child(parent, result)
            return _draft_response(job.snapshot, job.roles, results, parent)

    def _run_child(self, parent, role, task, snap, run_dir, mode, *, identity=None, context_sink=None,
                   draft_cancel=None):
        """Execute one admitted child. Only the live-tree caller lends write authority."""
        from .runtime import (AuthorityGrantMismatch, Cancelled, Denied,
                              DrainYieldExceeded, RequestYieldExceeded,
                              RunDeadlineExceeded, ToolYieldExceeded, Context,
                              cleanup, container_runtime, now,
                              prompt_for, write_json)

        live = mode.live
        workspace = parent.workspace if live else run_dir / "input"
        kind = mode.label
        resources = contextlib.ExitStack()
        ctx = None
        try:
            # Async launch passes the identity it recorded before runner claim.
            if identity is None:
                identity = child_identity(parent, run_dir, role.name, role.profile, snap["id"])
                attempt = child_start(parent, run_dir, identity, live=live)
                if role.selector:
                    # Fresh captures identify files, not published routing
                    # recommendations. A reservation pins its own source.
                    route = snap if parent._reservation_view is not None else parent.snapshot
                    role = self._child_profile(parent.project, role, route)
                    write_json(run_dir / "started.json", {**attempt, "profile": role.profile})
                    identity["profile"] = role.profile
            if "queues" in role.capabilities and not live:
                resources.enter_context(delegate_guard(parent, role))
            if not live:
                resources.callback(shutil.rmtree, workspace, ignore_errors=True)
                # Input history has a separate role-level exclusion.
                if "input_history" in role.capabilities:
                    resources.enter_context(shared_lock(
                        session_exclusion(parent.project.root, role.name), blocking=False))
                parent.project.snapshots.materialize(snap, workspace, durable=False)
            driver = self.resolve(role.profile)
            if live and getattr(driver, "requires_sandbox", True) and any(
                    c in role.capabilities for c in ("exec", "experiment", "verify")):
                container_runtime(self.config)
                cleanup(self.config, parent.project.root, role.name, owner=True)
            ctx = Context(self.config, parent.project, role, run_dir, snap, workspace,
                          stop=parent.stop, goal=parent.goal, spend_from=parent if live or mode.draft else None)
            if mode.draft:
                ctx.draft_edits = []
                ctx.draft_cancel = draft_cancel
                if ctx.host_cancelled():
                    raise Cancelled("Draft cancelled before launch")
            ctx.ephemeral = True
            ctx.parent_run = parent.run_dir.name
            ctx.dispatch_class = mode.grant
            if context_sink is not None:
                context_sink(ctx)
            request = ("Task:\n" if live else "Request:\n") + task
            if mode.draft:
                request = "Private draft copy. Successful edits return to the caller for review.\n" + request
            try:
                model = self._execute(ctx, driver, prompt_for(ctx) + "\n\n" + request, profile=role.profile)
            finally:
                # Only shared spend bounds constrain the caller's seal.
                if ctx.delegated_child and ctx.bound_hit not in (None, "deadline"):
                    with ctx._spend.lock:
                        parent.bound_hit = parent.bound_hit or ctx.bound_hit
            if ctx.host_cancelled() or (ctx.finished is None and ctx.cancelled()):
                raise Cancelled(f"{kind} cancelled before completion")
            if ctx.finished is None:
                raise Denied(f"{kind} did not finish")
            result = {**identity, "status": "completed", "finished_at": now(),
                      "answer": ctx.finished["summary"], "model": model, **ctx.run_evidence()}
            if "bound" in ctx.finished:
                result.update(status="bounded", bound=ctx.finished["bound"])
            elif mode.draft:
                if not all(driver_teardown(ctx).values()):
                    raise Denied("Draft driver teardown is unconfirmed")
                result["edits"] = ctx.draft_edits
            write_json(run_dir / "child.json", result)
            return child_reply(result)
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
            return child_reply(result)
        finally:
            try:
                if ctx is not None:
                    ctx.closed = True
                    ctx.close_resources(parent if live and not mode.asynchronous else None)
            finally:
                resources.close()
