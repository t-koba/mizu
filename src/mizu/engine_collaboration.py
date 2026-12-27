"""Consultation over retained inputs and live-workspace child execution."""
from __future__ import annotations

import contextlib
import contextvars
import shutil
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

from . import platform
from .admission import admission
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


def _draft_response(snapshot, roles, results):
    response = {"snapshot": snapshot, "roles": roles, "answers": results}
    seen, conflicts = set(), set()
    for answer in results:
        paths = {edit["path"] for edit in answer.get("edits", ())}
        conflicts.update(seen & paths)
        seen.update(paths)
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


def deliver_children(parent: Context, request: str, results: list[dict]) -> list[dict]:
    """Cite all returned children, including failures, without copying their text."""
    from .errors import MizuError
    from .runtime import write_json

    links = [{k: r[k] for k in ("run", "role", "profile", "status", "bound") if k in r}
             for r in results]
    try:
        write_json(parent.run_dir / "children" / f"{uuid.uuid4().hex}.json",
                   {"snapshot": results[0]["snapshot"], "request": request, "answers": links})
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
            validate(args, child_schema((mode.grant,),
                                          "delegate_join" in parent.role.capabilities or mode.draft))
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
            return _draft_response(snap["id"], [r.name for r in roles], results)
        return {"snapshot": snap["id"], "roles": [r.name for r in roles], "answers": results}

    def _start_draft(self, parent, mode, roles, task):
        """Launch editors on private copies without waiting; the join owns delivery.

        In-process only: threads and slot leases die with this Engine. The
        caller cannot finish while a job is pending. A job whose parent
        closed first is dropped when its editors end; the child run records
        remain evidence, but their edits are never returned unjoined.
        """
        project = parent.project
        with contextlib.ExitStack() as acquired:
            for _ in roles:
                acquired.enter_context(admission(self.config, stop=parent.stop,
                                                  check=lambda: self._check_admission(project)))
            snap = _capture_input(parent, mode.label)
            job_id = uuid.uuid4().hex
            job = {"id": job_id, "parent": parent, "task": task,
                   "snapshot": snap["id"], "roles": [role.name for role in roles],
                   "replies": [None] * len(roles), "remaining": len(roles),
                   "done": threading.Event(), "lock": threading.Lock(),
                   "abandoned": False, "cleaned": False,
                   "slots": acquired.pop_all()}
            with self._draft_lock:
                self._draft_jobs[job_id] = job
            parent._pending_drafts.add(job_id)
            try:
                for index, role in enumerate(roles):
                    threading.Thread(target=self._run_async_draft,
                                     args=(job, index, parent, role, task, snap, mode),
                                     daemon=True).start()
            except BaseException:
                with self._draft_lock:
                    self._draft_jobs.pop(job_id, None)
                parent._pending_drafts.discard(job_id)
                job["slots"].close()
                raise
            return {"job_id": job_id, "snapshot": snap["id"],
                    "roles": job["roles"], "status": "running"}

    def _run_async_draft(self, job, index, parent, role, task, snap, mode):
        run_dir = None
        try:
            run_dir = fresh_directory(parent.project)

            @self.config.runtime_policy()
            def execute():
                return self._run_child(parent, role, task, snap, run_dir, mode)

            job["replies"][index] = contextvars.Context().run(execute)
        except Exception as exc:
            identity = (child_identity(parent, run_dir, role.name, role.profile, snap["id"])
                        if run_dir is not None else
                        {"run": "unknown", "role": role.name, "profile": role.profile,
                         "snapshot": snap["id"]})
            job["replies"][index] = child_reply({**identity, "status": "interrupted",
                                                  "error": str(exc)})
        finally:
            with job["lock"]:
                job["remaining"] -= 1
                last = job["remaining"] == 0
                if last:
                    job["done"].set()
                    job["abandoned"] = (job["abandoned"] or parent.closed
                                        or parent.finished is not None)
            if last and job["abandoned"]:
                self._finish_draft_job(job)

    def join_draft(self, parent, job_id):
        """Wait for one pending draft fan-out and deliver its ordered result."""
        from .runtime import Denied

        with parent.mutex:
            with self._draft_lock:
                job = self._draft_jobs.get(job_id)
            if job is None or job["parent"] is not parent:
                raise Denied("Unknown draft job")
            job["done"].wait()
            results = deliver_children(parent, job["task"], job["replies"])
            for result in results:
                observe_child(parent, result)
            response = _draft_response(job["snapshot"], job["roles"], results)
            self._finish_draft_job(job)
            return response

    def _finish_draft_job(self, job):
        """Release one joined or abandoned job's pending mark and slots, once."""
        with job["lock"]:
            if job["cleaned"]:
                return
            job["cleaned"] = True
        parent = job["parent"]
        with parent.mutex:
            parent._pending_drafts.discard(job["id"])
        with self._draft_lock:
            self._draft_jobs.pop(job["id"], None)
        job["slots"].close()

    def abandon_drafts(self, parent):
        """Mark every pending job of a sealing parent abandoned."""
        with parent.mutex:
            pending = tuple(parent._pending_drafts)
        for job_id in pending:
            self._abandon_draft(parent, job_id)

    def _abandon_draft(self, parent, job_id):
        """Mark a job abandoned at parent seal/teardown; finish it when editors end."""
        with self._draft_lock:
            job = self._draft_jobs.get(job_id)
        if job is None or job["parent"] is not parent:
            return
        with job["lock"]:
            job["abandoned"] = True
            last = job["remaining"] == 0
        if last:
            self._finish_draft_job(job)

    def _run_child(self, parent, role, task, snap, run_dir, mode, *, identity=None, context_sink=None):
        """Execute one admitted child. Only the live-tree caller lends write authority."""
        from .runtime import (AuthorityGrantMismatch, Cancelled, Denied,
                              DrainYieldExceeded, RequestYieldExceeded,
                              RunDeadlineExceeded, ToolYieldExceeded, Context,
                              cleanup, container_runtime, now,
                              prompt_for, write_json)

        live = mode.live
        workspace = parent.workspace if live else run_dir / "input"
        kind = mode.label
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
            if not live:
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
                if not live:
                    shutil.rmtree(workspace, ignore_errors=True)
