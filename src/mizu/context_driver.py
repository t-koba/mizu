"""Context execution lifecycle: exec session, driver checkpoints and cancellation."""
from __future__ import annotations

import contextlib

from .drivers import DriverCheckpoint
from .errors import Denied


class ContextDriverMixin:
    def close_exec(self):
        # Keep a poisoned session attached: cleanup failure must not let a
        # subsequent call launch another container or publish a snapshot.
        if self.exec_session is not None:
            self.exec_session.close()
            self.exec_session = None

    def close_resources(self, lender=None):
        """Release unit resources, keeping a failed shell on the workspace owner."""
        from . import input_history
        try:
            self.close_exec()
        finally:
            if lender is not None and self.exec_session is not None:
                # The synchronous caller closed its shell before the loan and
                # still holds its dispatch mutex. It must not seal over ours.
                lender.exec_session = self.exec_session
            input_history.close_context(self)

    def persistent_execute(self, script):
        from .persistent_exec import ExecSession
        if not self.role.persistent_exec or "exec" not in self.role.capabilities:
            raise Denied("Persistent exec requires explicit role opt-in and exec grant")
        if self.exec_session is not None and self.exec_session.closed:
            self.close_exec()
        if self.exec_session is None:
            self.exec_session = ExecSession(self.sandbox, self.workspace,
                                            writable=self.role.workspace == "write")
        return self.exec_session.execute(script)

    @property
    def driver_capabilities(self):
        """Expose no ordinary operation in a claimed checkpoint seal phase."""
        return tuple(c for c in self.role.capabilities if not self.checkpoint_seal_only or c == "finish")

    def checkpoint_writer(self):
        """Recheck the effective writer and its authority at each seal boundary."""
        authority = self.turn_authority_role or self.role
        return (not self.ephemeral and self.role.workspace == authority.workspace == "write"
                and not self.role.engine_tools and not authority.engine_tools
                and "finish" in self.role.capabilities and "finish" in authority.capabilities)

    def _checkpoint_quiescent(self, engine, unit):
        return ((engine, unit) in (("claude", "query"), ("codex", "turn"))
                and not self._pending_drafts
                and self.checkpoint_writer() and self.operations_stopped.is_set()
                and not self.request_deadlines and not self.request_failure_pending
                and self.admission_error is None and self.admission_exception is None
                and not self.operation_active.is_set() and self.joins_idle.is_set())

    def begin_driver(self, engine: str, unit: str):
        """Invalidate a prior boundary before launch; a claimed one is final."""
        with self.mutex:
            if self.checkpoint_seal_only:
                self.check_deadlines(wrap_up=True)
                if (not self._checkpoint_launch_pending or not self.checkpoint_writer()
                        or (engine, unit) != (self._checkpoint_engine, self._checkpoint_unit)):
                    raise Denied("No inference in the checkpoint seal phase")
                self._checkpoint_launch_pending = False
                self._checkpoint_driver_started = True
            self.driver_checkpoint = None

    def complete_driver_checkpoint(self, engine: str, unit: str):
        """Called only after successful terminal completion AND bridge teardown.

        Query/turn completion is not a Pi model_request boundary. Engine-tool
        admission has no completion acknowledgment, so those paths fail closed.
        This records a candidate; only the configured host scheduler may consume it.
        """
        with self.mutex:
            self.driver_checkpoint = None
            quiescent = self._checkpoint_quiescent(engine, unit)
            if self.checkpoint_seal_only:
                self._checkpoint_settled = (quiescent and self._checkpoint_driver_started
                    and (engine, unit) == (self._checkpoint_engine, self._checkpoint_unit))
                return
            if not quiescent or self.finished is not None or not self.request_count:
                return
            self.driver_checkpoint = DriverCheckpoint(engine, unit, self.execution_attempt, self.request_count)
            if self.config.limits.safe_point_yield_quantum:
                self.completed_driver_units += 1

    def claim_driver_checkpoint(self, checkpoint: DriverCheckpoint):
        """Host-only, one-shot transition to finish-only, not a finish or yield.

        The caller must already own any scheduling decision. No ordinary tools
        or new inference may start after this latch, except the one host-armed
        finish-only driver unit with normal grant, budget and seal checks.
        Tokens cannot survive another dispatch, operation, attempt or restart.
        """
        with self.mutex:
            self.check_deadlines(wrap_up=True)  # stop/authority and bounds win
            if self.bound_hit is not None:
                raise Denied(self._bound_message())
            if (checkpoint is None or checkpoint is not self.driver_checkpoint
                    or checkpoint.execution_attempt != self.execution_attempt
                    or checkpoint.requests != self.request_count
                    or self.finished is not None or self.checkpoint_seal_only
                    or not self._checkpoint_quiescent(checkpoint.engine, checkpoint.unit)):
                raise Denied("No quiescent driver checkpoint")
            self.checkpoint_seal_only = True
            self._checkpoint_engine = checkpoint.engine
            self._checkpoint_unit = checkpoint.unit
            self.driver_checkpoint = None

    def abandon_drafts(self):
        # Only the parent mutates the job table, under its dispatch mutex.
        with self.mutex, contextlib.ExitStack() as cleanup:
            for job_id, job in self._pending_drafts.items():
                job.cancel.set()
                cleanup.callback(job.abandon, self, job_id)
            self._pending_drafts.clear()

    def wait_for_joins(self):
        # Explicit stop is shared with children; still drain their cleanup
        # before releasing the parent's workspace lock.
        self.joins_idle.wait()

    def cancel_operations(self):
        # Even an exited/failed parent transport must drain admitted children
        # before releasing the writer lock or cleaning up their shared tree.
        self.wait_for_joins()
        self.operations_stopped.set()
        self.close_exec()

    def tools_cancelled(self):
        return self.operations_stopped.is_set() or self.cancelled()

    def host_cancelled(self) -> bool:
        """Explicit host cancellation, distinct from the adapter run deadline."""
        if self.draft_cancel is not None and self.draft_cancel.is_set():
            return True
        control = self.project.control()
        return self.stop.is_set() or self.closed or not control.get("armed") or control.get("paused")

    def cancelled(self) -> bool:
        return self.host_cancelled() or (self.joins_idle.is_set() and self.wall_expired())
