"""Context nested-join dispatch: consultation and delegation join lifecycle.

These methods own the Context side of nested consultation and delegation:
they gate the join on its injected callback, mark the join active through the
Context activity accounting and restore the idle signal on exit. They are
mixed back into ``Context`` and referenced by its dispatch table, so every
``Context.method`` reference and ``patch.object(Context, ...)`` call site keeps
resolving unchanged. No behaviour, grant or default changes.
"""
from __future__ import annotations

from .errors import Denied


def _join(context, args: dict, callback, *, join: str, disabled: str) -> dict:
    """Run one nested join: gate, mark active, run, restore the idle signal."""
    if callback is None:
        raise Denied(disabled)
    context.joins_idle.clear()
    context._activity_change(lambda: setattr(context, "_activity_join", join),
                             count=f"join:{join}")
    try:
        return callback(context, args)
    finally:
        context._activity_change(lambda: setattr(context, "_activity_join", None))
        context.joins_idle.set()


class ContextJoinToolsMixin:
    def _op_consult(self, args: dict) -> dict:
        return _join(self, args, self.consult, join="consult",
                     disabled="Nested consultation is disabled")

    def _op_delegate(self, args: dict) -> dict:
        return _join(self, args, self.delegate, join="delegate",
                     disabled="Nested delegation is disabled")

    def _op_delegate_join(self, args: dict) -> dict:
        # The durable ledger, not a model-supplied identity, owns the result.
        from .delegation_async import join

        join_id = args["job_id"]
        self._activity_change(lambda: setattr(self, "_activity_join", "delegate_join"),
                              count="join:delegate")
        try:
            return join(self, join_id)
        finally:
            self._activity_change(lambda: setattr(self, "_activity_join", None))
