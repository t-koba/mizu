"""Account for nested execution separately from durable result lookup."""
from __future__ import annotations

from .config import CHILD_REQUESTS
from .errors import Denied


def _request(context, args):
    if context.request_child is None:
        raise Denied("Nested child requests are disabled")
    operation = args.get("mode") if isinstance(args, dict) else None
    if not isinstance(operation, str) or operation not in CHILD_REQUESTS or operation not in context.role.capabilities:
        raise Denied("Child mode not granted")
    context.joins_idle.clear()
    try:
        context._activity_change(lambda: setattr(context, "_activity_join", operation),
                                 count=f"join:{operation}")
        return context.request_child(context, operation, {k: v for k, v in args.items() if k != "mode"})
    finally:
        context._activity_change(lambda: setattr(context, "_activity_join", None))
        context.joins_idle.set()


def _join(context, args):
    from .delegation_async import join

    context._activity_change(lambda: setattr(context, "_activity_join", "delegate_join"),
                             count="join:delegate")
    try:
        return join(context, args["job_id"])
    finally:
        context._activity_change(lambda: setattr(context, "_activity_join", None))


TOOLS = {"child": _request, "delegate_join": _join}
