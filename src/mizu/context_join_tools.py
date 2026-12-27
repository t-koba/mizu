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
    request = {k: v for k, v in args.items() if k != "mode"}
    kind = None if request.get("async_mode") is True else operation
    return _child_call(context, kind, context.request_child, operation, request)


def _join(context, args):
    from .delegation_async import join

    # A ledger lookup returns pending rather than waiting for execution.
    return join(context, args["job_id"])


def _draft_join(context, args):
    if context.draft_joiner is None:
        raise Denied("Nested draft joins are disabled")
    return _child_call(context, "draft_join", context.draft_joiner, args["job_id"])


def _child_call(context, kind, call, *args):
    # Protect admission from transport shutdown even for an async start,
    # but charge only calls that wait for execution to join buckets.
    context.joins_idle.clear()
    try:
        if kind is not None:
            context._activity_change(lambda: setattr(context, "_activity_join", kind),
                                     count=f"join:{kind}")
        return call(context, *args)
    finally:
        if kind is not None:
            context._activity_change(lambda: setattr(context, "_activity_join", None))
        context.joins_idle.set()


TOOLS = {"child": _request, "delegate_join": _join, "draft_join": _draft_join}
