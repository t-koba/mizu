"""Account for nested execution separately from durable result lookup."""
from __future__ import annotations

from functools import partial

from .config import CHILD_REQUESTS
from .errors import Denied


def _request(operation, context, args):
    if context.request_child is None:
        raise Denied("Nested child requests are disabled")
    context.joins_idle.clear()
    try:
        context._activity_change(lambda: setattr(context, "_activity_join", operation),
                                 count=f"join:{operation}")
        return context.request_child(context, operation, args)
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


TOOLS = {name: partial(_request, name) for name in CHILD_REQUESTS}
TOOLS["delegate_join"] = _join
