"""Generic model-facing tools over the project's declared message queues.

Trust: capability and argument validation run before any queue I/O, including
on the direct dispatch path. The acting author is bound to the trusted Context
role; no argument can select a principal, another reader's delivery facts,
or a queue whose declaration denies that author. Queue names, message meanings and
references come only from deployment configuration; this module names none of
them.
"""
from __future__ import annotations

from .errors import Denied
from .kernel.queue_query import query_queue
from .protocol import DEFINITIONS, operation_allowed, validate


def _gate(context, operation: str, args: dict) -> None:
    if not operation_allowed(operation, context.role.capabilities, context.config.deployment):
        raise Denied(f"Role has no capability: {operation}")
    validate(args, DEFINITIONS[operation][1])


def _actor(context) -> str:
    return f"role:{context.role.name}"


def queue_write(context, args: dict) -> dict:
    _gate(context, "queue_write", args)
    options = {"refs": args.get("refs"), "deliver_at": args.get("deliver_at")}
    for key in ("id", "replaces"):
        if key in args:
            options[key] = args[key]
    return context.project.kernel_queues.append_generic(
        args["queue"], args["body"], _actor(context), **options)


def _consume(context, read, args):
    """Record root deliveries; child reads leave the role's wake pending."""
    if context.ephemeral:
        return read(actor=_actor(context), unit=None, **args)
    created = []
    try:
        return read(actor=_actor(context), unit=context.run_dir.name,
                    new_deliveries=created,
                    before_delivery=lambda queue, seq: context._record_input_handoff(
                        "deliveries", {"queue": queue, "seq": seq}), **args)
    finally:
        if created:
            context.progress_message = True
            context.queue_deliveries.extend(created)


def queue_read(context, args: dict) -> dict:
    _gate(context, "queue_read", args)
    return _consume(context, context.project.kernel_queues.read, args)


def queue_query(context, args: dict) -> dict:
    _gate(context, "queue_query", args)
    return query_queue(context.project.kernel_queues, args["queue"], _actor(context),
                       query=args.get("query", {}), cursor=args.get("cursor"))


def message_read(context, args: dict) -> dict:
    _gate(context, "message_read", args)
    return _consume(context, context.project.kernel_queues.message, args)


def message_refs(context, args: dict) -> dict:
    _gate(context, "message_refs", args)
    return _consume(context, context.project.kernel_queues.refs, args)


def queue_remove(context, args: dict) -> dict:
    _gate(context, "queue_remove", args)
    return context.project.kernel_queues.remove(args["id"], _actor(context))
