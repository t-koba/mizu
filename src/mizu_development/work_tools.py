"""Development work tools registered directly in the host dispatch table."""
from __future__ import annotations

from mizu.errors import Denied
from mizu.protocol import grant_aware_definition, operation_allowed, validate
from mizu.work_items import _history_decl

from . import open_pages, queue_reply_waits, work_rows

_CLOSED_FILTERS = ("status", "origin", "closed_after", "closed_before")


def check_request(context, operation, args):
    config, project = context.config, context.project
    if config.work_tools != project.config.work_tools:
        raise Denied("Work tool contracts changed")
    for source in (config, project.config, project.work_items):
        _history_decl(source.queues)
    _, schema = grant_aware_definition(operation, context.role.capabilities, config)
    validate(args, schema)


def ready(context, args: dict) -> dict:
    if not operation_allowed("ready_work_read", context.role.capabilities):
        raise Denied("Ready-work read requires a work capability")
    check_request(context, "ready_work_read", args)
    page = context.project.work_items.page_ready(
        limit=args.get("limit", 25), role_name=context.role.name)
    # Only the opening page records the delivered ready-set signature.
    return open_pages.ready_work_projection(page)


def _check_item(context, operation, args):
    if not operation_allowed(operation, context.role.capabilities):
        raise Denied(f"Role has no capability: {operation}")
    check_request(context, operation, args)


def read(context, args: dict) -> dict:
    _check_item(context, "work_items_read", args)
    closed = args.get("closed", False)
    filters = {key: args[key] for key in _CLOSED_FILTERS if key in args}
    if "id" in args:
        if "cursor" in args:
            raise Denied("Work-item by-ID history cannot be combined with open-page cursor")
        if closed or filters:
            raise Denied("Work-item by-ID history cannot select a closed page")
        return context.project.work_items.explain(
            args["id"], after_rev=args.get("after_rev", 0), limit=args.get("limit", 25))
    if closed:
        if "after_rev" in args:
            raise Denied("Work-item closed page cannot use by-ID after_rev")
        return context.project.work_items.page_closed(
            cursor=args.get("cursor"), limit=args.get("limit", 25), **filters)
    if filters:
        raise Denied("Work-item closed filters require closed=true")
    if "after_rev" in args:
        raise Denied("Work-item after_rev requires id")
    return context.project.work_items.page_open(cursor=args.get("cursor"),
                                                limit=args.get("limit", 25))


def create(context, args: dict) -> dict:
    _check_item(context, "work_items_create", args)
    return context.project.work_items.create(
        idempotency_key=args["idempotency_key"], title=args["title"],
        origin=args.get("origin"), actor=context.role.name, smoke_refs=args.get("smoke_refs"),
        **({"description": args["description"]} if "description" in args else {}),
        **({"scope": args["scope"]} if "scope" in args else {}))


def transition(context, args: dict) -> dict:
    _check_item(context, "work_items_transition", args)
    store = context.project.work_items
    wait = args.get("wait")
    if isinstance(wait, dict) and wait.get("kind") == queue_reply_waits.KIND:
        # A unit can have narrower grants than the configured project role.
        queue_reply_waits.require_receiver(context.role)
        name = wait.get("queue")
        if not isinstance(name, str) or context.config.queues.get(name) != store.queues.get(name):
            raise Denied("Queue-reply declaration changed")
    completed = store.transition(
        args["id"], expected_rev=args["expected_rev"], status=args["status"],
        actor=context.role.name, reason=args.get("reason"), wait=wait,
        evidence=args.get("evidence"), snapshot_id=args.get("snapshot_id"),
        scope=args.get("scope"), smoke_refs=args.get("smoke_refs"))
    return work_rows.with_request_state(completed, store, getattr(context, "config", None))


def reopen(context, args: dict) -> dict:
    _check_item(context, "work_items_reopen", args)
    if context.role.name not in context.project.config.completion_evidence.reopen_roles:
        raise Denied("Role is not allowed by completion_evidence.reopen_roles")
    return context.project.work_items.reopen(
        args["id"], expected_rev=args["expected_rev"], reason=args["reason"], actor=context.role.name)
