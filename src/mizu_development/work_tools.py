"""Development work tools registered directly in the host dispatch table."""
from __future__ import annotations

from . import work_order
from mizu.errors import Denied
from mizu.fs import canonical, digest, write_json
from mizu.protocol import grant_aware_definition, operation_allowed, validate
from mizu.work_items import HISTORY_QUEUE, MAX_REVISIONS, _history_decl

from . import closed_pages, lifecycle, open_pages, queue_reply_waits, work_review, work_rows

_CLOSED_FILTERS = ("status", "origin", "closed_after", "closed_before")


def check_request(context, operation, args, *, require_history=True):
    config, project = context.config, context.project
    if (config.work_tools, config.work_writer) != (project.config.work_tools, project.config.work_writer):
        raise Denied("Work tool contracts changed")
    # File-backed order reads need no history; reject partial bindings.
    sources = (config, project.config, project.work_items)
    if require_history or any(HISTORY_QUEUE in source.queues for source in sources):
        for source in sources:
            _history_decl(source.queues)
    _, schema = grant_aware_definition(operation, context.role.capabilities, config)
    validate(args, schema)


def ready(context, args: dict) -> dict:
    if not operation_allowed("ready_work_read", context.role.capabilities):
        raise Denied("Ready-work read requires a work capability")
    check_request(context, "ready_work_read", args)
    page = open_pages.page_ready(
        context.project.work_items, limit=args.get("limit", 25), role_name=context.role.name)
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
        return closed_pages.page(
            context.project.work_items, cursor=args.get("cursor"),
            limit=args.get("limit", 25), **filters)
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
        source_refs=args.get("source_refs"),
        **({"description": args["description"]} if "description" in args else {}),
        **({"scope": args["scope"]} if "scope" in args else {}))


def transition(context, args: dict) -> dict:
    _check_item(context, "work_items_transition", args)
    store = context.project.work_items
    wait = args.get("wait")
    allowed = getattr(context.role, "allowed_wait_kinds", None)
    if allowed is not None and isinstance(wait, dict) and wait.get("kind") not in set(allowed):
        raise Denied(
            f"Wait kind {wait.get('kind')!r} is not allowed for role "
            f"{context.role.name} by roles.{context.role.name}.allowed_wait_kinds")
    if isinstance(wait, dict) and wait.get("kind") == queue_reply_waits.KIND:
        # A unit can have narrower grants than the configured project role.
        queue_reply_waits.require_receiver(context.role)
        name = wait.get("queue")
        if not isinstance(name, str) or context.config.queues.get(name) != store.queues.get(name):
            raise Denied("Queue-reply declaration changed")
    writer = context.project.config.work_writer
    if writer is None or args["expected_rev"] == MAX_REVISIONS:
        completed = store.transition(
            args["id"], expected_rev=args["expected_rev"], status=args["status"],
            actor=context.role.name, reason=args.get("reason"), wait=wait,
            evidence=args.get("evidence"), snapshot_id=args.get("snapshot_id"),
            scope=args.get("scope"), smoke_refs=args.get("smoke_refs"),
            source_refs=args.get("source_refs"))
    else:
        fields = {"status": args["status"]}
        if "reason" in args:
            fields["reason"] = args["reason"]
        record = _writer_successor(context, store, writer, "transition",
                                   args["id"], args["expected_rev"], fields)

        def base(head):
            if record.get("id") != head["id"] or record.get("rev") != head["rev"] + 1:
                raise Denied("Work writer returned a record for another revision")
            return record

        build, publication, _retirement = lifecycle.manual(
            store, args["id"], status=args["status"], actor=context.role.name,
            reason=args.get("reason"), wait=wait, snapshot_id=args.get("snapshot_id"),
            scope=args.get("scope"), smoke_refs=args.get("smoke_refs"),
            source_refs=args.get("source_refs"), evidence=args.get("evidence"),
            base=base)
        completed = store.append_successor(args["id"], expected_rev=args["expected_rev"],
                                           build=build, publication=publication)
    return work_rows.with_request_state(completed, store, getattr(context, "config", None))


def reopen(context, args: dict) -> dict:
    """Challenge a completed item: policy here, atomic append at the host point."""
    _check_item(context, "work_items_reopen", args)
    if context.role.name not in context.project.config.completion_evidence.reopen_roles:
        raise Denied("Role is not allowed by completion_evidence.reopen_roles")
    store = context.project.work_items

    def build(current):
        return lifecycle.reopen(current, context.role.name, args["reason"])

    writer = context.project.config.work_writer
    if writer is None:
        return store.append_successor(args["id"], expected_rev=args["expected_rev"], build=build)
    record = _writer_successor(context, store, writer, "reopen", args["id"],
                               args["expected_rev"], {"reason": args["reason"]})
    return store.append_successor(args["id"], expected_rev=args["expected_rev"],
                                  build=lambda head: record)


def _writer_successor(context, store, writer, action, item_id, expected_rev, fields):
    """Ask the writer for the exact successor of the revision the caller saw."""
    current = store.current(item_id)
    if current["rev"] != expected_rev:
        raise Denied("Work-item revision changed; re-read and retry")
    return _writer_record(context, writer, action,
                          {"item": current["id"], "expected_rev": current["rev"],
                           "previous": current, **fields})


def _writer_record(context, name: str, action: str, request: dict) -> dict:
    """Ask the configured writer driver for the exact successor; trust nothing it returns."""
    from mizu.driver_tools import op_driver_call

    response = op_driver_call(context, {"driver": name, "request": {"action": action, **request}})
    record = response.get("record") if isinstance(response, dict) else None
    if not isinstance(record, dict):
        raise Denied("Work writer returned no record")
    return record


def order_read(context, args: dict) -> dict:
    """Inspect the stored work order against the unit opening generation."""
    if not operation_allowed("work_order_read", context.role.capabilities):
        raise Denied("Work-order read requires the work_order grant")
    check_request(context, "work_order_read", args, require_history=False)
    return work_order.projection_for(context)


def order(context, args: dict) -> dict:
    """Record the writer's ordered work-item plan without scheduling."""
    if "work_order" not in context.role.capabilities:
        raise Denied("Work-order recording requires the work_order grant")
    check_request(context, "work_order", args)
    opening = work_review.frozen_generation(context)
    if opening is None:
        raise Denied("Work-order review is unavailable; re-read before recording")
    # Protocol already bounds items/rationale/rev/generation shapes; the
    # store revalidates exact IDs, order-uniqueness and byte bounds.
    out = work_order.write_plan(
        context.project, actor=context.role.name, run=context.run_dir.name,
        items=args["items"], rationale=args["rationale"],
        expected_rev=args["expected_rev"],
        expected_generation=args["expected_generation"],
        opening_generation=opening)
    # Every acknowledged revision gets an immutable, bounded receipt. The
    # digest keeps the run-retained path fixed-length even as revisions grow.
    evidence = f"work-order-{digest(canonical(out))}.json"
    write_json(context.run_dir / evidence, out, exclusive=True)
    return {"rev": out["rev"], "generation": out["generation"],
            "evidence": evidence}


def order_migrate(context, args: dict) -> dict:
    """Upgrade a canonical schema-1 current plan to schema 2 under lock."""
    if not operation_allowed("work_order_migrate", context.role.capabilities):
        raise Denied("Work-order migration requires the work_order grant")
    check_request(context, "work_order_migrate", args, require_history=False)
    out = work_order.migrate(context.project, run=context.run_dir.name)
    record = out["record"]
    result = {"status": out["status"], "rev": out["rev"]}
    if record is not None:
        result["generation"] = record["generation"]
    if out["status"] == "migrated":
        # Successful migration gets the usual immutable, digest-named receipt.
        evidence = f"work-order-{digest(canonical(record))}.json"
        write_json(context.run_dir / evidence, record, exclusive=True)
        result["evidence"] = evidence
    return result


def is_observational(operation: str, result) -> bool:
    """Reads, no-op migrations and exact creation retries do not advance work."""
    return (operation in ("ready_work_read", "work_order_read", "work_items_read")
            or (operation == "work_items_create" and isinstance(result, dict)
                and result.get("created") is False)
            or (operation == "work_order_migrate" and isinstance(result, dict)
                and result.get("status") in ("current", "absent")))


HANDLERS = {
    "ready_work_read": ready,
    "work_order_read": order_read,
    "work_order_migrate": order_migrate,
    "work_items_read": read,
    "work_items_create": create,
    "work_items_transition": transition,
    "work_items_reopen": reopen,
    "work_order": order,
}
