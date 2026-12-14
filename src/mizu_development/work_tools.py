"""Development work tools registered directly in the host dispatch table."""
from __future__ import annotations

from mizu.errors import Denied
from mizu.protocol import operation_allowed
from mizu.unit_prompts import _ready_work_projection


_CLOSED_FILTERS = ("status", "origin", "closed_after", "closed_before")


def ready(context, args: dict) -> dict:
    if not operation_allowed("ready_work_read", context.role.capabilities):
        raise Denied("Ready-work read requires a work capability")
    page = context.project.work_items.page_ready(
        limit=args.get("limit", 25), role_name=context.role.name)
    # Only the opening page records the delivered ready-set signature.
    return _ready_work_projection(page)


def read(context, args: dict) -> dict:
    closed = args.get("closed", False)
    if type(closed) is not bool:
        raise Denied("Work-item closed selector must be a boolean")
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
    return context.project.work_items.create(
        idempotency_key=args["idempotency_key"], title=args["title"],
        origin=args.get("origin"), actor=context.role.name, smoke_refs=args.get("smoke_refs"),
        **({"description": args["description"]} if "description" in args else {}),
        **({"scope": args["scope"]} if "scope" in args else {}))


def transition(context, args: dict) -> dict:
    completed = context.project.work_items.transition(
        args["id"], expected_rev=args["expected_rev"], status=args["status"],
        actor=context.role.name, reason=args.get("reason"), wait=args.get("wait"),
        evidence=args.get("evidence"), snapshot_id=args.get("snapshot_id"),
        scope=args.get("scope"), smoke_refs=args.get("smoke_refs"))
    # Derive the exact local CI-request state for the tool response only;
    # the persisted store record keeps no cached request state. Read-only,
    # bounded and fail-closed with the configured CiRequestEvidence policy:
    # any unreadable evidence reports unknown and never blocks the
    # transition. No adapter, dispatch, lock or index work occurs here.
    try:
        wait = completed.get("wait")
        request_state = None
        if isinstance(wait, dict) and wait.get("kind") == "ci":
            from mizu.ci_waits import wait_ci_request_state
            try:
                policy = context.config.ci_requests
            except Exception:
                policy = None
            request_state = wait_ci_request_state(
                context.project.work_items, wait, policy=policy)
        if request_state is None:
            return completed
        if (not isinstance(request_state, dict) or request_state.get("state") not in
                {"not_requested", "not_dispatched", "unresolved", "resolved", "unknown"}):
            request_state = {"state": "unknown", "request_ids": [], "truncated": False}
        return {**completed, "ci_request_state": request_state}
    except Exception:
        return {**completed, "ci_request_state": {"state": "unknown", "request_ids": [], "truncated": False}}


def reopen(context, args: dict) -> dict:
    # Also guard direct handler use; identity comes only from the runtime role.
    if "work_items_reopen" not in context.role.capabilities:
        raise Denied("Role has no capability: work_items_reopen")
    if context.role.name not in context.project.config.completion_evidence.reopen_roles:
        raise Denied("Role is not allowed by completion_evidence.reopen_roles")
    return context.project.work_items.reopen(
        args["id"], expected_rev=args["expected_rev"], reason=args["reason"], actor=context.role.name)
