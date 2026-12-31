"""Development work review: one bounded display and v8 identity per opening."""
from __future__ import annotations

from mizu import prompt_sections
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import DIGEST, canonical, digest

from . import closed_index, open_pages, waits, work_current_view, work_rows
from .driver_config import WORK_CAPABILITIES
from .work_queue_store import QueueWorkStore


def message_origin_facts(context, origins):
    """Read exact-origin summaries only under the role's work-item read grant.

    The result exposes the newest visible matching item and exact visible
    count. Unavailable access or evidence returns ``None`` rather than a false
    empty result; callers keep that distinction in the opening.
    """
    if "work_items_read" not in getattr(context.role, "capabilities", ()):
        return None
    store = QueueWorkStore(context.project)
    try:
        return work_current_view.origin_facts(store, origins, role_name=context.role.name)
    except (Busy, Denied, LimitExceeded, closed_index.Unfoldable, OSError, ValueError,
            TypeError, KeyError, RecursionError):
        return None


def plan_eligible(store, role, item_id, snapshot) -> bool:
    """Under records.lock, accept work to do, not waits ready for replanning."""
    item = store.current(item_id)
    status = item.get("status")
    if status not in ("open", "doing", "blocked") or not waits.visible_to_role(item, role):
        return False
    wait = item.get("wait")
    if status != "blocked":
        return wait is None
    if not isinstance(wait, dict) or not wait or wait.get("kind") in ("ci", "publication_ci", "proposal_merged"):
        return False
    try:
        return waits.liveness(store, wait, snapshot, item=item)["state"] == "due"
    except Exception as exc:
        raise Denied("Work-order wait is unavailable") from exc


def validate_generation(value, error="Invalid work-order generation") -> str:
    if not isinstance(value, str) or DIGEST.fullmatch(value) is None:
        raise Denied(error)
    return value


def _stable_ready_for_hash(ready_work) -> dict:
    """Stable ready display without volatile age indicators."""
    if not isinstance(ready_work, dict) or not isinstance(ready_work.get("items"), list):
        raise Denied("Invalid ready-work projection")
    items = ready_work.get("items")
    stable_items = []
    for row in items:
        if not isinstance(row, dict):
            raise Denied("Invalid ready-work row")
        stable_items.append(work_rows.stable_display(row))
    stable = dict(ready_work)
    stable["items"] = stable_items
    # Signature lives separately; display never carries it.
    stable.pop("signature", None)
    if not isinstance(stable.get("total"), int):
        raise Denied("Invalid ready-work projection")
    if type(stable.get("unknown_blocked")) is not int or stable["unknown_blocked"] < 0:
        raise Denied("Invalid ready-work unknown count")
    if type(stable.get("coverage_complete")) is not bool:
        raise Denied("Invalid ready-work coverage")
    return stable


def _check_open(opened):
    if (not isinstance(opened, dict) or not isinstance(opened.get("items"), list)
            or not isinstance(opened.get("total"), int)):
        raise Denied("Invalid open-work page")


def _stable_open_for_hash(open_work_items) -> dict:
    """Keep hold age visibility out of the durable work generation."""
    _check_open(open_work_items)
    stable = dict(open_work_items)
    stable["items"] = []
    for row in open_work_items["items"]:
        if not isinstance(row, dict):
            raise Denied("Invalid open-work row")
        stable["items"].append({k: v for k, v in row.items()
                                if k not in {"doing_age_seconds", "blocked_age_seconds"}})
    return stable


def generation_from_captured(inputs: dict) -> str:
    """Bind the full inventory and displayed scope, excluding volatile ages."""
    goal_digest = validate_generation(inputs["goal_digest"])
    ready_signature = validate_generation(inputs["ready_signature"], "Invalid ready signature")
    order_inventory = validate_generation(inputs["_order_inventory"])
    stable_open = _stable_open_for_hash(inputs["open_work_items"])
    stable_ready = _stable_ready_for_hash(inputs["ready_work"])
    ci_current_summary = inputs["ci_current_summary"]
    from mizu_development.ci_observation import MAX_CI_WAKE_ROWS, _valid_ci_summary_fact
    if ci_current_summary is not None and (
            not isinstance(ci_current_summary, list)
            or len(ci_current_summary) > MAX_CI_WAKE_ROWS
            or any(not _valid_ci_summary_fact(fact) for fact in ci_current_summary)):
        raise Denied("Invalid CI summary")
    for name in ("queues", "wait_events"):
        if not isinstance(inputs[name], list):
            raise Denied(f"Invalid {name}")
    return digest(canonical(["work-order-generation-v8", goal_digest,
                             stable_open, stable_ready, ready_signature, order_inventory,
                             inputs["queues"], ci_current_summary, inputs["wait_events"]]))


def _pages(store, config, role, *, review: bool, sections=()) -> dict:
    opened, inventory, ready = open_pages.opening_pages(
        store, limit=config.limits.work_items_prompt, role_name=role.name,
        review=review, include_open="open_work_items" in sections)
    inputs = {}
    if review:
        inputs["_order_inventory"] = inventory
    if opened is not None:
        _check_open(opened)
        inputs["open_work_items"] = work_rows.decorate_open(opened, store, config, role.name)
    # Even with both displays disabled, progress needs the ready-set signature.
    signature = validate_generation(ready.get("signature") if isinstance(ready, dict) else None,
                        "Invalid ready signature")
    inputs["ready_signature"] = signature
    if review or "ready_work" in sections:
        inputs["ready_work"] = open_pages.ready_work_projection(ready)
    return inputs


def capture_opening(context, *, poll=None, sections=None) -> dict:
    """Share one capture across prompt variants and reads, including hash failures.

    Display failures propagate uncached so fallback sees the original cause.
    Configured CI subjects count regardless of grants or wake delivery.
    """
    cached = getattr(context, "_work_order_inputs", None)
    if isinstance(cached, dict) and cached.get("_captured") is True:
        return cached
    if getattr(context, "_work_order_generation", False) is None:
        raise Denied("Work-order review is unavailable")
    goal = validate_generation(getattr(context, "goal_digest", None))
    caps = set(getattr(context.role, "capabilities", ()))
    review = "work_order" in caps
    event_signature = None
    if sections is None:
        sections = prompt_sections.included(context.role, context.config.deployment)
    # A narrowed tool surface cannot discard a configured progress baseline,
    # but a role configured without work grants needs no inventory capture:
    # its writer finish observation still records ready-work existence.
    name = context.role.name
    configured = context.config.roles.get(name)
    if (caps & WORK_CAPABILITIES
            or configured and not WORK_CAPABILITIES.isdisjoint(configured.capabilities)
            or "open_work_items" in sections or "ready_work" in sections):
        store = QueueWorkStore(context.project)
        if "work_items_transition" in caps:
            consumer = context.project.wake_subscription(name)
            if consumer and consumer.authorized(context.project, context.config, name, configured):
                event_signature = open_pages.ready_work_event_signature(store, consumer.history.name)
        inputs = _pages(store, context.config, context.role, review=review, sections=sections)
    else:
        inputs = {"ready_signature": None}
    context.ready_work_signature = inputs["ready_signature"]
    context.ready_work_event_signature = event_signature
    inputs.update(_captured=True, wait_events=list(getattr(context, "wait_events", []) or []))
    if review:
        from .ci_observation import wake_ci_facts
        inputs.update(goal_digest=goal,
                      ci_current_summary=wake_ci_facts(context.project, context.config, raw=poll),
                      queues=list(getattr(context, "queues", []) or []))
        try:
            generation = generation_from_captured(inputs)
        except Exception:
            generation = None
        inputs["_generation"] = context._work_order_generation = generation
    context._work_order_inputs = inputs
    return inputs


def frozen_generation(context) -> str | None:
    """Capture the unit-opening generation once; arrivals stay unreviewed."""
    cached = getattr(context, "_work_order_generation", False)
    if cached is False:
        try:
            cached = capture_opening(context).get("_generation")
        except (Denied, LimitExceeded, OSError, ValueError, TypeError, AttributeError):
            # A failed review read must not retry against later arrivals.
            cached = None
        context._work_order_generation = cached
    return cached if isinstance(cached, str) and DIGEST.fullmatch(cached) else None


def fresh_generation(project, role) -> str:
    """Fresh current generation from the same captured sources.

    Does not write or refresh the plan. Source projections use their existing
    locks and recognized recovery/pruning behavior; no scheduling occurs.
    It hashes the next-unit projections and full open-inventory fingerprint,
    including live dispatch-equivalent event sets and configured-subject CI
    aggregates independent of wake suppression or delivery.
    """
    try:
        goal = project.goal
    except Exception as exc:
        raise Denied("Work-order goal is unavailable") from exc
    if not isinstance(goal, str) or not goal.strip():
        raise Denied("Work-order goal is unavailable")
    from mizu import queue_facts
    from mizu_development.ci_observation import wake_ci_facts
    config = project.config
    goal_digest = digest(goal.encode("utf-8"))
    store = QueueWorkStore(project)
    inputs = _pages(store, config, role, review=True)
    source = config.wait_source
    inputs.update(goal_digest=goal_digest, ci_current_summary=wake_ci_facts(project, config),
                  wait_events=[] if source is None else source.shared_events(
                      project, role.name, limit=config.limits.wait_events_limit),
                  queues=queue_facts.opening(project, role.name))
    return generation_from_captured(inputs)
