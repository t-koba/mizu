"""Queue facts for one role: what wakes it and what its unit opening states.

The facts are counts and selected due messages of each declared queue the role
may read; nothing here interprets a message or names a queue. Delivery facts
are the only reader state: a due message wakes a role until it is delivered,
and a dispatched unit records delivery for every message its serialized
opening actually showed.
Readiness admits a role when a queue that wakes it has a due message that has
not been delivered to it yet.
"""
from __future__ import annotations

import json

from . import prompt_sections
from .errors import Denied
from .kernel.queues import allows


def principal(role_name: str) -> str:
    return f"role:{role_name}"


def readable(config, role_name: str) -> list[str]:
    """Declared queues the role may read, in declaration order."""
    actor = principal(role_name)
    return [name for name, queue in config.queues.items() if allows(queue.read, actor)]


def waking(config, role_name: str) -> list[str]:
    """Declared queues whose messages can wake the role: its ``wake`` queues, and
    the queues it may both write and read, where replies to its messages arrive.
    A role whose prompt omits the ``queues`` section cannot drain a queue wake
    through its opening, so no queue wakes it: eligibility follows handover."""
    role = getattr(config, "roles", {}).get(role_name)
    if role is not None and "queues" not in prompt_sections.included(role):
        return []
    actor = principal(role_name)
    return [name for name, queue in config.queues.items()
            if actor in queue.wake or (allows(queue.write, actor) and allows(queue.read, actor))]


def due(project, role_name: str) -> bool:
    """Whether a queue that wakes the role holds a due undelivered message for it.

    An unreadable queue counts as due: a fact that cannot be read must not
    leave its reader asleep.
    """
    store = project.kernel_queues
    for name in waking(project.config, role_name):
        try:
            if store.due(name, principal(role_name)):
                return True
        except (Denied, OSError, ValueError):
            return True
    return False


def next_delivery_at(project, role_name: str) -> float | None:
    """Epoch seconds of the earliest pending delayed message across the queues
    that wake ``role_name``, or None when none of them has one.

    Read-only and records no delivery: a future delivery still wakes the
    role through the queue store, so this only bounds how long a caller sleeps.
    A queue that cannot be read contributes no deadline; callers keep whatever
    fallback wake they already had.
    """
    store = project.kernel_queues
    actor = principal(role_name)
    deadlines = []
    for name in waking(project.config, role_name):
        try:
            delivery = store.next_delivery(name, actor)
        except (Denied, OSError, ValueError):
            continue
        if delivery is not None:
            deadlines.append(delivery.timestamp())
    return min(deadlines) if deadlines else None


def deliver_opening(project, role_name: str, rows: list[dict], unit: str) -> None:
    """Record delivery for every message the dispatched unit opening showed.

    ``rows`` is the queues projection actually serialized into the dispatched
    opening, including referred bodies embedded by ``_with_thread``. Only
    bodies present in those rows are credited; a role whose prompt omits the
    section passes no rows. A racing retention removal or corrupt fact cannot
    fail dispatch: such a message stays undelivered and can wake a later unit.
    """
    store = project.kernel_queues
    actor = principal(role_name)

    def credit(message: dict, default_queue) -> None:
        # A serialized body is credited by its own queue and sequence.
        # Referred bodies are included only when due, readable and within the
        # opening budget. Stubs and other bodyless rows remain undelivered.
        if not isinstance(message, dict):
            return
        queue = message.get("queue", default_queue)
        if isinstance(queue, str) and type(message.get("seq")) is int and "body" in message:
            try:
                # The handoff establishes the fact: this body was serialized
                # into the opening, so a deadline crossing cannot make it unseen.
                store.record_delivery(queue, message["seq"], actor, unit, handed=True)
            except (Denied, OSError, ValueError):
                pass
        refers = message.get("refers")
        if isinstance(refers, list):
            for referred in refers:
                credit(referred, queue)

    for row in rows:
        if not isinstance(row.get("queue"), str) or not isinstance(row.get("messages"), list):
            continue
        for message in row["messages"]:
            credit(message, row["queue"])


def opening(project, role_name: str) -> list[dict]:
    """Project due queue messages for one role's unit opening.

    ``queue_opening_messages`` selects pending rows per queue. Referenced
    bodies are added context: at most ``queue_opening_ref_bytes`` of unique
    due, readable bodies are examined and embedded across the opening, each
    body once and never one already delivered to the reader. Exact ``refs`` ids
    stay visible; ``message_read`` retrieves any omitted body. A queue that
    cannot be read is listed with its error instead of a count.
    """
    store = project.kernel_queues
    message_limit = project.config.limits.queue_opening_messages
    state = {"remaining": project.config.limits.queue_opening_ref_bytes,
             "examined": project.config.limits.queue_opening_ref_bytes,
             "shown": {}}
    rows = []
    actor = principal(role_name)
    for name in readable(project.config, role_name):
        try:
            facts = store.pending(name, actor, newest=message_limit)
        except (Denied, OSError, ValueError) as exc:
            rows.append({"queue": name, "error": str(exc)[:512]})
            continue
        if facts["count"]:
            rows.append(facts)
            for message in facts["messages"]:
                if isinstance(message.get("id"), str):
                    state["shown"][message["id"]] = "already_in_opening"
    for row in rows:
        if "messages" in row:
            row["messages"] = [_with_thread(store, message, actor, state)
                               for message in row["messages"]]
    return rows


def _body_size(body) -> int:
    """JSON bytes of one body using the unit prompt's encoder settings."""
    return len(json.dumps(body, ensure_ascii=True).encode("utf-8"))


def _with_thread(store, message: dict, actor: str, state: dict) -> dict:
    """Attach unique due refs while preserving their exact parent reference ids.

    A prior-delivered, duplicate or over-budget body is represented only by
    its exact message id and an omission reason. Future or unreadable refs stay
    withheld without a stub. Each fetched body is charged against the reference
    budget; once it is exhausted expansion stops, the parent is marked
    ``refers_truncated`` and its exact ``refs`` ids remain.
    """
    refers = []
    for ref in message.get("refs") or ():
        reason = state["shown"].get(ref)
        if reason is not None:
            if reason != "unavailable":
                refers.append({"id": ref, "body_omitted": reason})
            continue
        if state["remaining"] <= 0 or state["examined"] <= 0:
            # Keep the reasons already established for earlier refs; the
            # remaining ids are still named by the parent's exact ``refs``.
            truncated = {**message, "refers_truncated": True}
            if refers:
                truncated["refers"] = refers
            return truncated
        try:
            referred = store.message(ref, actor)
        except (Denied, OSError, ValueError):
            state["shown"][ref] = "unavailable"
            continue
        if "body" not in referred:
            state["shown"][ref] = "unavailable"
            continue
        # The budget also bounds work: a body fetched to decide whether it fits
        # is charged even when it is not embedded.
        size = _body_size(referred["body"])
        state["examined"] = max(0, state["examined"] - size)
        try:
            if store.delivered(referred["queue"], referred["seq"], actor):
                state["shown"][ref] = "previously_delivered"
                refers.append({"id": ref, "body_omitted": "previously_delivered"})
                continue
        except (Denied, OSError, ValueError):
            state["shown"][ref] = "unavailable"
            continue
        if size > state["remaining"]:
            state["shown"][ref] = "budget"
            refers.append({"id": ref, "body_omitted": "budget"})
            continue
        state["remaining"] -= size
        state["shown"][ref] = "already_in_opening"
        refers.append(referred)
    return {**message, "refers": refers} if refers else message


#: Omission marker when a queued body is cut to fit the driver's prompt cap.
PROMPT_BUDGET_OMISSION = "prompt_budget"


def prompt_budget_slots(rows) -> list:
    """Omission order for prompt-budget trimming of one dispatched opening.

    Referenced bodies are optional context and go first. Top-level bodies then
    go newest-first by stored timestamp, with opening row/sequence order as a
    deterministic tie-breaker, so older due messages fit first. The returned
    dicts are live opening rows, mutated in place by
    ``omit_body_for_prompt_budget``. The count is bounded by the finite queue
    body count; fitters measure local candidates rather than repeatedly
    serializing the entire prompt.
    """
    slots = []
    if not isinstance(rows, list):
        return slots
    for row in reversed(rows):
        messages = row.get("messages") if isinstance(row, dict) else None
        if not isinstance(messages, list):
            continue
        for message in reversed(messages):
            refers = message.get("refers") if isinstance(message, dict) else None
            if not isinstance(refers, list):
                continue
            for referred in reversed(refers):
                if isinstance(referred, dict) and "body" in referred:
                    slots.append(referred)
    top_level = []
    for row_index, row in enumerate(rows):
        messages = row.get("messages") if isinstance(row, dict) else None
        if not isinstance(messages, list):
            continue
        for message_index, message in enumerate(messages):
            if not isinstance(message, dict) or "body" not in message:
                continue
            at = message.get("at")
            seq = message.get("seq")
            if type(seq) is not int:
                seq = message_index
            top_level.append((isinstance(at, str), at if isinstance(at, str) else "",
                              row_index, seq, message_index, message))
    top_level.sort(key=lambda item: item[:-1], reverse=True)
    slots.extend(item[-1] for item in top_level)
    return slots


def omit_body_for_prompt_budget(message) -> bool:
    """Replace one queued body with its exact-id prompt-budget stub.

    The stub keeps every metadata field (id/queue/seq/refs) and drops the
    body plus any ack token, so the stub stays undelivered and ``message_read``
    remains its exact retrieval path. Returns whether a body was omitted.
    """
    if not isinstance(message, dict):
        return False
    if "body" not in message:
        message.pop("ack_token", None)
        return False
    message.pop("body")
    message.pop("ack_token", None)
    message["body_omitted"] = PROMPT_BUDGET_OMISSION
    return True
