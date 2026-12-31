"""Queue facts for one role: what wakes it and what its unit opening states.

The facts are counts and selected due messages of each declared queue the role
may read; nothing here interprets a message or names a queue. Delivery facts
are the reader state that ends a wake: a due message wakes a role until it
is delivered, and a dispatched unit records delivery for every message its
serialized opening actually showed. A handed prompt-budget stub additionally
records a retrieval notice bound to the exact body and references when the
handoff made no new body-delivery progress; the notice never counts as delivery.
Readiness admits a role when a queue that wakes it has a due message that has
not been delivered to it yet.
"""
from __future__ import annotations

import json

from . import prompt_sections
from .errors import Busy, Denied, LimitExceeded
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


def due(project, role_name: str, *, deadlines=None) -> bool:
    """Whether a queue that wakes the role holds a due pending message for it.

    An unreadable queue counts as due: a fact that cannot be read must not
    leave its reader asleep.
    """
    store = project.kernel_queues
    for name in waking(project.config, role_name):
        try:
            if store.due(name, principal(role_name), deadlines=deadlines):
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


def deliver_opening(project, role_name: str, rows: list[dict], unit: str, *,
                    new_deliveries=None, before_delivery=None) -> bool | None:
    """Record deliveries for shown bodies and report new delivery (None if uncertain).

    ``rows`` is the queues projection actually serialized into the dispatched
    opening, including referred bodies embedded by ``_with_thread``. Only
    bodies present in those rows are credited; a role whose prompt omits the
    section passes no rows. A racing retention removal or corrupt fact cannot
    fail dispatch: such a message stays undelivered and can wake a later unit.
    """
    store = project.kernel_queues
    actor = principal(role_name)
    body_progress = False

    def credit(message: dict, default_queue) -> None:
        nonlocal body_progress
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
                fact = store.record_delivery(queue, message["seq"], actor, unit, handed=True,
                                             new_deliveries=new_deliveries,
                                             before_delivery=before_delivery)
                if isinstance(fact, dict) and fact.get("unit") == unit:
                    body_progress = True
            except (Denied, LimitExceeded, OSError, ValueError):
                # A handed body with an unsettled fact leaves progress uncertain;
                # do not suppress another pending stub's wake on that basis.
                if not body_progress:
                    body_progress = None
        refers = message.get("refers")
        if isinstance(refers, list):
            for referred in refers:
                credit(referred, queue)

    for row in rows:
        if not isinstance(row.get("queue"), str) or not isinstance(row.get("messages"), list):
            continue
        for message in row["messages"]:
            credit(message, row["queue"])
    return body_progress


def release_failed_deliveries(project, role_name: str, unit: str, deliveries,
                              notices=(), *, wake=False) -> None:
    """Return queue facts handed by an unsealed unit to pending state."""
    from .errors import Denied, LimitExceeded

    store = project.kernel_queues
    actor = principal(role_name)
    for queue, seq in tuple(deliveries or ()):
        try:
            store.release_delivery(queue, seq, actor, unit, wake=wake)
        except (Denied, LimitExceeded, OSError, ValueError, TypeError):
            pass
    for queue, seq in tuple(notices or ()):
        try:
            store.release_prompt_notice(queue, seq, actor, unit, wake=wake)
        except (Denied, LimitExceeded, OSError, ValueError, TypeError):
            pass


def record_prompt_notices(project, role_name: str, rows: list[dict], bindings: dict,
                          unit: str, *, body_progress: bool, new_notices=None,
                          before_notice=None) -> None:
    """Record retrieval notices for exact prompt-budget stubs in a handed opening.

    Only stubs actually serialized into the dispatched prompt are recorded;
    preview and preflight work never reaches here. A new body-delivery fact in
    the same handoff keeps remaining stubs eligible to wake for ordinary
    draining. Each notice is bound to the exact stub id/body digest/refs digest
    captured before trimming, so a changed or corrupt body never stays
    wake-suppressed. The notice never counts as delivery and carries no
    acknowledgement; a later body handoff or read supersedes it via delivery.
    Failures never fail dispatch.
    """
    if body_progress or not isinstance(bindings, dict) or not bindings:
        return
    store = project.kernel_queues
    actor = principal(role_name)

    def notice(message: dict, default_queue) -> None:
        if not isinstance(message, dict):
            return
        queue = message.get("queue", default_queue)
        if not isinstance(queue, str):
            queue = default_queue
        if message.get("body_omitted") == PROMPT_BUDGET_OMISSION:
            binding = bindings.get(message.get("id")) if isinstance(message.get("id"), str) else None
            if isinstance(binding, dict):
                bound_queue = binding.get("queue", message.get("queue", default_queue))
                seq = binding.get("seq", message.get("seq"))
                message_id = binding.get("id", message.get("id"))
                body_digest = binding.get("body_digest")
                refs_digest = binding.get("refs_digest")
                if (isinstance(bound_queue, str) and type(seq) is int
                        and isinstance(message_id, str) and isinstance(body_digest, str)
                        and isinstance(refs_digest, str)
                        and message.get("queue", bound_queue) == bound_queue
                        and message.get("seq", seq) == seq
                        and message.get("id") == message_id):
                    try:
                        record = store.record_prompt_notice(
                            bound_queue, seq, actor, unit, id=message_id,
                            body_digest=body_digest, refs_digest=refs_digest,
                            before_notice=before_notice)
                        if (new_notices is not None and isinstance(record, dict)
                                and record.get("unit") == unit):
                            new_notices.append((bound_queue, seq))
                    except (Denied, LimitExceeded, OSError, ValueError):
                        pass
        refers = message.get("refers")
        if isinstance(refers, list):
            for referred in refers:
                notice(referred, queue)

    for row in rows:
        if not isinstance(row.get("queue"), str) or not isinstance(row.get("messages"), list):
            continue
        for message in row["messages"]:
            if not isinstance(message, dict):
                continue
            notice(message, row["queue"])

def opening(project, role_name: str) -> list[dict]:
    """Project due queue messages for one role's unit opening.

    ``queue_opening_messages`` selects pending rows per queue. Referenced
    bodies are added context under two separate limits, each at most
    ``queue_opening_ref_bytes``: immutable message-record bytes loaded
    (including metadata, charged even for delayed refs) and JSON body bytes
    embedded. An oversized record is refused before load and leaves an exact-id
    budget stub without spending read bytes; only due, readable bodies are
    embedded, each once and never one already delivered to the reader. Exact
    ``refs`` ids stay visible; ``message_read`` retrieves any omitted body. A
    queue that cannot be read is listed with its error instead of a count. An
    opening prioritizes messages without valid retrieval notices; noticed
    messages remain pending and appear when no unnoticed message takes the view.
    """
    store = project.kernel_queues
    message_limit = project.config.limits.queue_opening_messages
    state = {"embedded_remaining": project.config.limits.queue_opening_ref_bytes,
             "read_remaining": project.config.limits.queue_opening_ref_bytes,
             "shown": {}}
    rows = []
    actor = principal(role_name)
    for name in readable(project.config, role_name):
        try:
            facts = store.pending(name, actor, newest=message_limit,
                                  prefer_unnoticed=True)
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
    withheld without a body. Each loaded record is charged by its actual file
    bytes against the read budget, even when delayed, and each embedded body
    by its JSON bytes against the separate embedded budget. An oversized
    record is refused without reading; that refusal does not consume read
    bytes, so later refs may still fit. A lookup failure that cannot report
    its actual read size exhausts the read allowance, preventing later refs
    from reusing an unknown amount of I/O. Once either budget is spent,
    later refs stay unexamined and the parent is marked ``refers_truncated``.
    """
    refers = []
    for ref in message.get("refs") or ():
        reason = state["shown"].get(ref)
        if reason is not None:
            if reason != "unavailable":
                refers.append({"id": ref, "body_omitted": reason})
            continue
        if state["embedded_remaining"] <= 0 or state["read_remaining"] <= 0:
            # Keep the reasons already established for earlier refs; the
            # remaining ids are still named by the parent's exact ``refs``.
            truncated = {**message, "refers_truncated": True}
            if refers:
                truncated["refers"] = refers
            return truncated
        try:
            info = store.peek_ref(ref, actor, max_bytes=state["read_remaining"])
        except OSError:
            state["shown"][ref] = "unavailable"
            state["read_remaining"] = 0
            continue
        except (Denied, ValueError):
            state["shown"][ref] = "unavailable"
            continue
        if not isinstance(info, dict) or type(info.get("size_refused")) is not bool:
            state["shown"][ref] = "unavailable"
            state["read_remaining"] = 0
            continue
        if info["size_refused"]:
            # The target id was already named by the parent's exact refs; do
            # not expose its body or deadline when the bounded read is refused.
            state["shown"][ref] = "budget"
            refers.append({"id": ref, "body_omitted": "budget"})
            continue
        charged = info.get("record_bytes")
        if type(charged) is not int or charged < 0 or charged > state["read_remaining"]:
            state["shown"][ref] = "unavailable"
            state["read_remaining"] = 0
            continue
        # Charge actual record bytes even when the loaded body is delayed.
        state["read_remaining"] = max(0, state["read_remaining"] - charged)
        record = info.get("record")
        if record is None or info.get("due") is not True:
            state["shown"][ref] = "unavailable"
            continue
        if not isinstance(record, dict) or "body" not in record:
            state["shown"][ref] = "unavailable"
            continue
        # The embedded budget also bounds work: bodies are charged by JSON
        # bytes, while reads above are charged by immutable record bytes.
        size = _body_size(record["body"])
        try:
            if store.delivered(record["queue"], record["seq"], actor):
                state["shown"][ref] = "previously_delivered"
                refers.append({"id": ref, "body_omitted": "previously_delivered"})
                continue
        except (Denied, OSError, ValueError):
            state["shown"][ref] = "unavailable"
            continue
        if size > state["embedded_remaining"]:
            state["shown"][ref] = "budget"
            refers.append({"id": ref, "body_omitted": "budget"})
            continue
        state["embedded_remaining"] -= size
        state["shown"][ref] = "already_in_opening"
        refers.append(record)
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
        message.pop("ack_handle", None)
        return False
    message.pop("body")
    message.pop("ack_token", None)
    message.pop("ack_handle", None)
    message["body_omitted"] = PROMPT_BUDGET_OMISSION
    return True


#: Author principal for operator-authored queue messages shown in the
#: unit-opening ``operator_messages`` projection.
OPERATOR_AUTHOR = "operator"
#: Per-message UTF-8 bound for the operator preview text. The total preview
#: bytes across one opening is additionally capped by
#: ``queue_opening_ref_bytes``; record bytes loaded via ``peek_ref`` follow a
#: separate ``queue_opening_ref_bytes`` aggregate.
OPERATOR_PREVIEW_BYTES = 2048


def _truncate_utf8(text: str, limit: int) -> tuple[str, bool]:
    """Truncate ``text`` to at most ``limit`` UTF-8 bytes on a code-point boundary."""
    if type(text) is not str or type(limit) is not int or limit < 0:
        raise Denied("Invalid operator preview bound")
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text, False
    cut = raw[:limit].decode("utf-8", "ignore")
    # ``ignore`` can drop a trailing partial sequence; it never grows.
    return cut, True


def operator_message_query(limit: int) -> dict:
    """Metadata-only query for live operator-authored rows."""
    if type(limit) is not int or not 1 <= limit <= 64:
        raise Denied("operator message limit must be from 1 to 64")
    return {
        "where": {"op": "and", "args": [
            {"op": "eq", "field": "author", "value": OPERATOR_AUTHOR},
            {"op": "eq", "field": "removed", "value": False},
            {"op": "eq", "field": "replaced_by", "value": None},
        ]},
        "select": ["id", "seq", "queue", "author"],
        "limit": limit,
        "count": True,
    }


def _preview_text(body) -> tuple[str | None, bool]:
    """Canonical JSON preview of one due body, UTF-8 bounded."""
    try:
        text = json.dumps(body, ensure_ascii=False, sort_keys=True)
        return _truncate_utf8(text, OPERATOR_PREVIEW_BYTES)
    except (TypeError, ValueError, UnicodeError, OSError, RecursionError) as exc:
        raise Denied("Unserializable operator message body") from exc


def latest_replies(project, role_name: str, message_ids) -> dict[str, str | dict | None]:
    """Latest readable direct reply IDs, without bodies or delivery reads."""
    rows = project.kernel_queues.latest_referrers(message_ids, principal(role_name))
    return {target: (row["id"] if isinstance(row, dict) and isinstance(row.get("id"), str)
                     else None if row is None else {"unavailable": True})
            for target, row in rows.items()}


def operator_messages(project, role_name: str, *, exclude_ids=()) -> list[dict]:
    """Project current operator messages not already stated in pending queues.

    Metadata pages are bounded and body-free. Due bodies are fetched through
    authorized, non-consuming ``peek_ref`` calls with separate aggregate read
    and preview-byte bounds. Every message carries its stable ID; exact query
    continuations appear only when a page is incomplete. Messages are omitted
    only when the pending ``queues`` opening embeds their body. Exact-id
    stubs and bodyless references still need an operator preview: they identify
    the source but do not state its text.
    """
    try:
        role = project.config.roles.get(role_name) if hasattr(project.config, "roles") else None
        caps = set(getattr(role, "capabilities", ()) or ())
    except Exception:
        role = None
        caps = set()
    if "queues" not in caps:
        return []
    try:
        if role is not None and "queues" not in prompt_sections.included(role):
            return []
    except Exception:
        return []
    from .kernel.queue_query import query_queue
    store = project.kernel_queues
    actor = principal(role_name)
    per_queue = project.config.limits.queue_opening_messages
    read_remaining = project.config.limits.queue_opening_ref_bytes
    if (type(per_queue) is not int or not 0 <= per_queue <= 64
            or type(read_remaining) is not int or not 0 <= read_remaining <= 16777216):
        raise Denied("Invalid queue opening bounds")
    preview_remaining = read_remaining
    try:
        excluded = set(exclude_ids)
    except TypeError:
        excluded = set()
    effective = max(per_queue, 1)
    out: list[dict] = []
    for name in readable(project.config, role_name):
        query = operator_message_query(effective)
        try:
            page = query_queue(store, name, actor, query=query)
        except (Busy, Denied, LimitExceeded, OSError, ValueError) as exc:
            out.append({"queue": name, "messages": [], "query": query,
                        "next": None, "pending": False, "more": False, "count": None,
                        "error": str(exc)[:512]})
            continue
        rows = page.get("rows") if isinstance(page, dict) else None
        if not isinstance(rows, list):
            raise Denied("Corrupt operator message page")
        messages: list[dict] = []
        for row in rows[:per_queue]:
            if not isinstance(row, dict):
                continue
            message_id = row.get("id")
            seq = row.get("seq")
            queue = row.get("queue", name)
            if (not isinstance(message_id, str) or type(seq) is not int
                    or queue != name or row.get("author") != OPERATOR_AUTHOR):
                continue
            if message_id in excluded:
                continue
            entry: dict = {"id": message_id, "seq": seq}
            try:
                info = store.peek_ref(message_id, actor, max_bytes=read_remaining)
            except Denied:
                # The metadata row is no longer readable/current (for example,
                # it was withdrawn between the query and bounded peek).
                continue
            except (LimitExceeded, OSError, ValueError, RecursionError):
                # Unknown bytes may have been consumed; fail closed for this
                # opening's remaining body reads.
                read_remaining = 0
                entry["body_omitted"] = "unreadable"
                messages.append(entry)
                continue
            if not isinstance(info, dict) or type(info.get("size_refused")) is not bool:
                read_remaining = 0
                entry["body_omitted"] = "unreadable"
                messages.append(entry)
                continue
            if info["size_refused"]:
                entry["body_omitted"] = "budget"
                messages.append(entry)
                continue
            charged = info.get("record_bytes")
            if type(charged) is not int or charged < 0 or charged > read_remaining:
                read_remaining = 0
                entry["body_omitted"] = "unreadable"
                messages.append(entry)
                continue
            read_remaining -= charged
            record, due = info.get("record"), info.get("due")
            if due is False:
                entry["body_omitted"] = "not_yet_due"
                messages.append(entry)
                continue
            if record is None or due is not True:
                entry["body_omitted"] = "unreadable"
                messages.append(entry)
                continue
            if not isinstance(record, dict):
                entry["body_omitted"] = "unreadable"
                messages.append(entry)
                continue
            # A race with withdrawal/replacement or an inconsistent pointer
            # makes this no longer the queried current operator message.
            if (record.get("replaced_by") is not None
                    or record.get("id") != message_id or record.get("queue") != name
                    or record.get("seq") != seq or record.get("author") != OPERATOR_AUTHOR):
                continue
            if "body" not in record:
                entry["body_omitted"] = "unreadable"
                messages.append(entry)
                continue
            try:
                preview, truncated = _preview_text(record["body"])
                preview_bytes = len(preview.encode("utf-8"))
            except (Denied, ValueError, UnicodeError, TypeError, RecursionError, OSError):
                entry["body_omitted"] = "unreadable"
                messages.append(entry)
                continue
            if preview_bytes > preview_remaining:
                entry["body_omitted"] = "budget"
                messages.append(entry)
                continue
            preview_remaining -= preview_bytes
            entry["body_preview"] = preview
            entry["preview_truncated"] = truncated
            messages.append(entry)

        pending = bool(page.get("pending"))
        more = bool(page.get("more"))
        next_cursor = page.get("next")
        # A zero count means no previews, but the query remains available from
        # its beginning so the setting cannot make a message unreachable.
        if per_queue == 0 and rows:
            pending = more = True
            next_cursor = None
        has_more = pending or more or next_cursor is not None
        if not messages and not has_more:
            continue
        entry = {"queue": name, "author": OPERATOR_AUTHOR, "messages": messages}
        if has_more:
            entry.update({"query": query, "next": next_cursor, "pending": pending,
                          "more": more, "count": page.get("count")})
        out.append(entry)
    return out

def operator_preview_slots(rows) -> list:
    """Live preview dicts in oldest-first omission order, preserving newer messages."""
    slots: list = []
    if not isinstance(rows, list):
        return slots
    for row in reversed(rows):
        messages = row.get("messages") if isinstance(row, dict) else None
        if not isinstance(messages, list):
            continue
        for message in reversed(messages):
            if isinstance(message, dict) and "body_preview" in message:
                slots.append(message)
    return slots


def omit_operator_preview_for_prompt_budget(message) -> bool:
    """Replace one operator preview with its exact-id budget stub for the driver cap."""
    if not isinstance(message, dict):
        return False
    if "body_preview" not in message:
        return False
    message.pop("body_preview", None)
    message.pop("preview_truncated", None)
    message.pop("preview_bytes", None)
    message["body_omitted"] = "prompt_budget"
    return True
