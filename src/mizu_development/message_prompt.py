"""Development queue-message presentation for unit openings."""
from __future__ import annotations

from mizu import queue_facts
from mizu.errors import Busy, Denied, LimitExceeded


def _valid_message_id(value) -> bool:
    return (isinstance(value, str) and len(value) == 32
            and all(char in "0123456789abcdef" for char in value))


def _valid_work_item_id(value) -> bool:
    return (isinstance(value, str) and len(value) == 35 and value.startswith("wi_")
            and all(char in "0123456789abcdef" for char in value[3:]))


def _shown_messages(queues, operator_messages):
    """Top-level and embedded messages the queue sections actually display."""
    for row in queues:
        messages = row.get("messages") if isinstance(row, dict) else None
        if not isinstance(messages, list):
            continue
        for message in messages:
            if not isinstance(message, dict):
                continue
            yield message
            refers = message.get("refers")
            if isinstance(refers, list):
                yield from (entry for entry in refers if isinstance(entry, dict))
    for row in operator_messages:
        messages = row.get("messages") if isinstance(row, dict) else None
        if isinstance(messages, list):
            yield from (message for message in messages if isinstance(message, dict))


def _decorate_message(message, handling):
    result = dict(message)
    message_id = result.get("id")
    if _valid_message_id(message_id):
        result["handling"] = handling[message_id]
    refers = result.get("refers")
    if isinstance(refers, list):
        result["refers"] = [_decorate_message(entry, handling) if isinstance(entry, dict) else entry
                             for entry in refers]
    return result


def _decorate_rows(rows, handling):
    decorated = []
    for row in rows:
        if not isinstance(row, dict):
            decorated.append(row)
            continue
        result = dict(row)
        messages = row.get("messages")
        if isinstance(messages, list):
            result["messages"] = [_decorate_message(message, handling)
                                   if isinstance(message, dict) else message for message in messages]
        decorated.append(result)
    return decorated


def project(context, queues, operator_messages):
    """Add bounded reply and exact-origin work facts to displayed messages.

    The host supplies only already bounded queue projections. This deployment
    owns the message-handling vocabulary and treats unavailable evidence as
    unavailable, never as an empty result.
    """
    messages = list(_shown_messages(queues, operator_messages))
    ids = list(dict.fromkeys(message["id"] for message in messages
                             if _valid_message_id(message.get("id"))))
    if not ids:
        return queues, operator_messages
    reply_ids = list(dict.fromkeys(message["id"] for message in messages
                                   if _valid_message_id(message.get("id"))
                                   and message.get("body_omitted") != "unreadable"))

    try:
        replies = queue_facts.latest_replies(context.project, context.role.name, reply_ids)
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
            RecursionError, AttributeError):
        replies = None
    try:
        work = context.config.deployment.message_origin_facts(context, ids)
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
            RecursionError, AttributeError):
        work = None

    handling = {}
    for message_id in ids:
        if replies is None or message_id not in reply_ids or message_id not in replies:
            reply = {"unavailable": True}
        else:
            row = replies[message_id]
            if row is None or (isinstance(row, str) and _valid_message_id(row)):
                reply = row
            elif row == {"unavailable": True}:
                reply = row
            else:
                reply = {"unavailable": True}

        work_item = {"unavailable": True}
        work_count = None
        if isinstance(work, dict) and message_id in work:
            row = work[message_id]
            if (isinstance(row, dict) and type(row.get("total")) is int
                    and row["total"] >= 0):
                latest = row.get("latest")
                if latest is None and row["total"] == 0:
                    work_item, work_count = None, 0
                elif (isinstance(latest, dict) and _valid_work_item_id(latest.get("id"))
                      and latest.get("status") in {"open", "doing", "blocked", "done", "dropped"}
                      and row["total"] > 0):
                    work_item = {"id": latest["id"], "status": latest["status"]}
                    work_count = row["total"]
        handling[message_id] = {"latest_reply": reply, "work_item": work_item,
                                "work_items": work_count}

    return _decorate_rows(queues, handling), _decorate_rows(operator_messages, handling)
