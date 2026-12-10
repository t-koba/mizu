"""Authoritative queue writer for new work-item seeds.

This is the first live-writer slice. It validates and appends one immutable
``item`` event through the declared ``work`` queue; transitions, waits and
completion remain store-backed until their writer slices land.
"""
from __future__ import annotations

import datetime as dt
import hashlib

from convert_work import (
    ROLE,
    ConversionError,
    canonical,
    chain_body,
    chain_event_version,
    timestamp,
    validate_seed,
)


def _item_id(actor: str, idempotency_key: str) -> str:
    if not isinstance(actor, str) or ROLE.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    if (not isinstance(idempotency_key, str)
            or not 1 <= len(idempotency_key) <= 128):
        raise ConversionError("work-item idempotency key must be 1-128 characters")
    digest = hashlib.sha256(canonical(["direct-work-item", actor, idempotency_key])).hexdigest()
    return "wi_" + digest[:32]


def _message_id(item: str) -> str:
    digest = hashlib.sha256(canonical(["live-work-item", item, 1, "item"])).hexdigest()
    identifier = digest[:32]
    if chain_event_version(item, 1, "item", identifier):
        raise ConversionError("live work-item event identity collides with an archive identity")
    return identifier


def _stamp(value: str | None) -> str:
    if value is None:
        return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    return timestamp(value, "work-item seed created_at").isoformat(timespec="seconds")


def append_seed(queue, schema: dict, *, actor: str, idempotency_key: str,
                title: str, origin: str | None = None,
                description: str | None = None, scope: str | None = None,
                smoke_refs=None, now: str | None = None) -> dict:
    """Append one immutable seed and return its validated seed and message.

    The item identity is actor-scoped and deterministic, like the store's
    direct creation key. Repeating the exact request reuses the same queue
    message id; a conflicting request fails closed in the queue append.
    """
    item = _item_id(actor, idempotency_key)
    created_at = _stamp(now)
    seed = {
        "id": item,
        "title": title,
        "origin": origin,
        "status": "open",
        "rev": 1,
        "holder": None,
        "created_at": created_at,
        "updated_at": created_at,
    }
    if description is not None:
        seed["description"] = description
    if scope is not None:
        seed["scope"] = scope
    if smoke_refs is not None:
        seed["smoke_refs"] = smoke_refs
    validate_seed(seed, item, imported=False)
    body = chain_body(seed, item, 1, "item", schema, creator=actor)
    # Live seed time is the authenticated queue message time; only converted
    # host archives carry an explicit created_at field.
    body.pop("created_at")
    message = queue.append(
        "work", body, "role:" + actor,
        id=_message_id(item), now=created_at,
    )
    return {"item": seed, "message": message}
