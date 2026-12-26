"""Development work creation, immutable seed formats and exact retries."""
from __future__ import annotations

import datetime as dt
import hashlib
import re

from mizu.errors import Denied
from mizu.smoke_refs import validate_refs
from mizu.source_refs import validate_source_refs
from mizu.fs import canonical, identifier, now
from . import waits

ITEM_ID = re.compile(r"wi_([0-9a-f]{32})\Z")
DESCRIPTION_UNSET = object()
SCOPE_UNSET = object()
SEED_FIELDS = {"id", "title", "origin", "status", "rev", "holder", "created_at", "updated_at"}

#: Bound of a work item's opaque origin reference.
MAX_ORIGIN_CHARS = 512


def validate_origin(origin) -> None:
    """An origin is an opaque reference: a nonblank string or None."""
    if origin is None:
        return
    if (not isinstance(origin, str) or not 1 <= len(origin) <= MAX_ORIGIN_CHARS
            or not origin.strip() or "\x00" in origin):
        raise Denied(
            f"A work-item origin must be null or 1-{MAX_ORIGIN_CHARS} nonblank characters; "
            "convert legacy JSON-object origins to strings externally")


def validate_text(value, label: str) -> None:
    """Validate one bounded nonblank seed text."""
    if (not isinstance(value, str) or not 1 <= len(value) <= 4000
            or not value.strip() or "\x00" in value):
        raise Denied(f"{label} must be 1-4000 nonblank characters")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise Denied(f"{label} must be valid UTF-8") from None


def validate_scope(value) -> None:
    validate_text(value, "A work-item scope")


def validate_seed(seed, *, imported=False, actor=None) -> dict:
    """Validate an immutable seed; an imported seed may start blocked on a wait."""
    if not isinstance(seed, dict):
        raise Denied("Invalid work-item seed fields")
    blocked = imported and "wait" in seed
    held = not imported and actor is not None and seed.get("status") == "doing"
    fields = seed.keys() - {"description", "scope", "smoke_refs", "source_refs"}
    if blocked:
        fields.remove("wait")
    if "smoke_refs" in seed:
        validate_refs(seed["smoke_refs"])
    if "source_refs" in seed:
        validate_source_refs(seed["source_refs"])
    if fields != SEED_FIELDS:
        raise Denied("Invalid work-item seed fields")
    if blocked:
        waits.stored(None, seed["wait"], item=seed)
    if "description" in seed:
        validate_text(seed["description"], "Work-item description")
    if "scope" in seed:
        validate_scope(seed["scope"])
    validate_origin(seed["origin"])
    try:
        stamp = dt.datetime.fromisoformat(seed["created_at"])
    except (TypeError, ValueError):
        raise Denied("Invalid work-item seed timestamp") from None
    if (not isinstance(seed["id"], str) or ITEM_ID.fullmatch(seed["id"]) is None
            or not isinstance(seed["title"], str) or not 1 <= len(seed["title"]) <= 200
            or type(seed["rev"]) is not int or seed["rev"] != 1
            or seed["status"] != ("doing" if held else "blocked" if blocked else "open")
            or seed["holder"] != (actor if held else None)
            or stamp.tzinfo is None or seed["updated_at"] != seed["created_at"]):
        raise Denied("Invalid work-item seed")
    return seed


def make_seed(item_id: str, title: str, origin, stamp: str, *, holder=None,
              description=DESCRIPTION_UNSET, scope=SCOPE_UNSET, smoke_refs=None, source_refs=None) -> dict:
    # Absence is part of the immutable v1 shape, not a null description or a
    # null scope: a seed states a scope only when one was given.
    seed = {"id": item_id, "title": title, "origin": origin,
            "status": "doing" if holder else "open", "rev": 1, "holder": holder,
            "created_at": stamp, "updated_at": stamp}
    if smoke_refs is not None:
        seed["smoke_refs"] = smoke_refs
    if source_refs is not None:
        seed["source_refs"] = source_refs
    if description is not DESCRIPTION_UNSET:
        seed["description"] = description
    if scope is not SCOPE_UNSET:
        seed["scope"] = scope
    return validate_seed(seed, actor=holder)


def create_id(actor: str, key: str) -> str:
    identifier(actor)
    if not isinstance(key, str) or not 1 <= len(key) <= 128:
        raise Denied("Work-item idempotency key must be 1-128 characters")
    return "wi_" + hashlib.sha256(canonical(["direct-work-item", actor, key])).hexdigest()[:32]


def validate_record(item_id: str, record: dict) -> dict:
    if record.get("kind") == "imported":
        if set(record) != {"kind", "work_item"}:
            raise Denied("Invalid imported work-item creation record")
        seed = validate_seed(record["work_item"], imported=True)
        if seed["id"] != item_id:
            raise Denied("Invalid imported work-item binding")
        return record
    if set(record) != {"kind", "actor", "idempotency_key", "work_item"} or record["kind"] != "direct":
        raise Denied("Invalid direct work-item creation record")
    seed = validate_seed(record["work_item"], actor=record["actor"])
    if create_id(record["actor"], record["idempotency_key"]) != item_id or seed["id"] != item_id:
        raise Denied("Invalid direct work-item binding")
    return record


def direct(item_id, existing, *, actor, idempotency_key, title, origin, description, scope, smoke_refs, source_refs, holder=None):
    """Build a direct record or match its original seed, never a later revision."""
    if existing is not None and existing["kind"] != "direct":
        raise Denied("Conflicting work-item creation retry")
    stamp = now() if existing is None else existing["work_item"]["created_at"]
    seed = make_seed(item_id, title, origin, stamp, holder=holder, description=description, scope=scope,
                     smoke_refs=smoke_refs, source_refs=source_refs)
    record = {"kind": "direct", "actor": actor, "idempotency_key": idempotency_key,
              "work_item": seed}
    if existing is not None and existing != record:
        raise Denied("Conflicting work-item creation retry")
    return record
