"""Userland validators for stored deadline/code_change/outside_fact waits.

Pre-cutover queue projection helper with no product/kernel imports. It
mirrors the stored semantics of ``mizu.work_item_waits.stored_wait`` for
exactly the three kinds the ready projection evaluates without the kernel:
``deadline`` must equal its normalized timezone-aware form, ``code_change``
requires an exact digest with optional valid smoke refs, and
``outside_fact`` stays inert and unchanged but bounded by the shared canonical
wait-byte limit. Field validation for ``outside_fact`` remains with
``work_outside_fact_liveness._wait_observation``; this module only enforces
the inert bound. Smoke refs use the same userland shape as the declared
queue (at most 64 unique exact 32-hex IDs), matching the kernel rule.
"""
from __future__ import annotations

import datetime as dt

from convert_work import (ConversionError, DIGEST, MAX_WAIT_BYTES, canonical,
                          smoke_refs_field)


def validate_deadline_wait(wait: object) -> dict:
    """Validate a stored ``deadline`` wait in normalized form."""
    if not isinstance(wait, dict) or wait.get("kind") != "deadline":
        raise ConversionError("invalid ready-work deadline wait")
    allowed = {"kind", "at", "smoke_refs"}
    required = {"kind", "at"}
    if set(wait) - allowed or not required <= set(wait):
        raise ConversionError("invalid ready-work deadline wait")
    at = wait["at"]
    if not isinstance(at, str):
        raise ConversionError("invalid ready-work deadline wait")
    try:
        moment = dt.datetime.fromisoformat(at)
    except (ValueError, TypeError, OverflowError):
        raise ConversionError("invalid ready-work deadline wait") from None
    if moment.tzinfo is None:
        raise ConversionError("invalid ready-work deadline wait")
    try:
        normalized_at = moment.isoformat(timespec="seconds")
    except (ValueError, TypeError, OverflowError):
        raise ConversionError("invalid ready-work deadline wait") from None
    normalized = {"kind": "deadline", "at": normalized_at}
    if "smoke_refs" in wait:
        smoke_refs_field(wait["smoke_refs"], "ready-work deadline wait smoke_refs")
        normalized["smoke_refs"] = wait["smoke_refs"]
    return normalized


def validate_code_change_wait(wait: object) -> dict:
    """Validate the stored ``code_change`` shape with optional smoke refs."""
    if (not isinstance(wait, dict) or wait.get("kind") != "code_change"
            or set(wait) - {"kind", "digest", "smoke_refs"}
            or "digest" not in wait
            or not isinstance(wait.get("digest"), str)
            or DIGEST.fullmatch(wait["digest"]) is None):
        raise ConversionError("code-change waiter requires an exact code_change wait")
    normalized = {"kind": "code_change", "digest": wait["digest"]}
    if "smoke_refs" in wait:
        smoke_refs_field(wait["smoke_refs"], "code-change wait smoke_refs")
        normalized["smoke_refs"] = wait["smoke_refs"]
    return normalized


def validate_outside_fact_wait(wait: object) -> dict:
    """Validate an inert stored ``outside_fact`` wait by byte bound only."""
    if not isinstance(wait, dict) or wait.get("kind") != "outside_fact":
        raise ConversionError("outside-fact waiter requires an exact outside_fact wait")
    try:
        size = len(canonical(wait))
    except (TypeError, ValueError, RecursionError) as exc:
        raise ConversionError("outside-fact wait is malformed") from exc
    if size > MAX_WAIT_BYTES:
        raise ConversionError("Stored work-item wait exceeds its bound")
    return wait
