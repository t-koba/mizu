"""Userland validator for stored code_change waits.

Pre-cutover queue projection helper with no product/kernel imports. It mirrors
the stored semantics of ``mizu_development.waits.stored`` for the one
published wait kind the ready projection evaluates without the kernel:
``code_change`` requires an exact digest with optional valid smoke refs. Smoke
refs use the same userland shape as the declared queue (at most 64 unique exact
32-hex IDs), matching the kernel rule.
"""
from __future__ import annotations

from mizu_development.work_records import ConversionError, DIGEST, smoke_refs_field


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
