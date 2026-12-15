"""Versioned completion contracts for development work queue writing and replay."""
from __future__ import annotations

from mizu.errors import Denied
from mizu_development.completion import MAX_EVIDENCE_BYTES, validate_inline

VERIFIED_SNAPSHOT = "verified_snapshot_v1"
HOLDER_ATTESTATION = "holder_attestation_v1"
POLICIES = (VERIFIED_SNAPSHOT, HOLDER_ATTESTATION)


class CompletionEvidenceError(Exception):
    """Fail-closed refusal for a malformed completion policy or attestation."""


def validate_attestation(evidence, maximum_bytes=MAX_EVIDENCE_BYTES):
    """Validate finite JSON without coercing or dropping any attachment fields."""
    try:
        validate_inline(evidence, ("statement",), maximum_bytes, HOLDER_ATTESTATION)
    except Denied as exc:
        raise CompletionEvidenceError(str(exc)) from None


def recorded_policy(record):
    policy = record.get("completion_policy")
    if policy not in POLICIES:
        raise CompletionEvidenceError("completion_policy: unknown completion contract")
    return policy
