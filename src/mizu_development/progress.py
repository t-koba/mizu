"""Work progress codec: validation, projection and admission policy.

Owns every work-specific progress field: the bounded ready-work observation,
ready-set signature, wait-resolution delivery receipts, wait-conversion
diagnostics and finish facts. The host keeps only generic snapshot integrity
(content identity, files, parent); it validates progress/next-step through
this codec. Pure: imports only host primitives, never ``mizu.snapshot``.
"""
from __future__ import annotations

import datetime as dt
import re
import time
from copy import deepcopy

from mizu import held_fact_events
from mizu.config import (MAX_NO_PROGRESS_BACKOFF_SECONDS, outcome_effects,
                         role_no_progress_backoff_seconds, role_progress_signals)
from mizu.errors import Denied
from mizu.fs import DIGEST, ID, canonical


#: Signals a new progress record states. A stored record keeps the signal
#: names it was written with; validation checks their shape, not the names.
PROGRESS_SIGNALS = ("tool", "code", "state", "message", "input")
MAX_PROGRESS_SIGNALS = 16
_WAIT_TRANSITION_TOKEN = re.compile(r"wi_[0-9a-f]{32}:[1-9][0-9]{0,2}\Z")
# The two opening pages are each bounded to at most 100 rows.
MAX_WAIT_DELIVERY_TOKENS = 200
_PROGRESS_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\Z")
#: Finish-time ready inventory facts mirror one bounded role-scoped ready page.
MAX_READY_INVENTORY_ROWS = 100
_READY_INVENTORY_KEYS = frozenset({"status", "total", "items", "signature",
                                   "coverage_complete", "unknown_blocked"})
MAX_READY_INVENTORY_BYTES = 1024 * 1024
_PROGRESS_FACT_KEYS = frozenset({"ready_inventory", "parked_with_undelivered_facts"})


def validate_next_step(value) -> str:
    """Validate the typed writer handoff; legacy prose is never an input."""
    if (not isinstance(value, str) or not 1 <= len(value) <= 4096
            or value != value.strip() or not value.isprintable()
            or value.casefold().rstrip(".") in ("none", "nothing", "n/a")):
        raise Denied("next_step requires 1–4096 printable characters without surrounding "
                     "whitespace or a placeholder; correct next_step and retry finish")
    return value


def _wait_transition_token(value) -> bool:
    return (isinstance(value, str) and _WAIT_TRANSITION_TOKEN.fullmatch(value) is not None
            and int(value.rsplit(":", 1)[1]) <= 256)


def _validate_wait_delivery_tokens(tokens):
    if (not isinstance(tokens, list) or len(tokens) > MAX_WAIT_DELIVERY_TOKENS
            or any(not _wait_transition_token(token) for token in tokens)
            or len(tokens) != len(set(tokens))):
        raise Denied("Invalid snapshot wait delivery tokens")


def validate_wait_high_water(value: dict) -> dict:
    """Validate the bounded wait-specific prefix receipt (not a ready cursor)."""
    if (not isinstance(value, dict) or set(value) != {"signature", "token"}
            or not isinstance(value["signature"], str)
            or not DIGEST.fullmatch(value["signature"])
            or value["token"] is not None and not _wait_transition_token(value["token"])):
        raise Denied("Invalid snapshot wait high water")
    return value


def validate_deadline_wait_delivery(value: dict) -> dict:
    if not isinstance(value, dict) or set(value) != {"tokens", "high_water"}:
        raise Denied("Invalid snapshot deadline delivery")
    _validate_wait_delivery_tokens(value["tokens"])
    validate_wait_high_water(value["high_water"])
    return value


def validate_ready_inventory(value: dict) -> dict:
    """Validate one bounded finish ready-inventory fact."""
    if (not isinstance(value, dict)
            or value.get("status") not in ("observed", "unknown")):
        raise Denied("Invalid snapshot ready inventory fact")
    if value["status"] == "unknown":
        if set(value) != {"status"}:
            raise Denied("Invalid snapshot ready inventory fact")
    elif (set(value) != _READY_INVENTORY_KEYS
          or type(value["total"]) is not int
          or not 0 <= value["total"] <= MAX_READY_INVENTORY_ROWS
          or not isinstance(value["items"], list)
          or len(value["items"]) != value["total"]
          or any(not isinstance(row, dict) for row in value["items"])
          or len(canonical(value["items"])) > MAX_READY_INVENTORY_BYTES
          or type(value["coverage_complete"]) is not bool
          or value["coverage_complete"] is not True
          or type(value["unknown_blocked"]) is not int
          or not 0 <= value["unknown_blocked"] <= MAX_READY_INVENTORY_ROWS
          or not isinstance(value["signature"], str)
          or DIGEST.fullmatch(value["signature"]) is None):
        raise Denied("Invalid snapshot ready inventory fact")
    return value


def validate_progress(value: dict) -> dict:
    """Validate compact immutable progress; legacy schemas stay readable.

    Schema 1 is the original progress record. Schema 2 adds the bounded finish-time
    ready-work observation; schema 3 adds the prompt ready-set signature; schemas
    4–5 add exact wait-resolution delivery receipts. Schema 6 adds a bounded
    writer wait-conversion diagnostic to any schema-2–5 record. Schema 7 records
    ready work without a proven held structured wait, independently of liveness.
    Schema 8 adds bounded finish facts to the current schema-2–5 base: the
    ready inventory (observed or unknown) and pending held-fact count (or
    unknown). Schema 9 adds separate deadline delivery receipts to schema 8
    with a ready signature. These are observations, never an outcome verdict.
    """
    fields_v1 = {"schema", "signals", "selected", "role", "has_progress",
                 "no_progress_count", "obligations_digest", "recorded_at"}
    fields_v2 = fields_v1 | {"ready_work"}
    fields_v3 = fields_v2 | {"ready_work_signature"}
    fields_v4 = fields_v3 | {"wait_resolution_tokens"}
    fields_v5 = fields_v4 | {"wait_resolution_high_water"}
    base_fields = {1: fields_v1, 2: fields_v2, 3: fields_v3, 4: fields_v4, 5: fields_v5}
    if not isinstance(value, dict):
        raise Denied("Invalid snapshot progress record")
    schema = value.get("schema")
    if type(schema) is not int or schema not in (1, 2, 3, 4, 5, 6, 7, 8, 9):
        raise Denied("Invalid snapshot progress schema")
    fact_fields = set(value) & _PROGRESS_FACT_KEYS
    base_keys = set(value) - fact_fields
    if schema in (8, 9):
        if schema == 9:
            if "deadline_wait_delivery" not in value:
                raise Denied("Missing snapshot deadline delivery")
            validate_deadline_wait_delivery(value["deadline_wait_delivery"])
            base_keys.remove("deadline_wait_delivery")
        if fact_fields != _PROGRESS_FACT_KEYS:
            raise Denied("Invalid snapshot progress facts")
        base_schema = next((version for version, fields in base_fields.items()
                            if frozenset(fields) == frozenset(base_keys)), None)
        if base_schema is None or base_schema < (3 if schema == 9 else 2):
            raise Denied("Invalid snapshot progress record")
    elif schema in (6, 7):
        if fact_fields or "wait_conversion" not in value:
            raise Denied("Invalid snapshot progress record")
        base = frozenset(base_keys - {"wait_conversion"})
        base_schema = next((version for version, fields in base_fields.items()
                            if frozenset(fields) == base), None)
        if base_schema is None or base_schema < 2:
            raise Denied("Invalid snapshot progress record")
    else:
        if fact_fields:
            raise Denied("Invalid snapshot progress facts")
        base_schema = schema
        if base_keys != base_fields[schema]:
            raise Denied("Invalid snapshot progress record")
    if "ready_work" in value:
        ready = value["ready_work"]
        if ready is not None and type(ready) is not bool:
            raise Denied("Invalid snapshot ready-work observation")
    if "ready_work_signature" in value:
        signature = value["ready_work_signature"]
        if signature is not None and (not isinstance(signature, str) or not DIGEST.fullmatch(signature)):
            raise Denied("Invalid snapshot ready-work signature")
    if "wait_resolution_tokens" in value:
        _validate_wait_delivery_tokens(value["wait_resolution_tokens"])
    if "wait_resolution_high_water" in value:
        validate_wait_high_water(value["wait_resolution_high_water"])
    if "ready_inventory" in value:
        validate_ready_inventory(value["ready_inventory"])
    if "parked_with_undelivered_facts" in value:
        count = value["parked_with_undelivered_facts"]
        if (count is not None
                and (type(count) is not int or not 0 <= count <= held_fact_events.MAX_FACTS)):
            raise Denied("Invalid snapshot parked held-fact count")
    if schema in (6, 7):
        conversion = value["wait_conversion"]
        if (not isinstance(conversion, dict)
                or set(conversion) != {"status", "reason", "wait_kind", "backoff_seconds"}
                or conversion.get("status") != "converted"
                or (conversion.get("reason") == "ready_work_with_pending_structured_wait"
                    and (conversion.get("wait_kind") is None
                         or not isinstance(conversion.get("wait_kind"), str)
                         or not ID.fullmatch(conversion["wait_kind"])))
                or (conversion.get("reason") == "ready_work_without_proven_structured_wait"
                    and conversion.get("wait_kind") is not None)
                or conversion.get("reason") not in (
                    "ready_work_with_pending_structured_wait",
                    "ready_work_without_proven_structured_wait")
                or (schema == 6 and conversion.get("reason") !=
                    "ready_work_with_pending_structured_wait")
                or (schema == 7 and conversion.get("reason") !=
                    "ready_work_without_proven_structured_wait")
                or type(conversion.get("backoff_seconds")) is not int
                or not 1 <= conversion["backoff_seconds"] <= MAX_NO_PROGRESS_BACKOFF_SECONDS
                or value.get("ready_work") is not True):
            raise Denied("Invalid snapshot writer wait-conversion diagnostic")
    signals = value["signals"]
    if (not isinstance(signals, dict) or not 1 <= len(signals) <= MAX_PROGRESS_SIGNALS
            or any(not isinstance(name, str) or not ID.fullmatch(name)
                   or type(flag) is not bool for name, flag in signals.items())):
        raise Denied("Invalid snapshot progress signals")
    selected = value["selected"]
    if (not isinstance(selected, list) or len(selected) > len(signals)
            or any(not isinstance(name, str) or name not in signals for name in selected)
            or len(selected) != len(set(selected))):
        raise Denied("Invalid snapshot progress policy")
    if not isinstance(value["role"], str) or not ID.fullmatch(value["role"]):
        raise Denied("Invalid snapshot progress role")
    has_progress = any(signals[name] for name in selected)
    if type(value["has_progress"]) is not bool or value["has_progress"] != has_progress:
        raise Denied("Invalid snapshot progress result")
    count = value["no_progress_count"]
    if (type(count) is not int or not 0 <= count <= 101
            or has_progress and count != 0):
        raise Denied("Invalid snapshot no-progress count")
    obligations_digest = value["obligations_digest"]
    if not isinstance(obligations_digest, str) or not DIGEST.fullmatch(obligations_digest):
        raise Denied("Invalid snapshot progress obligation digest")
    stamp = value["recorded_at"]
    if not isinstance(stamp, str) or len(stamp) > 64 or not _PROGRESS_TIMESTAMP.fullmatch(stamp):
        raise Denied("Invalid snapshot progress timestamp")
    try:
        parsed = dt.datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("timezone required")
        parsed.timestamp()
    except (ValueError, OverflowError, OSError) as exc:
        raise Denied("Invalid snapshot progress timestamp") from exc
    return value

def progress_timestamp(value: dict) -> float | None:
    """Return a validated progress timestamp, or None for malformed evidence."""
    try:
        validate_progress(value)
        return dt.datetime.fromisoformat(value["recorded_at"].replace("Z", "+00:00")).timestamp()
    except (Denied, OverflowError, OSError, ValueError, TypeError):
        return None


def progress_projection(value: dict | None) -> dict | None:
    """Return only schema-bounded progress fields suitable for status output."""
    if value is None:
        return None
    validate_progress(value)
    projected = {"schema": value["schema"],
                 "signals": dict(value["signals"]),
                 "selected": list(value["selected"]), "role": value["role"],
                 "has_progress": value["has_progress"],
                 "no_progress_count": value["no_progress_count"],
                 "recorded_at": value["recorded_at"]}
    if "ready_work" in value:
        projected["ready_work"] = value["ready_work"]
    if "ready_work_signature" in value:
        projected["ready_work_signature"] = value["ready_work_signature"]
    if "wait_resolution_tokens" in value:
        projected["wait_resolution_tokens"] = list(value["wait_resolution_tokens"])
    if "wait_resolution_high_water" in value:
        projected["wait_resolution_high_water"] = dict(value["wait_resolution_high_water"])
    # Content-addressed manifests remain immutable. Do not project retired receipts.
    if value["schema"] == 9:
        projected["schema"] = 8
    if "wait_conversion" in value:
        projected["wait_conversion"] = dict(value["wait_conversion"])
    for name in sorted(_PROGRESS_FACT_KEYS):
        if name in value:
            projected[name] = deepcopy(value[name])
    return projected


def progress_disposition(value: dict | None, outcome: str, config=None,
                         role_name: str | None = None, current_time: float | None = None) -> str:
    """Describe progress-based self-admission, not overall run readiness.

    Writer handoffs are validated independently of progress.
    """
    if value is None:
        return "legacy_behavior"
    try:
        validate_progress(value)
        limits = config.limits
        roles = getattr(config, "roles", None)
        role = value["role"] if role_name is None else role_name
        role_config = roles.get(role) if isinstance(roles, dict) else None
        selected = role_progress_signals(config, role_config)
        if set(value["selected"]) != set(selected) or value["role"] != role:
            return "reevaluate"
        if getattr(role_config, "workspace", None) == "write":
            return "not_applicable"
        effects = outcome_effects(config, role_config)
        if outcome not in effects.no_progress or outcome not in effects.continuation:
            return "not_applicable"
        allowance = limits.no_progress_continuations
        # Effective per-role timer: roles.<name>.no_progress_backoff_seconds
        # when set, else the read-only project limit.
        backoff = role_no_progress_backoff_seconds(config, role_config)
        if value["has_progress"]:
            return "self_admit_progress"
        if value["no_progress_count"] <= allowance:
            return "self_admit_allowance"
        if backoff > 0:
            timestamp = progress_timestamp(value)
            current_time = time.time() if current_time is None else current_time
            if timestamp is not None and current_time >= timestamp + backoff:
                return "self_admit_backoff"
        return "parked_no_progress"
    except (AttributeError, TypeError, ValueError, Denied):
        return "reevaluate"


def no_progress_recovery_due(value: dict | None, outcome: str, config,
                             role_name: str | None = None) -> bool:
    """Whether a matching no-progress finish requires a fresh session next time.

    This is an admission-independent signal: it never schedules a run. A
    persistent session rotates only when another trigger already admits a
    unit, so recovery cannot create a no-progress spin.
    """
    if value is None:
        return False
    try:
        validate_progress(value)
        limits = config.limits
        role = value["role"] if role_name is None else role_name
        roles = getattr(config, "roles", None)
        role_config = roles.get(role) if isinstance(roles, dict) else None
        if outcome not in outcome_effects(config, role_config).no_progress:
            return False
        if getattr(role_config, "workspace", None) != "write":
            return False
        try:
            selected = tuple(role_progress_signals(config, role_config))
        except Exception:
            selected = tuple(limits.progress_signals)
        return (value["role"] == role
                and set(value["selected"]) == set(selected)
                and not value["has_progress"]
                and value["no_progress_count"] >= limits.no_progress_recovery_after)
    except (AttributeError, TypeError, ValueError, Denied):
        return False
