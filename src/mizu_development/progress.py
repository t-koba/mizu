"""Work progress codec: validation, projection and admission policy.

Owns every work-specific progress field: the bounded ready-work observation,
ready-set signature and finish facts. The host keeps only generic snapshot integrity
(content identity, files, parent); it validates progress/next-step through
this codec. Pure: imports only host primitives, never ``mizu.snapshot``.

Only observer cursors (12) and sealed writer progress (8) are current.
"""
from __future__ import annotations

import datetime as dt
import re
import time
from copy import deepcopy

from mizu.kernel.queues import INTEGER_LIMIT
from mizu.config import (BOUND_OUTCOME, is_outcome_name, recorded_finish_effects,
                         role_no_progress_backoff_seconds, role_progress_signals)
from mizu.errors import Denied
from mizu.fs import DIGEST, ID, canonical


#: Signals a new progress record states. A stored record keeps the signal
#: names it was written with; validation checks their shape, not the names.
PROGRESS_SIGNALS = ("tool", "code", "state", "message", "input")
MAX_PROGRESS_SIGNALS = 16
_PROGRESS_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\Z")
#: Finish-time ready inventory facts mirror one bounded role-scoped ready page.
MAX_READY_INVENTORY_ROWS = 100
_READY_INVENTORY_KEYS = frozenset({"status", "total", "items", "signature",
                                   "coverage_complete", "unknown_blocked"})
MAX_READY_INVENTORY_BYTES = 1024 * 1024
_CURSOR_FIELDS = {"schema", "signals", "selected", "role", "has_progress",
                  "no_progress_count", "obligations_digest", "recorded_at",
                  "ready_work", "ready_work_signature"}
_OBSERVER_FIELDS = _CURSOR_FIELDS | {"ready_work_event_signature"}
_SEAL_FIELDS = _CURSOR_FIELDS | {"ready_inventory", "parked_with_undelivered_facts"}


class ObsoleteProgressRecord(Denied):
    """A retired progress schema or field requires external rewrite."""


def matches_seal(snapshot, finish) -> bool:
    """Bind run evidence to the immutable finish, independent of today's policy."""
    if not isinstance(finish, dict):
        return False
    try:
        effects = recorded_finish_effects(finish)
    except Denied:
        return False
    if "bound" in finish and (finish["outcome"] != BOUND_OUTCOME or not is_outcome_name(finish["bound"])):
        return False
    return (effects == snapshot["finish_effects"]
            and all(isinstance(finish.get(key), str) and finish[key] == snapshot[key]
                    for key in ("summary", "state", "outcome"))
            and ("next_step" in finish) == ("next_step" in snapshot)
            and finish.get("next_step") == snapshot.get("next_step"))


def requires_successor(finish) -> bool:
    """A host yield freezes this obligation even if the writer is later revoked."""
    return "bound" not in finish and recorded_finish_effects(finish)["continuation"]


def authorize_handoff(owner, record, finish) -> None:
    """Require a selectable, unbounded finish after writer seal validation."""
    handoff_step(owner, record)
    if record["outcome"] not in owner.finish_outcomes or not requires_successor(finish):
        raise Denied("Continuation requires a matching selectable finish")


def handoff_step(owner, record) -> str | None:
    """Authorize the sealing writer using pinned effects, not today's effect map.

    Host yields can carry no step; ordinary self-admission requires a concrete task.
    """
    if (owner is None or owner.workspace != "write" or record.get("author") != owner.name
            or not recorded_finish_effects(record)["continuation"]):
        raise Denied("Continuation requires a writer continuation seal")
    return validate_next_step(record["next_step"]) if "next_step" in record else None


def parking_role(config, role):
    """Turn-local tool narrowing cannot remove the unit's parking duties."""
    if config is None or role is None:
        return role
    return config.roles.get(role.name, role)


def manages_work(role) -> bool:
    """Ready-work reactions and their parking bound follow transition authority."""
    return role is not None and "work_items_transition" in role.capabilities


def bare_wait_policy(role) -> str | None:
    """Only publishers managing work must justify indefinite parking."""
    if manages_work(role) and role.workspace == "write":
        return "allow" if role.ready_work_bare_wait == "allow" else "refuse"
    return None


def carries_handoff(role, outcomes, effects) -> bool:
    """Only publishers can declare a handoff. None describes the generic tool."""
    return ((role is None or getattr(role, "workspace", None) == "write")
            and any(name in effects.continuation for name in outcomes))


def validate_next_step(value) -> str:
    """Validate the typed writer handoff; legacy prose is never an input."""
    if (not isinstance(value, str) or not 1 <= len(value) <= 4096
            or value != value.strip() or not value.isprintable()
            or value.casefold().rstrip(".") in ("none", "nothing", "n/a")):
        raise Denied("next_step requires 1–4096 printable characters without surrounding "
                     "whitespace or a placeholder; correct next_step and retry finish")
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
          or value["coverage_complete"] is not True
          or type(value["unknown_blocked"]) is not int
          or not 0 <= value["unknown_blocked"] <= MAX_READY_INVENTORY_ROWS
          or not isinstance(value["signature"], str)
          or DIGEST.fullmatch(value["signature"]) is None):
        raise Denied("Invalid snapshot ready inventory fact")
    return value


def validate_progress(value: dict, *, writer: bool | None = None) -> dict:
    """Validate exact progress fields and, when known, the enclosing carrier."""
    if not isinstance(value, dict) or type(value.get("schema")) is not int:
        raise Denied("Invalid snapshot progress record")
    schema = value["schema"]
    if schema not in (12, 8):
        raise ObsoleteProgressRecord(f"Unsupported progress schema {schema}; rewrite externally")
    if writer is not None and writer != (schema == 8):
        raise Denied("Progress does not match writer snapshot or observer cursor")
    expected = _SEAL_FIELDS if schema == 8 else _OBSERVER_FIELDS
    if value.keys() != expected:
        retired = value.keys() & {"wait_resolution_tokens", "wait_resolution_high_water",
                                  "wait_conversion", "deadline_wait_delivery"}
        if schema == 8 and value.keys() == expected - {"ready_work_signature"}:
            raise ObsoleteProgressRecord("Writer progress missing ready_work_signature; rewrite externally")
        if retired:
            raise ObsoleteProgressRecord(f"Retired progress fields {sorted(retired)}; rewrite externally")
        raise Denied("Invalid snapshot progress fields")
    ready = value["ready_work"]
    if schema == 12:
        if ready is not None:
            raise Denied("Invalid snapshot ready-work observation")
    elif ready is not None and type(ready) is not bool:
        raise Denied("Invalid snapshot ready-work observation")
    signature = value["ready_work_signature"]
    if signature is not None and (not isinstance(signature, str) or not DIGEST.fullmatch(signature)):
        raise Denied("Invalid snapshot ready-work signature")
    if schema == 12:
        event_signature = value["ready_work_event_signature"]
        if (event_signature is not None
                and (not isinstance(event_signature, str) or not DIGEST.fullmatch(event_signature))):
            raise Denied("Invalid snapshot ready-work event signature")
    if schema == 8:
        inventory = validate_ready_inventory(value["ready_inventory"])
        if inventory["status"] == "observed" and ready is not bool(inventory["total"]):
            raise Denied("Inconsistent snapshot ready-work observation")
        count = value["parked_with_undelivered_facts"]
        if (count is not None
                and (type(count) is not int or not 0 <= count <= INTEGER_LIMIT)):
            raise Denied("Invalid snapshot parked author notice count")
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


def progress_projection(value: dict | None) -> dict | None:
    """Return only current progress fields suitable for status output."""
    if value is None:
        return None
    projected = deepcopy(validate_progress(value))
    del projected["obligations_digest"]
    return projected


def _progress_role(value, config, role_name):
    """Admission and session recovery require the same role-local evidence."""
    name = value.get("role") if role_name is None else role_name
    role = config.roles.get(name)
    validate_progress(value, writer=role.workspace == "write")
    if value["role"] != name or set(value["selected"]) != set(role_progress_signals(config, role)):
        raise Denied("Progress does not match the current role policy")
    return role


def progress_disposition(record: dict, config, role_name: str | None = None,
                         current_time: float | None = None, *, deadlines=None) -> str:
    """Describe progress-based self-admission, not overall run readiness.

    Writer handoffs are validated independently of progress. Historical
    no-progress/continuation facts use the recorded pin, never today's
    mapping; a missing pin is an evidence gap and never admits.
    """
    value = record.get("progress")
    if value is None:
        return "missing_progress"
    try:
        limits = config.limits
        role_config = _progress_role(value, config, role_name)
        if role_config.workspace == "write":
            return "not_applicable"
        effects = recorded_finish_effects(record)
        if not (effects["progress"] and effects["no_progress"] and effects["continuation"]):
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
            timestamp = dt.datetime.fromisoformat(value["recorded_at"]).timestamp()
            current_time = time.time() if current_time is None else current_time
            due = timestamp + backoff
            if current_time >= due:
                return "self_admit_backoff"
            if deadlines is not None:
                deadlines.append(due)
        return "parked_no_progress"
    except (AttributeError, TypeError, ValueError, Denied):
        return "reevaluate"


def progress_self_admits(record, config, role_name, current_time=None, *, deadlines=None) -> bool:
    """Reevaluation or missing evidence never schedules a unit."""
    disposition = progress_disposition(record, config, role_name, current_time, deadlines=deadlines)
    return disposition.startswith("self_admit_")


def no_progress_recovery_due(record: dict, config, role_name: str | None = None) -> bool:
    """Whether a matching no-progress finish requires a fresh session next time.

    This is an admission-independent signal: it never schedules a run. A
    persistent session rotates only when another trigger already admits a
    unit, so recovery cannot create a no-progress spin. Historical
    no-progress uses the recorded pin, never today's mapping.
    """
    value = record.get("progress")
    if value is None:
        return False
    try:
        _progress_role(value, config, role_name)
        return (recorded_finish_effects(record)["no_progress"]
                and value["no_progress_count"] >= config.limits.no_progress_recovery_after)
    except (AttributeError, TypeError, ValueError, Denied):
        return False
