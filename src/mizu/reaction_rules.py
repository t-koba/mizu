"""Bounded, pure selection of caller-declared action descriptors.

Facts are opaque names mapped to observed non-negative counts. Rules are
opaque declarations pairing a name, a fact name, a threshold and an action
descriptor. ``select`` returns the action of every rule whose observed value
reaches its threshold, in declaration order, with one action per rule name.

Nothing here knows what a fact or an action means: all names, thresholds and
descriptors come from the caller. Inputs are untrusted. The constants below
are mechanism limits rather than operator settings; oversized containers are
refused, malformed entries are skipped, and a result that exceeds its byte
budget is cut short. Any unexpected problem yields an empty result. Inputs
are never changed and each returned descriptor is an independent copy.
"""
from __future__ import annotations

import copy
import json
from collections.abc import Mapping, Sequence
from typing import Any

#: Mechanism bounds; none is an operator setting.
MAX_RULES = 256
MAX_RULE_NAME_CHARS = 64
MAX_FACT_NAME_CHARS = 64
MAX_FACTS = 4096
MAX_FACT_VALUE = (1 << 63) - 1
MAX_AT_LEAST = (1 << 63) - 1
MAX_ACTION_BYTES = 16 * 1024
MAX_ACTIONS = 64
MAX_TOTAL_BYTES = 64 * 1024

_RULE_KEYS = frozenset({"name", "fact", "at_least", "action"})


def _name(value: Any, maximum: int) -> bool:
    """Opaque names are bounded, non-empty strings; their content is not read."""
    return isinstance(value, str) and 0 < len(value) <= maximum


def _count(value: Any, maximum: int) -> bool:
    """Counts are exact bounded integers; booleans are not counts."""
    return type(value) is int and 0 <= value <= maximum


def _serialize(value: dict) -> bytes | None:
    """Canonical bytes for the byte bounds, or None for no bounded encoding."""
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":"), allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, UnicodeError, RecursionError, OverflowError):
        return None


def _candidate(rule: Any, observed: Mapping[str, int] | None) -> tuple[str, dict, int] | None:
    """Validate one declaration, also requiring a match if facts are supplied."""
    try:
        if not isinstance(rule, Mapping) or set(rule) != _RULE_KEYS:
            return None
        name, fact, at_least, action = (
            rule["name"], rule["fact"], rule["at_least"], rule["action"])
        if not _name(name, MAX_RULE_NAME_CHARS) or not _name(fact, MAX_FACT_NAME_CHARS):
            return None
        if (not _count(at_least, MAX_AT_LEAST)
                or (observed is not None and observed.get(fact, 0) < at_least)):
            return None
        if not isinstance(action, dict):
            return None
        encoded = _serialize(action)
        if encoded is None or len(encoded) > MAX_ACTION_BYTES:
            return None
        return name, action, len(encoded)
    except Exception:
        return None


def valid_rule(rule: Any) -> bool:
    """Check a rule declaration against the same schema and bounds as selection."""
    return _candidate(rule, None) is not None


def select(facts: Mapping[Any, Any], rules: Sequence[Any]) -> list[dict]:
    """Select matching action copies in declaration order under all bounds.

    An absent, malformed or negative fact counts as zero. The first selected
    rule for a name wins; a declaration that yields no action does not reserve
    its name. Truncation keeps the earliest actions whose canonical encodings
    fit within ``MAX_TOTAL_BYTES``.
    """
    try:
        if not isinstance(facts, Mapping) or len(facts) > MAX_FACTS:
            return []
        if (not isinstance(rules, Sequence) or isinstance(rules, (str, bytes, bytearray))
                or len(rules) > MAX_RULES):
            return []

        observed = {}
        for fact, value in facts.items():
            if _name(fact, MAX_FACT_NAME_CHARS) and _count(value, MAX_FACT_VALUE):
                observed[fact] = value

        selected = []
        seen = set()
        total = 0
        for rule in rules:
            if len(selected) >= MAX_ACTIONS:
                break
            candidate = _candidate(rule, observed)
            if candidate is None:
                continue
            name, action, size = candidate
            if name in seen:
                continue
            if total + size > MAX_TOTAL_BYTES:
                break
            selected.append(copy.deepcopy(action))
            seen.add(name)
            total += size
        return selected
    except Exception:
        return []
