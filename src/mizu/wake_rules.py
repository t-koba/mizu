"""Generic role wake rules over recorded facts.

A wake rule is one bounded, fail-closed configuration claim: when every
condition it states holds over the facts the kernel already records, the
role may wake. Rules are alternatives (any firing rule wakes); conditions
inside one rule are conjunctive. Rules are additive beside the fixed
trigger menu (immediate / batched / interval / calendar): they never
suppress a menu wake and never bypass another gate; they add wake routes
the menu cannot express, e.g.::

    [[roles.worker.wake_rules]]
    queue = "insights"
    pending = 10            # also wake once ten deliveries wait in the queue

    [[roles.reporter.wake_rules]]
    in_seconds = 900        # wake once 900s passed since the last unit finished

    [[roles.worker.wake_rules]]
    event = "unit_failure"  # also wake when that event kind is present

An ``in_seconds`` condition on a role that has never woken holds at once:
the first wake establishes the baseline the interval then measures from,
so an interval-shaped rule can originate the wake it repeats.

Validation is strict: unknown keys, wrong types (bools are not ints),
out-of-bound numbers, duplicate rules and condition-less rules are refused
at configuration load. A rule naming a queue counts deliveries in that
queue; an undeclared queue name is refused when the whole configuration
is assembled (see config.load), so a typo can never silently disarm a rule.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from .errors import ConfigError

#: Bounds mirror the neighboring per-role numeric policies.
MAX_WAKE_RULES = 16
MAX_PENDING = 1_000_000
MAX_SECONDS = 1073741824

_FIELDS = frozenset({"queue", "pending", "oldest_seconds", "in_seconds", "event"})
_QUEUE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*\Z")


@dataclass(frozen=True)
class WakeRule:
    """One conjunctive wake condition set; see module docstring."""

    queue: str | None = None
    pending: int | None = None
    oldest_seconds: int | None = None
    in_seconds: int | None = None
    event: str | None = None


@dataclass(frozen=True)
class WakeFacts:
    """Recorded facts one rule evaluation consults (never raises)."""

    pending: dict[str, int]
    oldest_seconds: dict[str, float]
    events: frozenset[str]
    #: Seconds since the role's last unit finished; None means it has never
    #: finished, which satisfies an ``in_seconds`` condition (the first wake
    #: establishes the baseline).
    since_wake_seconds: float | None = None


def _number(value, label: str, maximum: int) -> int:
    if type(value) is not int or not 1 <= value <= maximum:
        raise ConfigError(f"{label} must be an integer in 1-{maximum}")
    return value


def parse_wake_rules(value, role_name: str, *, event_kinds) -> tuple[WakeRule, ...]:
    """Validate the raw ``roles.<name>.wake_rules`` value (fail closed)."""
    label = f"roles.{role_name}.wake_rules"
    if value is None:
        return ()
    if not isinstance(value, list):
        raise ConfigError(f"{label} must be a list of rule tables")
    if len(value) > MAX_WAKE_RULES:
        raise ConfigError(f"{label} holds at most {MAX_WAKE_RULES} rules")
    rules = []
    for index, raw in enumerate(value):
        where = f"{label}[{index}]"
        if not isinstance(raw, dict):
            raise ConfigError(f"{where} must be a table")
        unknown = set(raw) - _FIELDS
        if unknown:
            raise ConfigError(f"{where} has unknown keys: {', '.join(sorted(unknown))}")
        queue = raw.get("queue")
        if queue is not None and (not isinstance(queue, str)
                                  or not _QUEUE_NAME.fullmatch(queue)
                                  or len(queue) > 128):
            raise ConfigError(f"{where}.queue must be a queue name")
        pending = raw.get("pending")
        if pending is not None:
            pending = _number(pending, f"{where}.pending", MAX_PENDING)
        oldest = raw.get("oldest_seconds")
        if oldest is not None:
            oldest = _number(oldest, f"{where}.oldest_seconds", MAX_SECONDS)
        if (pending is not None or oldest is not None) and queue is None:
            raise ConfigError(f"{where} pending/oldest_seconds require queue")
        if queue is not None and pending is None and oldest is None:
            raise ConfigError(f"{where}.queue requires pending or oldest_seconds")
        in_seconds = raw.get("in_seconds")
        if in_seconds is not None:
            in_seconds = _number(in_seconds, f"{where}.in_seconds", MAX_SECONDS)
        event = raw.get("event")
        if event is not None and (not isinstance(event, str) or event not in event_kinds):
            raise ConfigError(f"{where}.event must be a supported wake kind")
        if pending is None and oldest is None and in_seconds is None and event is None:
            raise ConfigError(f"{where} states no wake condition")
        rules.append(WakeRule(queue=queue, pending=pending, oldest_seconds=oldest,
                              in_seconds=in_seconds, event=event))
    if len(set(rules)) != len(rules):
        raise ConfigError(f"{label} must not contain duplicate rules")
    return tuple(rules)


def delay(rule: WakeRule, facts: WakeFacts) -> float | None:
    """Seconds to eligibility: zero if due, None if time alone cannot suffice."""
    if rule.event is not None and rule.event not in facts.events:
        return None
    if rule.pending is not None and facts.pending.get(rule.queue, 0) < rule.pending:
        return None
    remaining = 0.0
    if rule.oldest_seconds is not None:
        age = facts.oldest_seconds.get(rule.queue)
        if age is None:
            return None
        remaining = max(remaining, rule.oldest_seconds - age)
    if rule.in_seconds is not None and facts.since_wake_seconds is not None:
        remaining = max(remaining, rule.in_seconds - facts.since_wake_seconds)
    return remaining


def next_delay(rules, facts: WakeFacts, *, future_only=False) -> float | None:
    """Earliest eligible alternative. A dispatch hold needs a new edge, not a level."""
    return min((seconds for rule in rules if (seconds := delay(rule, facts)) is not None
                and (seconds or not future_only)), default=None)
