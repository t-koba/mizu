"""Bounded routing of durable unit-failure facts to subscribing roles.

The failure fact written by :mod:`mizu.run_health` is authoritative: one
bounded file per source role, with a generation that distinguishes a new
failure from one already seen. This module only projects the latest fact of
each configured source role into the opening of an observer that subscribes
to ``unit_failure`` through ``roles.<name>.event_wakes``. It never interprets
the recorded error text.

Each observer owns one small acknowledgement file mapping a source role to the
highest generation it has explicitly acknowledged, to the highest generation
actually delivered into an opening, and to the highest generation attempted
without a handoff. Delivery bounds automatic retries: the same source generation
is delivered once per observer, while acknowledgement remains an explicit,
separate act by a completed unit. An attempt that never reached a unit is paced
without being marked delivered; an operator-configured spacing can re-admit it.
Reads touch only configured role names and bounded files; malformed or oversized
state fails closed. Tokens are observer-bound like work-item event tokens and
add no authority: acknowledgement also requires a delivered token selected in a
completed unit.
"""
from __future__ import annotations

import datetime as dt
import math

from .errors import Denied
from .fs import canonical, digest, identifier, mkdir, now, read_json, write_json
from .run_health import (FAILURE_EVENT_KIND, MAX_ERROR_TEXT, MAX_FAILURE_EVENT_BYTES,
                         MAX_FAILURE_GENERATION, MAX_UNIT_CHARS, read_failure_event)
from .smoke_refs import record_lock

SOURCE = FAILURE_EVENT_KIND
SCHEMA = 3
#: Ceiling for one observer's durable acknowledgement generation map.
MAX_ACK_BYTES = 8192

_ROW_KEYS = frozenset({"event", "source", "role", "unit", "error_class", "error",
                       "at", "generation", "evidence"})
_TOKEN_KEYS = frozenset({*_ROW_KEYS, "ack_token"})


def observer_path(project, observer):
    return project.root / "health" / "events" / "acks" / f"{identifier(observer)}.json"


def _identity(source, generation):
    return f"{SOURCE}:{source}:{generation}"


def _evidence(source):
    return f"health/events/{source}.json"


def _token(observer, payload):
    """Observer-bound token over the exact delivered payload."""
    return digest(canonical({"role": identifier(observer), "payload": payload}))


def _row(fact):
    """Project one validated durable fact without interpreting its text."""
    source = fact["role"]
    generation = fact["generation"]
    if (not isinstance(fact["error_class"], str)
            or len(fact["error_class"]) > MAX_UNIT_CHARS
            or len(fact["error"]) > MAX_ERROR_TEXT
            or len(fact["unit"]) > MAX_UNIT_CHARS
            or len(fact["at"]) > MAX_UNIT_CHARS):
        raise Denied("Invalid unit-failure fact for routing")
    return {"event": _identity(source, generation), "source": SOURCE, "role": source,
            "unit": fact["unit"], "error_class": fact["error_class"], "error": fact["error"],
            "at": fact["at"], "generation": generation, "evidence": _evidence(source)}


_ACK_KEYS = {"schema", "role", "acked", "seen", "attempted"}


def _validate_acks(value, observer, *, check_attempted=True):
    # Ack state exists only in the current schema; obsolete shapes are
    # malformed, never upgraded. Writers validate every map; readers may
    # leave pacing state to the caller so malformed attempts fail closed
    # instead of admitting a fact.
    if (not isinstance(value, dict) or value.get("role") != observer
            or type(value.get("schema")) is not int or value["schema"] != SCHEMA
            or not isinstance(value.get("acked"), dict)):
        raise Denied("Malformed unit-failure acknowledgement state")
    if set(value) != _ACK_KEYS:
        raise Denied("Malformed unit-failure acknowledgement state")
    seen = value["seen"]
    if (not isinstance(seen, dict)
            or len(canonical({"acked": value["acked"], "seen": seen})) > MAX_ACK_BYTES):
        raise Denied("Malformed unit-failure acknowledgement state")
    for mapping in (value["acked"], seen):
        for source, generation in mapping.items():
            identifier(source)
            if (type(generation) is not int
                    or not 0 <= generation <= MAX_FAILURE_GENERATION):
                raise Denied("Malformed unit-failure acknowledgement generation")
    attempted = value["attempted"]
    if not check_attempted:
        return
    if not isinstance(attempted, dict):
        raise Denied("Malformed unit-failure attempt state")
    for source, record in attempted.items():
        identifier(source)
        if (not isinstance(record, dict) or set(record) != {"generation", "at"}
                or type(record["generation"]) is not int
                or not 0 <= record["generation"] <= MAX_FAILURE_GENERATION
                or not isinstance(record["at"], str) or len(record["at"]) > MAX_UNIT_CHARS):
            raise Denied("Malformed unit-failure attempt state")
    if len(canonical({"acked": value["acked"], "seen": seen,
                      "attempted": attempted})) > MAX_ACK_BYTES:
        raise Denied("Malformed unit-failure acknowledgement state")


def _read_acks(project, observer, roles=None, *, check_attempted=True):
    """One validated generation of an observer's map, or an empty new map."""
    identifier(observer)
    try:
        value = read_json(observer_path(project, observer), None, max_bytes=MAX_ACK_BYTES)
    except FileNotFoundError:
        value = None
    if value is None:
        return {"schema": SCHEMA, "role": observer, "acked": {}, "seen": {}, "attempted": {}}
    _validate_acks(value, observer, check_attempted=check_attempted)
    attempted = value["attempted"]
    state = {"schema": SCHEMA, "role": observer, "acked": value["acked"],
             "seen": value["seen"],
             "attempted": attempted if isinstance(attempted, dict) else None}
    if roles is None:
        return state
    # State for a role not configured in this project is retained but never
    # selected as a wake source.
    filtered = {**state,
                "acked": {source: generation for source, generation in state["acked"].items()
                          if source in roles},
                "seen": {source: generation for source, generation in state["seen"].items()
                         if source in roles}}
    if isinstance(state["attempted"], dict):
        filtered["attempted"] = {source: record for source, record in state["attempted"].items()
                                 if source in roles}
    return filtered


def _as_datetime(value):
    """Parse an ISO instant (or an epoch number) as an aware UTC datetime."""
    if type(value) in (int, float):
        return dt.datetime.fromtimestamp(value, dt.timezone.utc)
    if not isinstance(value, str):
        raise TypeError("Invalid instant")
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=dt.timezone.utc)


def _retry_due(attempt, current_time, retry_seconds, deadlines):
    """Whether an explicitly configured spacing has elapsed for one attempt."""
    if (type(retry_seconds) is not int or retry_seconds <= 0
            or type(current_time) not in (int, float)):
        return False
    try:
        if not math.isfinite(current_time):
            return False
        due = _as_datetime(attempt["at"]) + dt.timedelta(seconds=retry_seconds)
        if _as_datetime(current_time) >= due:
            return True
        if deadlines is not None:
            deadlines.append(due.timestamp())
        return False
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return False


def for_role(project, config, role, current_time, *, deadlines=None):
    """Use one subscription and retry policy for dispatch and daemon probes.

    Collect at most one future retry per configured source in the same read.
    """
    from .config import failure_reaction
    return pending(project, role.name, roles=tuple(config.roles),
                   subscribed=SOURCE in role.event_wakes, current_time=current_time,
                   retry_seconds=failure_reaction(config)["retry_seconds"], deadlines=deadlines)


def pending(project, observer, *, roles=None, subscribed=True, current_time=None,
            retry_seconds=0, deadlines=None):
    """One latest unacknowledged fact per configured source role.

    ``subscribed`` reflects ``roles.<name>.event_wakes``: an unsubscribed
    observer sees no failure facts. A generation already delivered into an
    opening is not pending again; acknowledgement is a separate act. A
    generation attempted without a handoff is likewise paced until a higher
    generation arrives or a positive ``retry_seconds`` has elapsed at a finite
    ``current_time``. A role never routes its own failure to
    itself: a failed unit cannot acknowledge it, so self-routing would repeat
    the fact on every event-triggered run. Malformed facts or acknowledgement
    state fail closed instead of guessing a generation.
    """
    identifier(observer)
    page = {"role": observer, "subscribed": (SOURCE,) if subscribed else (), "events": []}
    if not subscribed:
        return page
    names = tuple(project.roles if roles is None else roles)
    for name in names:
        identifier(name)
    state = _read_acks(project, observer, roles=set(names), check_attempted=False)
    if state["attempted"] is None:
        return page  # Unreadable pacing state contributes no event.
    rows = []
    for name in names:
        if name == observer:
            continue  # A failed role cannot acknowledge its own fact; no loop.
        fact = read_failure_event(project, name)
        if fact is None:
            continue
        generation = fact["generation"]
        delivered = max(state["acked"].get(name, -1), state["seen"].get(name, -1))
        if generation <= delivered:
            continue
        attempt = state["attempted"].get(name)
        if attempt is not None:
            if (not isinstance(attempt, dict) or set(attempt) != {"generation", "at"}
                    or type(attempt["generation"]) is not int
                    or not 0 <= attempt["generation"] <= MAX_FAILURE_GENERATION
                    or not isinstance(attempt["at"], str)
                    or len(attempt["at"]) > MAX_UNIT_CHARS):
                continue  # Malformed pacing state: no event from this source.
            if (attempt["generation"] >= generation
                    and not _retry_due(attempt, current_time, retry_seconds, deadlines)):
                continue
        rows.append(_row(fact))
    return {**page, "events": rows}


def delivery(observer, page):
    """Add observer-bound acknowledgment tokens to a pending page (pure)."""
    identifier(observer)
    if (not isinstance(page, dict) or set(page) != {"role", "subscribed", "events"}
            or page["role"] != observer or not isinstance(page["events"], list)
            or not isinstance(page["subscribed"], tuple)):
        raise Denied("Invalid unit-failure event page")
    rows = []
    for row in page["events"]:
        if not isinstance(row, dict) or set(row) != _ROW_KEYS:
            raise Denied("Invalid unit-failure event row")
        rows.append({**row, "ack_token": _token(observer, row)})
    return {**page, "events": rows}


def _validated_payload(observer, event):
    if not isinstance(event, dict) or set(event) != _TOKEN_KEYS:
        raise Denied("Invalid unit-failure acknowledgement event")
    payload = {key: value for key, value in event.items() if key != "ack_token"}
    if event["ack_token"] != _token(observer, payload):
        raise Denied("Unit-failure acknowledgement binding changed")
    source = payload.get("role")
    identifier(source)
    if (payload.get("source") != SOURCE
            or payload.get("event") != _identity(source, payload.get("generation"))
            or payload.get("evidence") != _evidence(source)
            or not isinstance(payload.get("unit"), str) or len(payload["unit"]) > MAX_UNIT_CHARS
            or not isinstance(payload.get("error_class"), str)
            or len(payload["error_class"]) > MAX_UNIT_CHARS
            or not isinstance(payload.get("error"), str) or len(payload["error"]) > MAX_ERROR_TEXT
            or not isinstance(payload.get("at"), str)
            or len(payload["at"]) > MAX_UNIT_CHARS
            or type(payload.get("generation")) is not int
            or not 0 <= payload["generation"] <= MAX_FAILURE_GENERATION
            or len(canonical(payload)) > MAX_FAILURE_EVENT_BYTES):
        raise Denied("Invalid unit-failure acknowledgement event")
    return payload


def _validated_attempt(observer, event):
    """Validate an opening failure row with or without an added delivery token."""
    if not isinstance(event, dict):
        raise Denied("Invalid unit-failure attempt event")
    payload = {key: value for key, value in event.items() if key != "ack_token"}
    if set(payload) != _ROW_KEYS:
        raise Denied("Invalid unit-failure attempt event")
    token = event.get("ack_token")
    identifier(observer)
    return _validated_payload(
        observer, {**payload, "ack_token": _token(observer, payload) if token is None else token})


def _later_at(stored, incoming):
    """Later of two ISO instants; fall back to ``incoming`` if either is bad."""
    try:
        return stored if _as_datetime(stored) >= _as_datetime(incoming) else incoming
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return incoming


def record_attempt(project, observer, events, *, at=None):
    """Pace opening facts that were never handed to a unit.

    Host-only, after a terminal failure before the prompt handoff. Only the
    highest attempted generation per source is stored; no fact is delivered or
    acknowledged, and neither delivery map is changed. Never raises, so
    bookkeeping cannot alter the failure it observes.
    """
    try:
        identifier(observer)
        if not isinstance(events, (list, tuple)) or not events:
            return
        when = now() if at is None else at
        if not isinstance(when, str) or not when:
            return
        selected = []
        for event in events:
            try:
                selected.append(_validated_attempt(observer, event))
            except Exception:
                continue
        if not selected:
            return
        with record_lock(project.root):
            state = _read_acks(project, observer)
            changed = False
            for payload in selected:
                source = payload["role"]
                generation = payload["generation"]
                previous = state["attempted"].get(source)
                if (isinstance(previous, dict) and type(previous.get("generation")) is int
                        and previous["generation"] > generation):
                    continue  # A lower generation is stale; never regress.
                at = when
                if (isinstance(previous, dict) and previous.get("generation") == generation):
                    # A repeat attempt on the same generation restarts the
                    # spacing window, but an out-of-order earlier instant must
                    # not move it backwards.
                    at = _later_at(previous.get("at"), when)
                state["attempted"][source] = {"generation": generation, "at": at}
                changed = True
            if changed:
                _validate_acks(state, observer)
                path = observer_path(project, observer)
                mkdir(path.parent)
                write_json(path, state)
    except Exception:
        return


def acknowledgement_payload(observer, event):
    """Validate one delivered token and its frozen payload before finish."""
    return _validated_payload(identifier(observer), event)


def record_delivery(project, observer, events):
    """Bind delivered event generations without acknowledging them.

    Host-only, at the prompt handoff boundary. A fact handed to a unit is a
    delivered fact whether the unit succeeds or fails; recording it here keeps
    a failed opt-in observer from re-admitting on the same source generation.
    """
    identifier(observer)
    if not isinstance(events, list):
        raise Denied("Invalid unit-failure delivery batch")
    if not events:
        return  # No delivery to record: do not read state or take the writer lock.
    selected = [acknowledgement_payload(observer, event) for event in events]
    with record_lock(project.root):
        state = _read_acks(project, observer)
        changed = False
        for payload in selected:
            source = payload["role"]
            generation = payload["generation"]
            if generation <= state["acked"].get(source, -1):
                continue
            if generation > state["seen"].get(source, -1):
                state["seen"][source] = generation
                changed = True
        if changed:
            _validate_acks(state, observer)
            path = observer_path(project, observer)
            mkdir(path.parent)
            write_json(path, state)


def acknowledge(project, observer, events):
    """Advance one observer/source generation for explicitly selected tokens.

    Host-only, after a durable successful result. Replayed tokens and stale
    generations are no-ops; a different role's acknowledgement is never read
    or written. A fact that is no longer current is not acknowledged.
    """
    identifier(observer)
    if not isinstance(events, list):
        raise Denied("Invalid unit-failure acknowledgement batch")
    selected = [acknowledgement_payload(observer, event) for event in events]
    with record_lock(project.root):
        state = _read_acks(project, observer)
        changed = False
        for payload in selected:
            source = payload["role"]
            fact = read_failure_event(project, source)
            if fact is None or fact["generation"] != payload["generation"]:
                continue
            previous = state["acked"].get(source)
            if previous is not None and previous >= payload["generation"]:
                continue
            state["acked"][source] = payload["generation"]
            changed = True
        if changed:
            _validate_acks(state, observer)
            path = observer_path(project, observer)
            mkdir(path.parent)
            write_json(path, state)

