"""Durable verdict facts routed to the author of the reviewed snapshot.

Recording a review verdict writes one small bounded fact per author role: the
reviewed snapshot id, the reviewer role, the verdict and the author role read
from ``snapshot.get("author")``. A snapshot without an author is a system
snapshot and cannot be subscribed to; nothing is written for it. This is a
wake fact only: it grants no ownership, review authority or publication right.
Publication and CI verdict wakes are not implemented here.

Each author role owns one bounded fact file and one bounded acknowledgement
file, so reads touch only the named role's files. A fact carries an exact
identity (kind, author, generation) and an observer-bound token. A fact is
offered to its author once: handing it into an opening records delivery, and
an explicit acknowledgement selected in a completed unit records receipt.
Attempts that never reached a unit are paced without delivery. Malformed or
oversized state fails closed; no new model-facing tool is added.
"""
from __future__ import annotations

import os
import re

from .errors import Denied, LimitExceeded
from .fs import DIGEST, canonical, digest, identifier, mkdir, now, read_json, write_json
from .smoke_refs import record_lock

SOURCE = "held_fact"
SCHEMA = 1
#: Ceiling for one author's generation counter and for generated identities.
MAX_GENERATION = (1 << 62) - 1
#: Retained facts per author; older identities are no longer current.
MAX_FACTS = 8
MAX_FACT_BYTES = 8192
MAX_ACK_BYTES = 8192
MAX_TEXT_CHARS = 128
VERDICTS = frozenset({"approve", "changes_requested"})
_IDENTITY = re.compile(r"held_fact:([a-z0-9][a-z0-9_-]{0,62}):(0|[1-9][0-9]*)\Z")

_ROW_KEYS = frozenset({"event", "source", "role", "reviewer", "reviewed_snapshot",
                       "verdict", "at", "generation", "evidence"})
_TOKEN_KEYS = frozenset({*_ROW_KEYS, "ack_token"})
_ACK_KEYS = frozenset({"schema", "role", "acked", "seen", "attempted"})


def _event_path(project, author):
    return project.root / "held-facts" / "events" / f"{identifier(author)}.json"


def _ack_path(project, observer):
    return project.root / "held-facts" / "acks" / f"{identifier(observer)}.json"


def _identity(author, generation):
    return f"{SOURCE}:{author}:{generation}"


def _evidence(author):
    return f"held-facts/events/{author}.json"


def _token(observer, payload):
    """Observer-bound token over the exact delivered payload."""
    return digest(canonical({"role": identifier(observer), "payload": payload}))


def _validate_generation(value):
    if type(value) is not int or not 0 <= value <= MAX_GENERATION:
        raise Denied("Malformed held-fact generation")


def _validate_facts(value, author):
    if (not isinstance(value, dict) or set(value) != {"schema", "role", "generation", "facts"}
            or type(value["schema"]) is not int or value["schema"] != SCHEMA
            or value["role"] != author or not isinstance(value["facts"], list)
            or len(value["facts"]) > MAX_FACTS):
        raise Denied("Malformed held-fact record")
    _validate_generation(value["generation"])
    previous = -1
    for row in value["facts"]:
        if not isinstance(row, dict) or set(row) != _ROW_KEYS:
            raise Denied("Malformed held-fact row")
        generation = row["generation"]
        _validate_generation(generation)
        if (generation <= previous or row["source"] != SOURCE or row["role"] != author
                or row["event"] != _identity(author, generation)
                or row["evidence"] != _evidence(author)
                or not isinstance(row["verdict"], str)
                or row["verdict"] not in VERDICTS
                or not isinstance(row["reviewer"], str)
                or not isinstance(row["reviewed_snapshot"], str)
                or DIGEST.fullmatch(row["reviewed_snapshot"]) is None
                or not isinstance(row["at"], str) or len(row["at"]) > MAX_TEXT_CHARS
                or len(canonical(row)) > MAX_FACT_BYTES):
            raise Denied("Malformed held-fact row")
        try:
            identifier(row["reviewer"])
        except Denied as exc:
            raise Denied("Malformed held-fact reviewer") from exc
        previous = generation
    if value["facts"] and value["facts"][-1]["generation"] > value["generation"]:
        raise Denied("Malformed held-fact generation")


def _read_facts(project, author):
    """One validated author fact file, or None when absent or unusable."""
    try:
        value = read_json(_event_path(project, author), None, max_bytes=MAX_FACT_BYTES)
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, RecursionError):
        return None
    if value is None:
        return None
    try:
        _validate_facts(value, identifier(author))
    except (Denied, LimitExceeded):
        return None
    return value


def emit(project, source, receipt):
    """Record one verdict fact for the reviewed snapshot's author.

    Additive and non-fatal: a missing author, an invalid receipt or corrupt
    state never changes the verdict or the review receipt. Returns the stored
    row, or None when nothing was recorded. The generation is never reset by
    an unreadable existing file, so a stale writer cannot reuse an identity.
    """
    try:
        if not isinstance(source, dict) or not isinstance(receipt, dict):
            return None
        author = source.get("author")
        if author is None:
            return None
        author = identifier(author)
        review = receipt.get("review")
        if (not isinstance(review, dict) or set(review) != {"verdict", "reviewed_snapshot",
                                                           "role", "run"}
                or review["verdict"] not in VERDICTS
                or review["reviewed_snapshot"] != source.get("id")
                or not isinstance(source.get("id"), str)
                or not DIGEST.fullmatch(source["id"])
                or not isinstance(receipt.get("id"), str)
                or not DIGEST.fullmatch(receipt["id"])):
            return None
        reviewer = identifier(review["role"])
        path = _event_path(project, author)
        with record_lock(project.root):
            if os.path.lexists(path):
                current = _read_facts(project, author)
                if current is None or current["generation"] >= MAX_GENERATION:
                    return None
                generation = current["generation"] + 1
                retained = [*current["facts"]]
            else:
                generation = 0
                retained = []
            row = {"event": _identity(author, generation), "source": SOURCE, "role": author,
                   "reviewer": reviewer, "reviewed_snapshot": source["id"],
                   "verdict": review["verdict"], "at": now(), "generation": generation,
                   "evidence": _evidence(author)}
            value = {"schema": SCHEMA, "role": author, "generation": generation,
                     "facts": [*retained, row][-MAX_FACTS:]}
            _validate_facts(value, author)
            mkdir(path.parent)
            write_json(path, value)
            return row
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, RecursionError):
        return None


def _new_state(observer):
    return {"schema": SCHEMA, "role": observer, "acked": [], "seen": [], "attempted": []}


def _validate_identities(values, observer):
    if (not isinstance(values, list)
            or any(not isinstance(event, str) for event in values)
            or values != sorted(set(values))):
        raise Denied("Malformed held-fact acknowledgement identities")
    for event in values:
        match = _IDENTITY.fullmatch(event)
        if match is None or match.group(1) != observer:
            raise Denied("Malformed held-fact acknowledgement identity")
        _validate_generation(int(match.group(2)))


def _validate_state(value, observer):
    if (not isinstance(value, dict) or set(value) != _ACK_KEYS
            or type(value.get("schema")) is not int or value["schema"] != SCHEMA
            or value.get("role") != observer
            or len(canonical(value)) > MAX_ACK_BYTES):
        raise Denied("Malformed held-fact acknowledgement state")
    for key in ("acked", "seen", "attempted"):
        _validate_identities(value[key], observer)


def _read_state(project, observer):
    """One validated observer state, or a new empty state when absent."""
    identifier(observer)
    try:
        value = read_json(_ack_path(project, observer), None, max_bytes=MAX_ACK_BYTES)
    except FileNotFoundError:
        value = None
    if value is None:
        return _new_state(observer)
    _validate_state(value, observer)
    return value


def _write_state(project, value):
    _validate_state(value, value["role"])
    path = _ack_path(project, value["role"])
    mkdir(path.parent)
    write_json(path, value)


def pending(project, observer, *, roles=None, subscribed=True):
    """Unacknowledged facts for one author role, one row per exact identity.

    ``subscribed`` combines the role's held-fact declaration and its
    ``event_wakes`` filter. Reads touch only the named observer's fact and
    acknowledgement files; a role outside ``roles``, a self-review and a
    generation already delivered, attempted or acknowledged yield no event.
    """
    identifier(observer)
    page = {"role": observer, "subscribed": (SOURCE,) if subscribed else (), "events": []}
    if not subscribed:
        return page
    names = tuple(project.roles if roles is None else roles)
    for name in names:
        identifier(name)
    if observer not in names:
        return page
    facts = _read_facts(project, observer)
    if facts is None:
        return page  # Unreadable state contributes no event.
    state = _read_state(project, observer)
    done = set(state["acked"]) | set(state["seen"]) | set(state["attempted"])
    rows = [row for row in facts["facts"]
            if row["event"] not in done and row["reviewer"] != observer]
    return {**page, "events": rows}


def delivery(observer, page):
    """Add observer-bound acknowledgement tokens to a pending page (pure)."""
    identifier(observer)
    if (not isinstance(page, dict) or set(page) != {"role", "subscribed", "events"}
            or page["role"] != observer or not isinstance(page["events"], list)
            or not isinstance(page["subscribed"], tuple)):
        raise Denied("Invalid held-fact event page")
    rows = []
    for row in page["events"]:
        if not isinstance(row, dict) or set(row) != _ROW_KEYS:
            raise Denied("Invalid held-fact event row")
        rows.append({**row, "ack_token": _token(observer, row)})
    return {**page, "events": rows}


def _validated_payload(observer, event):
    if not isinstance(event, dict) or set(event) != _TOKEN_KEYS:
        raise Denied("Invalid held-fact acknowledgement event")
    payload = {key: value for key, value in event.items() if key != "ack_token"}
    if event["ack_token"] != _token(observer, payload):
        raise Denied("Held-fact acknowledgement binding changed")
    author = payload.get("role")
    try:
        identifier(author)
    except Denied as exc:
        raise Denied("Invalid held-fact acknowledgement event") from exc
    generation = payload.get("generation")
    _validate_generation(generation)
    if (payload.get("source") != SOURCE
            or payload.get("event") != _identity(author, generation)
            or payload.get("evidence") != _evidence(author)
            or not isinstance(payload.get("verdict"), str)
            or payload["verdict"] not in VERDICTS
            or not isinstance(payload.get("reviewer"), str)
            or len(payload["reviewer"]) > MAX_TEXT_CHARS
            or not isinstance(payload.get("reviewed_snapshot"), str)
            or DIGEST.fullmatch(payload["reviewed_snapshot"]) is None
            or not isinstance(payload.get("at"), str)
            or len(payload["at"]) > MAX_TEXT_CHARS
            or len(canonical(payload)) > MAX_FACT_BYTES):
        raise Denied("Invalid held-fact acknowledgement event")
    return payload


def acknowledgement_payload(observer, event):
    """Validate one delivered token and its frozen payload before finish."""
    return _validated_payload(identifier(observer), event)


def _selected(observer, events):
    identifier(observer)
    if not isinstance(events, list):
        raise Denied("Invalid held-fact event batch")
    return [_validated_payload(observer, event) for event in events]


def _merge(project, observer, key, events):
    selected = _selected(observer, events)
    if not selected:
        return
    with record_lock(project.root):
        state = _read_state(project, observer)
        merged = sorted(set(state[key]) | {payload["event"] for payload in selected})
        if len(canonical(merged)) > MAX_ACK_BYTES:
            raise Denied("Held-fact acknowledgement state exceeds bound")
        state[key] = merged
        _write_state(project, state)


def record_delivery(project, observer, events):
    """Bind delivered identities without acknowledging them (host-only)."""
    _merge(project, observer, "seen", events)


def record_attempt(project, observer, events):
    """Pace opening facts that never reached a unit, without delivery (host-only)."""
    try:
        _merge(project, observer, "attempted", events)
    except (Denied, LimitExceeded, OSError, ValueError, TypeError):
        return


def acknowledge(project, observer, events):
    """Acknowledge selected delivered identities that are still current facts."""
    identifier(observer)
    selected = _selected(observer, events)
    if not selected:
        return
    facts = _read_facts(project, observer) or {"facts": []}
    current = {row["event"] for row in facts["facts"]}
    with record_lock(project.root):
        state = _read_state(project, observer)
        merged = sorted(set(state["acked"]) | {
            payload["event"] for payload in selected if payload["event"] in current})
        if len(canonical(merged)) > MAX_ACK_BYTES:
            raise Denied("Held-fact acknowledgement state exceeds bound")
        state["acked"] = merged
        _write_state(project, state)
