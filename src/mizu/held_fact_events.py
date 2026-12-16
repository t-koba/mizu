"""Durable snapshot facts routed to the author of that snapshot.

Review verdicts, publication receipts, passing CI acceptances and terminal CI
observations write bounded facts for the author in ``snapshot.get("author")``. A
snapshot without an author is a system snapshot and cannot be subscribed to;
nothing is written for it. These are wake facts only: they grant no ownership,
review authority or publication right. Publication and CI facts are written by
the trusted host paths that hold the durable receipt, never by a model argument.

Each author role owns one bounded fact file and one bounded acknowledgement
file, so reads touch only the named role's files. Review rows keep their v1
keys and acknowledgement tokens exactly; later fact rows use the same identity,
author, observer and delivery state with an explicit ``kind`` and a ``detail``
binding the snapshot and evidence identity. Terminal CI details also name the
publication receipt, so a fact for another publication cannot authorize a bare
wait. Both shapes are validated, so a
malformed or oversized row fails closed. A fact is offered to its author once:
handing it into an opening records delivery, and an explicit acknowledgement
selected in a completed unit records receipt. Attempts that never reached a
unit are paced without delivery.
"""
from __future__ import annotations

import os
import re

from .errors import Denied, LimitExceeded
from .fs import DIGEST, canonical, digest, identifier, mkdir, now, read_json, sync_dir, write_json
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
#: Explicit fact kinds for the later snapshot facts; review verdicts have none.
CI_CONCLUSIONS = frozenset({"ci_succeeded", "ci_failed"})
FACT_KINDS = frozenset({"published", "ci_passed", *CI_CONCLUSIONS})
_IDENTITY = re.compile(r"held_fact:([a-z0-9][a-z0-9_-]{0,62}):(0|[1-9][0-9]*)\Z")
_DETAIL = re.compile(r"([a-z_]+):([0-9a-f]{64}):([0-9a-f]{64})(?::([0-9a-f]{64}))?\Z")

_SHARED_KEYS = frozenset({"event", "source", "role", "at", "generation", "evidence"})
#: v1 review rows: unchanged keys, tokens and acknowledgement identities.
_ROW_KEYS = frozenset({*_SHARED_KEYS, "reviewer", "reviewed_snapshot", "verdict"})
_FACT_KEYS = frozenset({*_SHARED_KEYS, "kind", "detail"})
_TOKEN_KEYS = frozenset({*_ROW_KEYS, "ack_token"})
_FACT_TOKEN_KEYS = frozenset({*_FACT_KEYS, "ack_token"})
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


def _validate_shared(row, author):
    """Validate the identity and delivery state common to both row shapes."""
    generation = row["generation"]
    _validate_generation(generation)
    if (row["source"] != SOURCE or row["role"] != author
            or row["event"] != _identity(author, generation)
            or row["evidence"] != _evidence(author)
            or not isinstance(row["at"], str) or len(row["at"]) > MAX_TEXT_CHARS
            or len(canonical(row)) > MAX_FACT_BYTES):
        raise Denied("Malformed held-fact row")
    return generation


def _validate_review_row(row, author):
    generation = _validate_shared(row, author)
    if (not isinstance(row["verdict"], str) or row["verdict"] not in VERDICTS
            or not isinstance(row["reviewer"], str)
            or not isinstance(row["reviewed_snapshot"], str)
            or DIGEST.fullmatch(row["reviewed_snapshot"]) is None):
        raise Denied("Malformed held-fact row")
    try:
        identifier(row["reviewer"])
    except Denied as exc:
        raise Denied("Malformed held-fact reviewer") from exc
    return generation


def _validate_fact_row(row, author):
    generation = _validate_shared(row, author)
    if (not isinstance(row["kind"], str) or row["kind"] not in FACT_KINDS
            or not isinstance(row["detail"], str)):
        raise Denied("Malformed held-fact fact row")
    match = _DETAIL.fullmatch(row["detail"])
    if (match is None or match.group(1) != row["kind"]
            or (row["kind"] not in CI_CONCLUSIONS and match.group(4) is not None)):
        raise Denied("Malformed held-fact detail")
    return generation


def _validate_facts(value, author):
    if (not isinstance(value, dict)
            or set(value) - {"last_ci"} != {"schema", "role", "generation", "facts"}
            or type(value["schema"]) is not int or value["schema"] != SCHEMA
            or value["role"] != author or not isinstance(value["facts"], list)
            or len(value["facts"]) > MAX_FACTS):
        raise Denied("Malformed held-fact record")
    if "last_ci" in value:
        detail = value["last_ci"]
        match = _DETAIL.fullmatch(detail) if isinstance(detail, str) else None
        if match is None or match.group(1) not in CI_CONCLUSIONS:
            raise Denied("Malformed held-fact CI replay key")
    _validate_generation(value["generation"])
    previous = -1
    for row in value["facts"]:
        if not isinstance(row, dict):
            raise Denied("Malformed held-fact row")
        keys = set(row)
        if keys == _ROW_KEYS:
            generation = _validate_review_row(row, author)
        elif keys == _FACT_KEYS:
            generation = _validate_fact_row(row, author)
        else:
            raise Denied("Malformed held-fact row")
        if generation <= previous:
            raise Denied("Malformed held-fact row")
        previous = generation
    if value["facts"] and value["facts"][-1]["generation"] > value["generation"]:
        raise Denied("Malformed held-fact generation")


def _read_facts(project, author, *, retry_io=False):
    """One validated author fact file, or None when absent or unusable."""
    try:
        value = read_json(_event_path(project, author), None, max_bytes=MAX_FACT_BYTES)
    except OSError:
        if retry_io:
            raise
        return None
    except (Denied, LimitExceeded, ValueError, TypeError, RecursionError):
        return None
    if value is None:
        return None
    try:
        _validate_facts(value, identifier(author))
    except (Denied, LimitExceeded):
        return None
    return value


def _write(project, author, build, *, duplicate=None):
    """Append one bounded fact, optionally refusing a known evidence identity."""
    path = _event_path(project, author)
    terminal = duplicate is not None and duplicate[0] in CI_CONCLUSIONS
    with record_lock(project.root):
        current = {}
        if os.path.lexists(path):
            current = _read_facts(project, author, retry_io=terminal)
            if current is None:
                return None
        generation = current.get("generation", -1) + 1
        retained = current.get("facts", [])
        last_ci = current.get("last_ci")
        if terminal and last_ci == duplicate[1]:
            # A replay key survives event eviction by other producers. Retry
            # directory sync if publication was interrupted after replacement.
            sync_dir(path.parent)
            sync_dir(path.parent.parent)
            return None
        if generation > MAX_GENERATION or (duplicate is not None and any(
                row.get("kind") == duplicate[0] and row.get("detail") == duplicate[1]
                for row in retained)):
            return None
        row = build(generation)
        value = {"schema": SCHEMA, "role": author, "generation": generation,
                 "facts": [*retained, row][-MAX_FACTS:]}
        if terminal or last_ci is not None:
            value["last_ci"] = duplicate[1] if terminal else last_ci
        _validate_facts(value, author)
        mkdir(path.parent)
        write_json(path, value)
        if terminal:
            sync_dir(path.parent.parent)
        return row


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

        def build(generation):
            return {"event": _identity(author, generation), "source": SOURCE, "role": author,
                    "reviewer": reviewer, "reviewed_snapshot": source["id"],
                    "verdict": review["verdict"], "at": now(), "generation": generation,
                    "evidence": _evidence(author)}

        return _write(project, author, build)
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, RecursionError):
        return None


def fact_detail(kind, snapshot_id, evidence_id, *, publication_id=None):
    """Bind facts to their snapshot/evidence; terminal CI also names its receipt."""
    if kind in CI_CONCLUSIONS:
        if not isinstance(publication_id, str) or DIGEST.fullmatch(publication_id) is None:
            raise Denied("Terminal CI fact requires a publication receipt")
        return f"{kind}:{snapshot_id}:{publication_id}:{evidence_id}"
    if publication_id is not None:
        raise Denied("Only terminal CI facts carry a publication receipt")
    return f"{kind}:{snapshot_id}:{evidence_id}"


def emit_snapshot_fact(project, snapshot, kind, detail, evidence_id, *, publication_id=None):
    """Record one publication/CI fact for an authored snapshot.

    Additive and non-fatal like ``emit``: authorless or invalid snapshots,
    unbound evidence identities and corrupt state record nothing. Replay of
    the same evidence identity is refused while that fact is retained. The CI
    poll additionally keeps its last terminal replay key and retries I/O errors.
    """
    try:
        if not isinstance(snapshot, dict):
            return None
        author = snapshot.get("author")
        if author is None:
            return None
        author = identifier(author)
        snapshot_id = snapshot.get("id")
        if (not isinstance(snapshot_id, str) or DIGEST.fullmatch(snapshot_id) is None
                or not isinstance(kind, str) or kind not in FACT_KINDS
                or not isinstance(evidence_id, str) or DIGEST.fullmatch(evidence_id) is None
                or detail != fact_detail(kind, snapshot_id, evidence_id,
                                         publication_id=publication_id)):
            return None

        def build(generation):
            return {"event": _identity(author, generation), "source": SOURCE, "role": author,
                    "kind": kind, "detail": detail, "at": now(), "generation": generation,
                    "evidence": _evidence(author)}

        return _write(project, author, build, duplicate=(kind, detail))
    except OSError:
        if isinstance(kind, str) and kind in CI_CONCLUSIONS:
            raise
        return None
    except (Denied, LimitExceeded, ValueError, TypeError, RecursionError):
        return None


def terminal_fact_confirmed(project, author, detail):
    """Check if a terminal CI fact is durably stored without affecting readiness.

    Returns True when the detail is retained or is the last CI replay key.
    Raises OSError on transient read/sync failure; returns False on corrupt,
    missing or unbound state. Only terminal conclusions are confirmed; other
    details return False. Directory sync on success ensures a previously
    interrupted replacement is durable before the CI-wait marker is cleared.
    """
    try:
        if not isinstance(author, str) or not isinstance(detail, str):
            return False
        author = identifier(author)
        match = _DETAIL.fullmatch(detail)
        if match is None or match.group(1) not in CI_CONCLUSIONS:
            return False
        current = _read_facts(project, author, retry_io=True)
        if current is None:
            return False
        last_ci = current.get("last_ci")
        retained = current.get("facts", [])
        if last_ci != detail and not any(
                isinstance(row, dict) and row.get("kind") == match.group(1)
                and row.get("detail") == detail for row in retained):
            return False
        path = _event_path(project, author)
        sync_dir(path.parent)
        sync_dir(path.parent.parent)
        return True
    except OSError:
        raise
    except (Denied, LimitExceeded, ValueError, TypeError, RecursionError,
            AttributeError, KeyError):
        return False


def terminal_ci_for_publication(project, author, snapshot_id, publication_id):
    """Return whether retained terminal CI evidence names this exact publication.

    CI conclusions are emitted only after the host validates a terminal result
    against a publication receipt. The detail binds snapshot, publication and
    result evidence. Read the bounded current fact file, including its replay
    key, so acknowledgement or waiter retirement does not erase the terminal
    wake evidence. Older unbound CI details cannot authorize this route.
    Missing, unreadable, or malformed evidence proves nothing; no status poll
    or readiness mutation occurs here.
    """
    try:
        author = identifier(author)
        if (not isinstance(snapshot_id, str) or DIGEST.fullmatch(snapshot_id) is None
                or not isinstance(publication_id, str) or DIGEST.fullmatch(publication_id) is None):
            return False
        current = _read_facts(project, author)
        if current is None:
            return False
        details = [current.get("last_ci")]
        details.extend(row.get("detail") for row in current["facts"]
                       if row.get("kind") in CI_CONCLUSIONS)
        return any(
            (match := _DETAIL.fullmatch(detail)) is not None
            and match.group(1) in CI_CONCLUSIONS and match.group(2) == snapshot_id
            and match.group(3) == publication_id and match.group(4) is not None
            for detail in details)
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, RecursionError,
            AttributeError, KeyError):
        return False

def _retained_event_ids(project, observer):
    """Return current exact event identities; None means retention is unknown."""
    path = _event_path(project, observer)
    try:
        facts = read_json(path, None, max_bytes=MAX_FACT_BYTES)
    except FileNotFoundError:
        return set()
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, RecursionError):
        return None
    if facts is None:
        return None if os.path.lexists(path) else set()
    try:
        _validate_facts(facts, observer)
    except (Denied, LimitExceeded):
        return None
    return {row["event"] for row in facts["facts"]}


def _prune_state(state, retained):
    """Keep acknowledgement references only while their fact is retained."""
    for key in ("acked", "seen", "attempted"):
        state[key] = [event for event in state[key] if event in retained]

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
            if row["event"] not in done and row.get("reviewer") != observer]
    return {**page, "events": rows}


def pending_count(project, observer, *, roles=None, subscribed=True) -> int | None:
    """Count pending facts from one author's bounded files, or return unknown.

    Unlike event delivery, which safely treats unreadable files as no event,
    this diagnostic must not turn an evidence gap into a false zero.
    """
    try:
        observer = identifier(observer)
        names = tuple(project.roles if roles is None else roles)
        if not subscribed or observer not in names:
            return 0
        for name in names:
            identifier(name)
        try:
            facts = read_json(_event_path(project, observer), None, max_bytes=MAX_FACT_BYTES)
        except FileNotFoundError:
            return 0
        if facts is None:
            return 0
        _validate_facts(facts, observer)
        state = _read_state(project, observer)
        done = set(state["acked"]) | set(state["seen"]) | set(state["attempted"])
        return min(MAX_FACTS, sum(row["event"] not in done and row.get("reviewer") != observer
                                  for row in facts["facts"]))
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, AttributeError, RecursionError):
        return None


def delivery(observer, page):
    """Add observer-bound acknowledgement tokens to a pending page (pure)."""
    identifier(observer)
    if (not isinstance(page, dict) or set(page) != {"role", "subscribed", "events"}
            or page["role"] != observer or not isinstance(page["events"], list)
            or not isinstance(page["subscribed"], tuple)):
        raise Denied("Invalid held-fact event page")
    rows = []
    for row in page["events"]:
        if not isinstance(row, dict) or set(row) not in (_ROW_KEYS, _FACT_KEYS):
            raise Denied("Invalid held-fact event row")
        rows.append({**row, "ack_token": _token(observer, row)})
    return {**page, "events": rows}


def _validated_payload(observer, event):
    if not isinstance(event, dict):
        raise Denied("Invalid held-fact acknowledgement event")
    keys = set(event)
    if keys == _TOKEN_KEYS:
        shape = _ROW_KEYS
    elif keys == _FACT_TOKEN_KEYS:
        shape = _FACT_KEYS
    else:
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
    _validate_shared(payload, author)
    if shape is _ROW_KEYS:
        if (not isinstance(payload.get("verdict"), str)
                or payload["verdict"] not in VERDICTS
                or not isinstance(payload.get("reviewer"), str)
                or len(payload["reviewer"]) > MAX_TEXT_CHARS
                or not isinstance(payload.get("reviewed_snapshot"), str)
                or DIGEST.fullmatch(payload["reviewed_snapshot"]) is None):
            raise Denied("Invalid held-fact acknowledgement event")
    else:
        _validate_fact_row(payload, author)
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
        retained = _retained_event_ids(project, observer)
        if retained is None:
            raise Denied("Held-fact retention is unreadable")
        selected = [payload for payload in selected if payload["event"] in retained]
        if not selected:
            return
        state = _read_state(project, observer)
        _prune_state(state, retained)
        state[key] = sorted(set(state[key]) | {payload["event"] for payload in selected})
        if len(canonical(state)) > MAX_ACK_BYTES:
            raise Denied("Held-fact acknowledgement state exceeds bound")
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
    with record_lock(project.root):
        current = _retained_event_ids(project, observer)
        if current is None:
            raise Denied("Held-fact retention is unreadable")
        state = _read_state(project, observer)
        _prune_state(state, current)
        state["acked"] = sorted(set(state["acked"]) | {
            payload["event"] for payload in selected if payload["event"] in current})
        if len(canonical(state)) > MAX_ACK_BYTES:
            raise Denied("Held-fact acknowledgement state exceeds bound")
        _write_state(project, state)
