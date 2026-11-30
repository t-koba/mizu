"""Generic scoped pauses with a recorded cause and a fact/time end-of-life.

This is the mechanism half of the failure-reaction split: a pause is a bounded,
durable record stating its scope (one role or the whole project), an opaque
``cause`` the kernel stores but never interprets, and the condition that ends
it — either a wall-clock time, an observed named fact at a generation, or
any-of several such conditions. The kernel ends a pause by matching its end
condition, not by reading the cause.

A pause may carry an optional ``admit_after`` wall-clock instant: after that
spacing the scoped role is admitted while the record still lives until its end
condition. The kernel stores and compares only a timestamp here; it never
interprets any fact name, role or meaning.

The gates in ``role_admission`` and ``engine_run`` consult ``gate_paused``, so
a recorded pause blocks daemon scheduling and run entry until its time or named
fact end is met; due records are then retired at the next gate. The observed
fact generation comes from durable success events; the kernel matches the name
and generation, never the opaque cause. The failure reaction that decides when
to record a pause is configuration policy, kept outside this mechanism. Reads
fail closed by raising ``UnreadablePauseState``: unreadable state is never an
empty store, and only an explicit operator clear may remove it.
"""
from __future__ import annotations

import datetime as dt

from .errors import Busy
from .fs import canonical, identifier, lock, now, read_json, touch_directory, write_json

#: Maximum number of active scoped-pause records retained per project.
MAX_PAUSES = 128
#: Read ceiling for the whole scoped-pause record file; bounds a full store.
MAX_RECORD_BYTES = 256 * 1024
#: Bound on the opaque name identifying one pause.
MAX_NAME_CHARS = 128
#: Bound on the canonical serialized size of an opaque cause value.
MAX_CAUSE_BYTES = 1024
#: Bound on role names in a scope or a fact (matches the project identifier).
MAX_ROLE_CHARS = 63
#: Bound on the monotonic generation carried by a fact end condition.
MAX_GENERATION = (1 << 62) - 1

SCOPE_PROJECT = "project"
SCOPE_ROLE = "role"
END_TIME = "time"
END_FACT = "fact"
END_ANY = "any"
#: Maximum sub-conditions of one any-of end; nested any-of is refused.
MAX_ANY_ENDS = 8


class UnreadablePauseState(Exception):
    """The scoped-pause store cannot be read as a valid record set."""


def _path(project):
    return project.root / "health" / "pauses" / "records.json"


def _lock_path(project):
    return project.root / "locks" / "scoped-pause.lock"


def _write_records(project, records):
    """Commit records and publish a portable wake hint for settled daemons.

    The hint is best-effort metadata, never admission evidence; readers still
    consult the committed store. Callers hold the writer lock so one commit
    publishes exactly one hint.
    """
    write_json(_path(project), {"version": 1, "pauses": records})
    touch_directory(_path(project).parent)


def _valid_name(value) -> bool:
    return isinstance(value, str) and 0 < len(value) <= MAX_NAME_CHARS


def _valid_role(value) -> bool:
    if not isinstance(value, str) or not 0 < len(value) <= MAX_ROLE_CHARS:
        return False
    try:
        identifier(value)
    except Exception:
        return False
    return True


def _valid_cause(value) -> bool:
    if not isinstance(value, dict) or not value:
        return False
    try:
        return 0 < len(canonical(value)) <= MAX_CAUSE_BYTES
    except Exception:
        return False


def _valid_scope(value) -> bool:
    if not isinstance(value, dict):
        return False
    kind = value.get("kind")
    if kind == SCOPE_PROJECT:
        return True
    if kind == SCOPE_ROLE:
        return _valid_role(value.get("role"))
    return False


def _valid_end(value) -> bool:
    if not isinstance(value, dict):
        return False
    kind = value.get("kind")
    if kind == END_TIME:
        return isinstance(value.get("at"), str) and bool(value["at"])
    if kind == END_FACT:
        return (_valid_name(value.get("name"))
                and _valid_role(value.get("role"))
                and type(value.get("generation")) is int
                and 0 <= value["generation"] <= MAX_GENERATION)
    if kind == END_ANY:
        of = value.get("of")
        return (isinstance(of, list) and 1 <= len(of) <= MAX_ANY_ENDS
                and all(isinstance(sub, dict)
                        and sub.get("kind") in (END_TIME, END_FACT)
                        and _valid_end(sub) for sub in of))
    return False


def _valid_record(record) -> bool:
    if not (isinstance(record, dict)
            and _valid_name(record.get("name"))
            and _valid_scope(record.get("scope"))
            and _valid_cause(record.get("cause"))
            and _valid_end(record.get("ends"))
            and isinstance(record.get("created_at"), str)
            and bool(record["created_at"])):
        return False
    if "admit_after" in record:
        return isinstance(record["admit_after"], str) and bool(record["admit_after"])
    return True


def read_pauses(project) -> list:
    """Return validated pause records, deduplicated by name, capped and ordered.

    A valid empty store returns ``[]``. An unreadable or malformed store — a
    read failure, invalid container or version, invalid or duplicate records,
    or more than the cap — raises ``UnreadablePauseState`` instead of posing
    as an empty store.
    """
    # A missing store is a valid empty store; a store that exists but cannot
    # be parsed as a valid record set is not.
    try:
        value = read_json(_path(project), {"version": 1, "pauses": []},
                          max_bytes=MAX_RECORD_BYTES)
    except Exception as exc:
        raise UnreadablePauseState("scoped-pause store cannot be read") from exc
    if not isinstance(value, dict) or value.get("version") != 1:
        raise UnreadablePauseState("invalid scoped-pause store container")
    records = value.get("pauses")
    if not isinstance(records, list):
        raise UnreadablePauseState("scoped-pause records are not a list")
    if len(records) > MAX_PAUSES:
        raise UnreadablePauseState("scoped-pause store exceeds the record cap")
    seen = set()
    kept = []
    for record in records:
        if not _valid_record(record):
            raise UnreadablePauseState("invalid scoped-pause record")
        if record["name"] in seen:
            raise UnreadablePauseState("duplicate scoped-pause name")
        seen.add(record["name"])
        kept.append(record)
    return sorted(kept, key=lambda item: item["name"])


def record_pause(project, *, name, scope, cause, ends, admit_after=None):
    """Persist one pause record, replacing any record with the same name.

    Idempotent for an identical record. Never raises; returns the stored
    record or None when any field is invalid, the cap is reached, or the
    store is unreadable. The optional ``admit_after`` is stored only when
    present, and a present non-None value must be a nonempty string.
    """
    if admit_after is not None and not (
            isinstance(admit_after, str) and bool(admit_after)):
        return None
    if not (_valid_name(name) and _valid_scope(scope) and _valid_cause(cause)
            and _valid_end(ends)):
        return None
    try:
        with lock(_lock_path(project)):
            records = read_pauses(project)
            index = next((i for i, r in enumerate(records) if r["name"] == name), None)
            record = {"name": name, "scope": scope, "cause": cause, "ends": ends,
                      "created_at": now()}
            if admit_after is not None:
                record["admit_after"] = admit_after
            if index is None:
                if len(records) >= MAX_PAUSES:
                    return None
                records.append(record)
            else:
                records[index] = record
            records.sort(key=lambda item: item["name"])
            # Never write a store the reader would reject: a store over the
            # read ceiling fails closed as empty and the next write would
            # clobber every accepted record. Bound the write side instead.
            if len(canonical({"version": 1, "pauses": records})) > MAX_RECORD_BYTES:
                return None
            _write_records(project, records)
            return record
    except Exception:
        return None


def end_pause(project, name) -> bool:
    """Remove one named pause; unreadable state is left untouched. Never raises."""
    if not _valid_name(name):
        return False
    try:
        with lock(_lock_path(project)):
            records = read_pauses(project)
            kept = [r for r in records if r["name"] != name]
            if len(kept) == len(records):
                return True
            _write_records(project, kept)
            return True
    except Exception:
        return False


def clear_pauses(project) -> bool:
    """Unconditionally clear the scoped-pause store; operator remediation only.

    Idempotent and never raises: returns False when the writer lock or the
    write fails. This is the only path allowed to clear unreadable state.
    """
    try:
        with lock(_lock_path(project)):
            _write_records(project, [])
        return True
    except Exception:
        return False


def applies_to(pause, *, role_name) -> bool:
    """Whether ``pause`` scopes over ``role_name``. Pure; never interprets cause."""
    scope = pause.get("scope") if isinstance(pause, dict) else None
    if not isinstance(scope, dict):
        return False
    if scope.get("kind") == SCOPE_PROJECT:
        return True
    return scope.get("kind") == SCOPE_ROLE and scope.get("role") == role_name


def _as_datetime(value):
    if isinstance(value, (int, float)):
        return dt.datetime.fromtimestamp(value, dt.timezone.utc)
    parsed = dt.datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed


def _time_ended(value, current_time) -> bool:
    try:
        return _as_datetime(value) <= _as_datetime(current_time)
    except (TypeError, ValueError, OverflowError, OSError):
        return False


def admit_after_elapsed(pause, *, current_time) -> bool:
    """Whether a pause's optional spacing instant has elapsed. Pure, never raises.

    Only a nonempty string timestamp counts; a malformed or missing value
    fails closed rather than releasing a gate.
    """
    if not isinstance(pause, dict):
        return False
    value = pause.get("admit_after")
    if not (isinstance(value, str) and bool(value)):
        return False
    return _time_ended(value, current_time)


def pause_ended(pause, *, current_time, facts):
    """Whether a pause's end-of-life condition has been met.

    ``facts`` maps ``(name, role)`` to the highest generation observed. A time
    end is met when ``current_time`` reaches its instant; a fact end is met
    when a fact of that name and role has been observed at or above its
    generation; an any-of end is met as soon as any sub-condition is. The
    ``cause`` is never read — the kernel knows no meaning of the cause it
    ends. Pure, fail-closed, never raises.
    """
    ends = pause.get("ends") if isinstance(pause, dict) else None
    if not isinstance(ends, dict):
        return False
    if ends.get("kind") == END_TIME:
        return _time_ended(ends.get("at"), current_time)
    if ends.get("kind") == END_FACT:
        try:
            observed = facts.get((ends.get("name"), ends.get("role")), -1)
        except Exception:
            return False
        return type(observed) is int and observed >= ends.get("generation", MAX_GENERATION + 1)
    if ends.get("kind") == END_ANY:
        of = ends.get("of")
        if not isinstance(of, list):
            return False
        return any(isinstance(sub, dict)
                   and pause_ended({"ends": sub}, current_time=current_time, facts=facts)
                   for sub in of)
    return False


def _resolve_facts(facts):
    """Return a facts dict from a dict or lazy callable; fail closed as empty."""
    if callable(facts):
        try:
            supplied = facts()
        except Exception:
            supplied = None
        return supplied if isinstance(supplied, dict) else {}
    return facts if isinstance(facts, dict) else {}


def _retire_due(records, *, current_time, facts):
    """Split records into survivors and names whose end has been met."""
    keep, ended = [], []
    for record in records:
        if pause_ended(record, current_time=current_time, facts=facts):
            ended.append(record["name"])
        else:
            keep.append(record)
    return keep, ended


def _records_gate(records, role_name, *, current_time, facts):
    """Pure record-to-gate evaluation; resolves facts only for applicable records.

    A pause past its ``admit_after`` is skipped without resolving facts: it no
    longer gates even though its record lives until its end condition.
    """
    observed = None
    for pause in records:
        if not applies_to(pause, role_name=role_name):
            continue
        if admit_after_elapsed(pause, current_time=current_time):
            continue
        if observed is None:
            observed = _resolve_facts(facts)
        if not pause_ended(pause, current_time=current_time, facts=observed):
            return True
    return False


def next_time_end(project, role_name, *, current_time=None):
    """Earliest wall-clock time end of a pause gating ``role_name``, due or future.

    An end already due at ``current_time`` is reported as an elapsed deadline.
    This function performs no retirement; the caller decides how to wake on a
    crossed end exactly once.

    Pure and lock-free: this is a wake-deadline fact, not an admission gate.
    Valid ``admit_after`` instants are wake deadlines too: they are time-based
    gate transitions, unlike fact ends. Fact ends are deliberately ignored here
    because their state change is a watched file write; only a time end or an
    admit-after instant can pass with no writer. Malformed timestamps and
    unreadable stores fail closed by contributing no deadline. Never raises.
    """
    when = now() if current_time is None else current_time
    best_due = None
    best_future = None
    try:
        records = read_pauses(project)
        reference = _as_datetime(when)
    except Exception:
        return None
    for pause in records:
        try:
            if not applies_to(pause, role_name=role_name):
                continue
            ends = pause["ends"]
            conditions = ([ends] if ends.get("kind") == END_TIME
                          else ends.get("of", []) if ends.get("kind") == END_ANY else [])
            candidates = [condition.get("at") for condition in conditions
                          if condition.get("kind") == END_TIME]
            admit = pause.get("admit_after")
            if isinstance(admit, str) and bool(admit):
                candidates.append(admit)
            for value in candidates:
                at = _as_datetime(value)
                if at <= reference:
                    if best_due is None or at < best_due:
                        best_due = at
                elif best_future is None or at < best_future:
                    best_future = at
        except (AttributeError, KeyError, TypeError, ValueError, OverflowError, OSError):
            continue
    best = best_due if best_due is not None else best_future
    return best.timestamp() if best is not None else None


def is_paused(project, role_name, *, current_time=None, facts=None, control=None):
    """Whether the global control flag or any active scoped pause gates a role.

    The global ``control["paused"]`` flag is checked first, so a project with
    no scoped pauses behaves exactly as before. Otherwise a pause applies when
    its scope covers ``role_name`` and its fact/time end-of-life has not been
    met; a pause past its ``admit_after`` no longer gates. Behavior is otherwise
    unchanged, as this delegates to ``_records_gate``. ``facts`` is
    ``{(name, role): generation}`` or a zero-argument callable
    returning it; a callable is resolved lazily only when an applicable pause
    exists, and a failed resolution leaves fact ends unmet (fail closed). Time
    ends also accept epoch seconds (the daemon's clock). Pure with respect to
    pause state — production gates use ``gate_paused`` to retire due records.
    Never raises and fails closed to paused when control state cannot be read.
    """
    if control is None:
        try:
            control = project.control()
        except Exception:
            control = {"paused": True}
    if bool(control.get("paused")):
        return True
    when = now() if current_time is None else current_time
    try:
        return _records_gate(read_pauses(project), role_name,
                             current_time=when, facts=facts)
    except UnreadablePauseState:
        return True
    except Exception:
        return False


def _evaluate_snapshot(records, role_name, *, when, facts):
    """Evaluate one in-memory snapshot into (survivors, ended names, gate)."""
    if not records:
        return [], [], False
    observed = _resolve_facts(facts)
    keep, ended = _retire_due(records, current_time=when, facts=observed)
    return keep, ended, _records_gate(keep, role_name, current_time=when,
                                      facts=observed)


def _gate_snapshot(project, role_name, *, when, facts):
    """Read and evaluate a store snapshot for the blocking writer path."""
    return _evaluate_snapshot(read_pauses(project), role_name, when=when,
                              facts=facts)


def gate_paused(project, role_name, *, current_time=None, facts=None, control=None):
    """Whether a role is gated, retiring due pause records when needed.

    The lock file is never unlinked, so its existence is not evidence of a
    writer. Admission instead holds the same lock nonblocking while reading
    the store: a successful hold excludes writers for the read, and ``Busy``
    means a writer is genuinely in flight. The nonblocking lock pins only the
    snapshot read; facts resolve and the snapshot is evaluated after that lock
    is released, so one reader's slow fact I/O never blocks another admission.
    When nothing is due, that snapshot decides the gate without taking the
    blocking writer lock — an empty store behind a stale lock inode and an
    active, not-due pause both need no write.
    A busy probe or any due record takes the blocking writer lock, re-reads
    and revalidates the store under it, and retires only records still due,
    persisting survivors once. An unreadable store gates every role in both
    probe and writer paths without any write. Ends are matched solely through
    ``pause_ended``;
    causes are never read. Facts resolve lazily only when records exist. If a
    retirement pass fails, the pure ``is_paused`` gate decides from the same
    records, so a failed write cannot change admission; retirement is retried
    at the next gate. Never raises; control errors fail closed.
    """
    if control is None:
        try:
            control = project.control()
        except Exception:
            control = {"paused": True}
    try:
        if bool(control.get("paused")):
            return True
    except Exception:
        return True
    try:
        when = now() if current_time is None else current_time
    except Exception:
        return True
    lock_path = _lock_path(project)
    try:
        with lock(lock_path, blocking=False):
            records = read_pauses(project)
        _keep, ended, gated = _evaluate_snapshot(
            records, role_name, when=when, facts=facts)
        if not ended:
            return gated
    except Busy:
        # A writer owns the lock: wait for it below instead of deciding from
        # a store it may still be changing.
        pass
    except UnreadablePauseState:
        return True
    except Exception:
        return is_paused(project, role_name, current_time=when,
                         facts=facts, control=control)
    try:
        with lock(lock_path):
            # Revalidate under the real writer lock: a writer may have
            # committed or retired records while this caller waited.
            keep, ended, gated = _gate_snapshot(
                project, role_name, when=when, facts=facts)
            if ended:
                _write_records(project, keep)
            return gated
    except UnreadablePauseState:
        return True
    except Exception:
        return is_paused(project, role_name, current_time=when,
                         facts=facts, control=control)


def end_due(project, *, current_time, facts) -> list:
    """End every pause whose fact/time condition is met; return names ended.

    Reads the current records, removes the due ones and persists the rest in
    one lock. Matching uses only scope-independent end fields; an unreadable
    store yields no endings and no write. Never raises.
    """
    try:
        with lock(_lock_path(project)):
            records = read_pauses(project)
            keep, ended = _retire_due(records, current_time=current_time, facts=facts)
            if ended:
                _write_records(project, keep)
            return ended
    except Exception:
        return []
