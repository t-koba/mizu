"""Role health and capture-cause bookkeeping for completed run outcomes."""
from __future__ import annotations

import contextlib
import datetime as dt
from typing import NamedTuple

from . import reaction_rules
from . import scoped_pause
from .errors import Cancelled, CaptureLimitExceeded, Denied, LimitExceeded, MissingFinish
from .fs import (ID, canonical, identifier, loads_finite, managed_directory, now, path_present,
                 read_managed_json, safe_write, touch_directory, unique_object)

#: Bounded human-readable failure text retained in a role health record.
MAX_ERROR_TEXT = 512
#: Upper bound on the wall-clock end of a configured failure-reaction pause.
MAX_REACTION_PAUSE_SECONDS = 86400

# Named facts: durable, bounded, per-role events configuration can route. A
# failure fact records a terminal failure; a success fact records a sealed unit
# and is the observed fact that releases a fact-ended scoped pause. A
# missing-finish fact records a counted missing-finish without altering either.
# The kernel never interprets these; it matches names and generations only.
FAILURE_EVENT_KIND = "unit_failure"
SUCCESS_EVENT_KIND = "unit_success"
MISSING_FINISH_EVENT_KIND = "unit_missing_finish"
MAX_UNIT_CHARS = 128
MAX_FAILURE_EVENT_BYTES = 4096
MAX_SUCCESS_EVENT_BYTES = 4096
MAX_MISSING_FINISH_EVENT_BYTES = 4096
MAX_FAILURE_GENERATION = (1 << 62) - 1
MAX_SUCCESS_GENERATION = (1 << 62) - 1
MAX_MISSING_FINISH_GENERATION = (1 << 62) - 1

# Recorded outcome counts exposed as opaque named facts for declared policy.
# The producer only names and bounds counts: it interprets no threshold and
# creates no action (see ``outcome_facts``).
FAILURE_COUNT_FACT = "consecutive_failures"
MISSING_FINISH_COUNT_FACT = "consecutive_missing_finish"
FINISH_ONLY_COUNT_FACT = "consecutive_finish_only"
OUTCOME_COUNTS = (FAILURE_COUNT_FACT, MISSING_FINISH_COUNT_FACT, FINISH_ONLY_COUNT_FACT)
MAX_OBSERVED_COUNT = 1 << 30


class _EventSpec(NamedTuple):
    """Immutable shape shared by the per-role named fact events."""

    kind: str
    parts: tuple[str, ...]
    max_bytes: int
    max_generation: int
    extra: tuple[tuple[str, int], ...] = ()
    touch: bool = False


FAILURE_EVENT = _EventSpec(FAILURE_EVENT_KIND, (), MAX_FAILURE_EVENT_BYTES,
                           MAX_FAILURE_GENERATION,
                           extra=(("error_class", MAX_UNIT_CHARS),
                                  ("error", MAX_ERROR_TEXT)))
SUCCESS_EVENT = _EventSpec(SUCCESS_EVENT_KIND, ("success",),
                           MAX_SUCCESS_EVENT_BYTES, MAX_SUCCESS_GENERATION,
                           touch=True)
MISSING_FINISH_EVENT = _EventSpec(MISSING_FINISH_EVENT_KIND,
                                 ("missing_finish",),
                                 MAX_MISSING_FINISH_EVENT_BYTES,
                                 MAX_MISSING_FINISH_GENERATION)


def _event_name(role, spec):
    return "/".join(("health", "events", *spec.parts, f"{identifier(role)}.json"))


def _read_event(project, name, spec):
    """Only a bounded, unambiguous local generation is evidence."""
    try:
        value = read_managed_json(project.root, _event_name(name, spec), spec.max_bytes)
        if not isinstance(value, dict) or value.get("kind") != spec.kind:
            return None
        if (value.get("role") != name
                or not isinstance(value.get("unit"), str)
                or len(value["unit"]) > MAX_UNIT_CHARS
                or not isinstance(value.get("at"), str)
                or type(value.get("generation")) is not int
                or not 0 <= value["generation"] <= spec.max_generation):
            return None
        for field, bound in spec.extra:
            if not isinstance(value.get(field), str) or len(value[field]) > bound:
                return None
        return value
    except Exception:
        return None


def _next_generation(project, name, spec, *, create=False):
    """Zero requires proven absence, not an unreadable previous generation."""
    try:
        event = _read_event(project, name, spec)
        if event is not None:
            return event["generation"] + 1
        path = _event_name(name, spec)
        if (not managed_directory(project.root, path.rpartition("/")[0], create=create)
                or not path_present(project.root / path)):
            return 0
    except Exception:
        pass
    return None


def _emit_event(project, role_name, run_id, spec, *, at=None, extra=()):
    """Persist one bounded named event of a spec's kind (never raises)."""
    try:
        path = _event_name(role_name, spec)
        generation = _next_generation(project, role_name, spec, create=True)
        if generation is None:
            return None
        record = {
            "kind": spec.kind,
            "role": role_name,
            "unit": (str(run_id) if isinstance(run_id, str) else "")[:MAX_UNIT_CHARS],
            **dict(extra),
            "at": at if isinstance(at, str) and at else now(),
            "generation": min(generation, spec.max_generation),
        }
        data = canonical(record)
        if len(data) > spec.max_bytes:
            return None
        safe_write(project.root, path, data)
        if spec.touch:
            # Publish a portable mtime hint on the nested directory so an idle
            # daemon observes the new fact even where replacing a child does
            # not advance the directory timestamp.
            touch_directory((project.root / path).parent)
        return record
    except Exception:
        return None


def read_failure_event(project, role_name):
    """Return one bounded named failure event for a role (never raises).

    Schema: ``kind`` names the event, ``role`` and ``unit`` identify its source,
    ``error_class`` and bounded ``error`` carry the fact, ``at`` is its time and
    ``generation`` lets a later routing slice detect a new event without
    interpreting the fact. Unknown kinds, wrong roles, unbounded fields and
    malformed records fail closed as absent.
    """
    return _read_event(project, role_name, FAILURE_EVENT)


def emit_failure_event(project, role_name, run_id, exc, *, at=None):
    """Persist one bounded named failure event, or return None on any failure.

    The record is one bounded file per role, replaced on each failure; a
    generation counter distinguishes a new event from one already routed.
    This is additive: the configured reaction, control state and
    dispatch are untouched. Never raises, so failure bookkeeping cannot break
    the run it observes.
    """
    try:
        extra = (("error_class", type(exc).__name__[:MAX_UNIT_CHARS]),
                 ("error", str(exc)[:MAX_ERROR_TEXT]))
    except Exception:
        return None
    return _emit_event(project, role_name, run_id, FAILURE_EVENT, at=at,
                       extra=extra)


def read_success_event(project, role_name):
    """Return one bounded named success event for a role (never raises).

    Schema: ``kind`` names the event, ``role`` and ``unit`` identify its source,
    ``at`` is its time and ``generation`` lets a routing gate detect a new
    success without interpreting the fact. Unknown kinds, wrong roles,
    unbounded fields and malformed records fail closed as absent.
    """
    return _read_event(project, role_name, SUCCESS_EVENT)


def emit_success_event(project, role_name, run_id, *, at=None):
    """Persist one bounded named success event, or return None on any failure.

    The record is one bounded file per role, replaced on each success; a
    generation counter distinguishes a new success from one already routed.
    This is additive: the configured reaction, control state and
    dispatch are untouched. Never raises, so success bookkeeping cannot break
    the run it observes.
    """
    return _emit_event(project, role_name, run_id, SUCCESS_EVENT, at=at)


def read_missing_finish_event(project, role_name):
    """Return one bounded named missing-finish event for a role (never raises).

    Schema: ``kind`` names the event, ``role`` and ``unit`` identify its source,
    ``at`` is its time and ``generation`` lets a later routing slice detect a
    new event without interpreting the fact. Unknown kinds, wrong roles,
    unbounded fields and malformed records fail closed as absent.
    """
    return _read_event(project, role_name, MISSING_FINISH_EVENT)


def emit_missing_finish_event(project, role_name, run_id, *, at=None):
    """Persist one bounded named missing-finish event, or None on any failure.

    The record is one bounded file per role, replaced on each counted
    missing-finish; its own generation counter distinguishes a new event from
    one already observed. This is additive: the configured reaction, control
    state, dispatch and the failure and success facts are untouched. Never
    raises, so bookkeeping cannot break the run it observes.
    """
    return _emit_event(project, role_name, run_id, MISSING_FINISH_EVENT, at=at)


_EVENTS = {spec.kind: spec for spec in (FAILURE_EVENT, SUCCESS_EVENT, MISSING_FINISH_EVENT)}


def observed_facts(project):
    """Look up a named generation only when a pause needs that enabled role."""
    def generation(key):
        kind, role = key
        spec = _EVENTS.get(kind)
        if spec is not None and role in project.roles:
            event = _read_event(project, role, spec)
            if event is not None:
                return event["generation"]
        return None
    return generation


def outcome_facts(health) -> dict[str, int]:
    """Expose already-recorded per-role outcome counts as bounded named facts.

    A failure count, a missing-finish count and a finish-only count are read
    from a role health record; nothing is counted, inferred or written here.
    Values must be exact non-negative integers no greater than
    ``MAX_OBSERVED_COUNT``: absent, malformed, negative and oversized values
    are omitted entirely so a declared policy sees them as zero through its
    own default. Fail closed on any unexpected input, never raise and never
    mutate the input.

    These are named facts only. The kernel interprets no threshold from them
    and creates no action; a caller passes them to declared policy, which
    decides what, if anything, a count means.
    """
    facts = {}
    try:
        if isinstance(health, dict):
            for name in OUTCOME_COUNTS:
                value = health.get(name)
                if type(value) is int and 0 <= value <= MAX_OBSERVED_COUNT:
                    facts[name] = value
    except Exception:
        pass  # A malformed mapping yields at most a partial result.
    return facts


def _reaction_end(at, seconds):
    """Bounded ISO-UTC instant ``seconds`` after ``at`` (None when unusable)."""
    try:
        if at is None:
            start = dt.datetime.now(dt.timezone.utc)
        elif isinstance(at, dt.datetime):
            start = at
        elif isinstance(at, str) and at:
            start = dt.datetime.fromisoformat(at.replace("Z", "+00:00"))
        else:
            return None
        if start.tzinfo is None:
            start = start.replace(tzinfo=dt.timezone.utc)
        end = start.astimezone(dt.timezone.utc) + dt.timedelta(seconds=seconds)
        return end.isoformat(timespec="seconds")
    except (TypeError, ValueError, OverflowError):
        return None


def valid_pause_rule(rule):
    """Validate the pause-specific part of a structurally valid reaction rule."""
    action = rule["action"]
    seconds = action.get("seconds")
    retry = action.get("retry_seconds", 0)
    observer = action.get("end_role", "")
    return (rule["fact"] in (FAILURE_COUNT_FACT, MISSING_FINISH_COUNT_FACT)
            and 1 <= rule["at_least"] <= MAX_OBSERVED_COUNT
            and action.get("kind") == "pause"
            and not set(action) - {"kind", "scope", "seconds", "retry_seconds", "end_role"}
            and action.get("scope") in (scoped_pause.SCOPE_ROLE, scoped_pause.SCOPE_PROJECT)
            and type(seconds) is int and 1 <= seconds <= MAX_REACTION_PAUSE_SECONDS
            and type(retry) is int and 0 <= retry <= MAX_REACTION_PAUSE_SECONDS
            and isinstance(observer, str) and (not observer or bool(ID.fullmatch(observer))))


def apply_failure_reaction(project, role_name, exc, rules, *, facts,
                           recorded_cause=None, at=None):
    """Apply the first matching declared pause, without altering manual control."""
    if isinstance(exc, Cancelled):
        return None
    try:
        if len(rules) > reaction_rules.MAX_RULES:
            return None
        for rule in rules:
            if reaction_rules.select(facts, (rule,)) and valid_pause_rule(rule):
                break
        else:
            return None
        action = rule["action"]
        scope = action["scope"]
        seconds = action["seconds"]
        retry = action.get("retry_seconds", 0)
        end_role = action.get("end_role", "")
        after = rule["at_least"]
        time_end = {"kind": scoped_pause.END_TIME, "at": _reaction_end(at, seconds)}
        if not time_end["at"]:
            return None
        pause_name = (f"failure-{role_name}" if scope == scoped_pause.SCOPE_ROLE
                      else "failure-project")
        pause_scope = ({"kind": scoped_pause.SCOPE_ROLE, "role": role_name}
                       if scope == scoped_pause.SCOPE_ROLE
                       else {"kind": scoped_pause.SCOPE_PROJECT})
        cause = {"kind": "failure_reaction", "fact": rule["fact"], "count": facts[rule["fact"]],
                 "error_class": type(exc).__name__[:MAX_UNIT_CHARS], "after": after}
        if (isinstance(recorded_cause, str) and recorded_cause
                and len(recorded_cause) <= MAX_ERROR_TEXT
                and scoped_pause._valid_cause({**cause, "capture_limit": recorded_cause})):
            cause["capture_limit"] = recorded_cause
        ends = time_end
        admit_after = None
        observer = scope == scoped_pause.SCOPE_ROLE and bool(end_role)
        self_retry = observer and end_role == role_name and retry > 0
        use_fact = observer and (end_role != role_name or self_retry)
        if self_retry:
            admit_after = _reaction_end(at, retry)
            if not admit_after:
                use_fact = False
        if use_fact:
            generation = _next_generation(project, end_role, SUCCESS_EVENT)
            if generation is not None and generation <= scoped_pause.MAX_GENERATION:
                fact_end = {"kind": scoped_pause.END_FACT, "name": SUCCESS_EVENT_KIND,
                            "role": end_role, "generation": generation}
                ends = {"kind": scoped_pause.END_ANY, "of": [time_end, fact_end]}
            else:
                admit_after = None
        return scoped_pause.record_pause(project, name=pause_name, scope=pause_scope,
                                         cause=cause, ends=ends,
                                         admit_after=admit_after)
    except Exception:
        return None

def _capture_cause(exc, cause=None) -> str | None:
    """The capture-limit cause this unit observed, if any.

    A capture bound names its cause in the error itself, so the authoritative
    publication capture reaches health without a separate hand-off. A cause
    recorded by an earlier observation of this unit wins.
    """
    if isinstance(cause, str) and cause:
        return cause
    if isinstance(exc, CaptureLimitExceeded):
        return str(exc)[:MAX_ERROR_TEXT]
    return None


def _failure_fact(exc) -> dict:
    """Bounded structured fact describing a terminal failure.

    Schema: ``error_class`` is the exception class name and ``error`` is the
    bounded exception text. Both accompany the role (record file name), unit
    (``last_run``) and time (``updated_at``) already stored in the health
    record, so one fact answers what failed without an unbounded message.
    """
    return {"error_class": type(exc).__name__, "error": str(exc)[:MAX_ERROR_TEXT]}


# Same small control-record envelope used by explain. Normal records hold
# counters, one run identity and at most two bounded diagnostic strings.
HEALTH_BYTES = 64 * 1024
_HEALTH_ERRORS = (Denied, LimitExceeded, OSError, ValueError, TypeError, RecursionError)


def read_health(project, role_name):
    """Return streak evidence, {} for no counters, None on an unsafe read.

    A decoded non-object carries no counters and can be replaced on the next
    outcome. Never rebase from ambiguous JSON, a link or an unstable read.
    """
    try:
        name = f"health/{identifier(role_name)}.json"
        if not managed_directory(project.root, "health") or not path_present(project.root / name):
            return {}
        value = read_managed_json(project.root, name, HEALTH_BYTES)
        return value if isinstance(value, dict) else {}
    except _HEALTH_ERRORS:
        return None


def _write_health(project, role_name, record):
    try:
        name = f"health/{identifier(role_name)}.json"
        data = canonical(record)
        if len(data) > HEALTH_BYTES:
            return False
        managed_directory(project.root, "health", create=True)
        safe_write(project.root, name, data)
        return True
    except _HEALTH_ERRORS:
        return False


def health_records(project):
    from .run_records import recorded_roles
    for role in recorded_roles(project.root, "health"):
        yield role, read_health(project, role)


def reset_health(project):
    """Rebase readable streaks on resume, retaining the last run evidence."""
    cleared = outcome_counts({})
    reset = {}
    for role, health in health_records(project):
        if health is not None and _write_health(project, role, {
                **health, **cleared, "updated_at": now(), "resumed": True}):
            reset[role] = 0
    return reset


def outcome_counts(health, *, matched=(), unchanged=()):
    """Advance matching streaks, preserve exempt ones and break all others."""
    previous = outcome_facts(health)
    counts = dict.fromkeys(OUTCOME_COUNTS, 0)
    for name in unchanged:
        counts[name] = previous.get(name, 0)
    for name in matched:
        counts[name] = min(MAX_OBSERVED_COUNT, previous.get(name, 0) + 1)
    return counts


def _recorded_capture_cause(health, exc, cause, resolved):
    """The capture-limit cause that still applies: this unit's or the recorded one."""
    observed = _capture_cause(exc, cause)
    if observed:
        return observed
    if resolved:
        return None
    previous = health.get("capture_limit")
    return previous if isinstance(previous, str) and previous else None


def _record_health_failure(project, role_name, run_id, exc, rules, cause=None,
                           resolved=False, *, counted=True, sealed=False):
    """Record terminal observations even when exempt from failure pacing."""
    matched = {FAILURE_COUNT_FACT} if counted else set()
    if isinstance(exc, MissingFinish):
        matched.add(MISSING_FINISH_COUNT_FACT)
        emit_missing_finish_event(project, role_name, run_id)
    health = read_health(project, role_name)
    if health is not None:
        with contextlib.suppress(*_HEALTH_ERRORS):
            counts = outcome_counts(health, matched=matched,
                                    unchanged=() if counted else (FAILURE_COUNT_FACT,))
            recorded = _recorded_capture_cause(health, exc, cause, resolved)
            saved = _write_health(project, role_name, {
                **counts, "last_run": run_id, "last_unit_finished": bool(sealed),
                "updated_at": now(), **_failure_fact(exc),
                **({"capture_limit": recorded} if recorded else {})})
            if saved and counted:
                apply_failure_reaction(project, role_name, exc, rules,
                                       facts=counts, recorded_cause=recorded)
    emit_failure_event(project, role_name, run_id, exc)


def record_finish_intent(project, role_name, run_id):
    """Record that the durable finish-intent boundary has been written."""
    health = read_health(project, role_name)
    if health is None:
        return False
    return _write_health(project, role_name, {
        **health, "last_run": run_id, "last_unit_finished": True,
        "updated_at": now()})


def record_unsealed_unit(project, role_name, run_id):
    """Pin the current delivered unit before any wake fact can be consumed."""
    health = read_health(project, role_name)
    if health is None:
        return False
    return _write_health(project, role_name, {
        **health, "last_run": run_id, "last_unit_finished": False,
        "updated_at": now()})


def record_deferred_unit(project, role_name, run_id):
    """Record a unit that ended without a finish and break missing-finish streaks."""
    health = read_health(project, role_name)
    if health is not None:
        _write_health(project, role_name, {
            **health, MISSING_FINISH_COUNT_FACT: 0, "last_run": run_id,
            "last_unit_finished": False, "updated_at": now()})


def _finish_only(activity) -> bool | None:
    """Classify complete tool counts; missing finish evidence is not a negative."""
    if (not isinstance(activity, dict) or type(activity.get("schema")) is not int or activity["schema"] != 1
            or any(activity.get(key, False) is not False for key in ("truncated", "counts_truncated", "incomplete"))):
        return None
    counts = activity.get("counts")
    if not isinstance(counts, dict) or not 0 < len(counts) <= 128:
        return None
    other = False
    for key, value in counts.items():
        if (not isinstance(key, str) or not 0 < len(key) <= 128 or not key.isprintable()
                or type(value) is not int or not 0 <= value <= 2**63 - 1):
            return None
        if key.startswith("tool_call:") and key != "tool_call:finish" and value:
            other = True
    return not other if counts.get("tool_call:finish") else None


def finish_only_activity(activity) -> bool:
    """Live activity may still have an open request; only positive evidence counts."""
    return _finish_only(activity) is True


def record_sealed_unit(project, role_name, run_id, activity, *, at=None):
    """Record activity and break failure streaks on a successful seal."""
    health = read_health(project, role_name)
    if health is None:
        return
    matched = (FINISH_ONLY_COUNT_FACT,) if finish_only_activity(activity) else ()
    counts = outcome_counts(health, matched=matched)
    _write_health(project, role_name, {**counts, "last_run": run_id,
                                       "last_unit_finished": True,
                                       "updated_at": at or now()})


# The run-entry policy window lives in [usage]. These fixed safety ceilings
# bound one untrusted record and total status-read content.
MAX_RATE_FILE_BYTES = 64 * 1024
MAX_RATE_BYTES = 8 * 1024 * 1024


def finish_only_rates(project, *, as_of=None) -> dict:
    """Prior-24h rates from retained normal-unit results, without text inspection.

    Counts are observed lower bounds when status is unknown/incomplete; only
    complete coverage with a nonempty denominator yields a numeric rate.
    """
    from .run_records import newest_runs, real_run_directory

    from .fs import safe_read

    end = as_of if as_of is not None else dt.datetime.now(dt.timezone.utc)
    if end.tzinfo is None or end.utcoffset() is None:
        raise ValueError("as_of must be timezone-aware")
    end = end.astimezone(dt.timezone.utc)
    start = end - dt.timedelta(hours=24)
    roles = {role: {"finish_only_units": 0, "completed_units": 0, "reasons": {}}
             for role in project.config.roles}
    rate_run_limit = project.config.usage.finish_rate_runs_scanned
    scanned = used_bytes = 0

    def issue(code, role=None):
        for row in ([roles[role]] if role in roles else roles.values()):
            row["reasons"][code] = row["reasons"].get(code, 0) + 1

    def read(name):
        nonlocal used_bytes
        allowance = min(MAX_RATE_FILE_BYTES, MAX_RATE_BYTES - used_bytes)
        if allowance <= 0:
            raise LimitExceeded("scan byte bound")
        # Reserve before IO; refused/unstable reads consume their allowance.
        used_bytes += allowance
        raw = safe_read(project.root, name, allowance)
        used_bytes -= allowance - len(raw)
        value = loads_finite(raw, object_pairs_hook=unique_object)
        if not isinstance(value, dict):
            raise ValueError("not an object")
        return value

    try:
        runs = project.root / "runs"
        newest = newest_runs(runs, rate_run_limit, directories_only=False, since=start.timestamp())
        for _, name in newest:
            if scanned >= rate_run_limit or used_bytes >= MAX_RATE_BYTES:
                issue("scan_limit")
                break
            scanned += 1
            if not real_run_directory(runs / name):
                issue("unsafe_run_entry")
                continue
            if not ID.fullmatch(name):
                issue("invalid_identity")
                continue
            try:
                record = read(f"runs/{name}/result.json")
            except (OSError, ValueError, Denied, LimitExceeded, RecursionError) as exc:
                # Child records live in child.json, not
                # result.json. Only a genuinely absent result may be
                # excluded when the stored started identity is internally
                # consistent with a child; malformed/unsafe results remain
                # incomplete. Local records are not authenticated.
                missing_result = (isinstance(exc, FileNotFoundError)
                                  or isinstance(exc, Denied)
                                  and isinstance(exc.__cause__, FileNotFoundError))
                try:
                    started = read(f"runs/{name}/started.json")
                except (OSError, ValueError, Denied, LimitExceeded, RecursionError):
                    issue("unavailable_record")
                    continue
                if started.get("run") != name:
                    issue("invalid_identity")
                    continue
                child_role = started.get("role")
                if (not isinstance(child_role, str) or not ID.fullmatch(child_role)
                        or child_role not in roles):
                    issue("invalid_identity")
                    continue
                parent = started.get("parent_run")
                if parent is None:
                    issue("unavailable_result", child_role)
                    continue
                if (not isinstance(parent, str) or not ID.fullmatch(parent)
                        or parent == name):
                    issue("invalid_identity", child_role)
                    continue
                if not real_run_directory(runs / parent):
                    issue("invalid_identity", child_role)
                    continue
                if missing_result:
                    continue
                issue("unavailable_result", child_role)
                continue
            role = record.get("role")
            if not isinstance(role, str) or not ID.fullmatch(role):
                issue("invalid_identity")
                continue
            if role not in roles:
                continue
            if record.get("parent_run") is not None:
                issue("invalid_identity", role)
                continue
            if record.get("run") != name:
                # A mismatched run id cannot be attributed to this role
                # from the untrusted record alone.
                issue("invalid_identity")
                continue
            status = record.get("status")
            if status in ("prepared", "bounded", "interrupted"):
                continue
            if status not in ("completed", "waiting"):
                issue("invalid_status", role)
                continue
            try:
                started = read(f"runs/{name}/started.json")
            except (OSError, ValueError, Denied, LimitExceeded, RecursionError):
                issue("unavailable_record", role)
                continue
            if started.get("run") != name or started.get("role") != role:
                # Conflicting role/run identities are unattributable.
                issue("invalid_identity")
                continue
            if started.get("parent_run") is not None:
                issue("invalid_identity", role)
                continue
            try:
                stamp = record["finished_at"]
                if not isinstance(stamp, str) or len(stamp) > 64:
                    raise ValueError("invalid time")
                finished = dt.datetime.fromisoformat(stamp)
                if finished.tzinfo is None or finished.utcoffset() is None:
                    raise ValueError("naive time")
            except (KeyError, ValueError, TypeError):
                issue("invalid_finished_at", role)
                continue
            if not start <= finished < end:
                continue
            row = roles[role]
            row["completed_units"] += 1
            activity = record.get("activity")
            only_finish = _finish_only(activity)
            if (only_finish is None or type(activity.get("open_model_requests")) is not int
                    or activity["open_model_requests"] != 0
                    or any(record.get(key, False) is not False for key in ("truncated", "incomplete"))):
                issue("incomplete_activity", role)
                continue
            if only_finish:
                row["finish_only_units"] += 1
    except OSError:
        issue("unavailable_runs")

    for row in roles.values():
        denominator = row["completed_units"]
        row["status"] = (("incomplete" if denominator else "unknown") if row["reasons"] else
                         "known" if denominator else "no_completed_units")
        row["rate"] = row["finish_only_units"] / denominator if row["status"] == "known" else None
    return {"window": {"start": start.isoformat(), "end": end.isoformat(),
                       "seconds": 86400, "bounds": "[start,end)"},
            "target": 0, "scanned_runs": scanned, "roles": roles}
