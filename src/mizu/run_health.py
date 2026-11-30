"""Role health and capture-cause bookkeeping for completed run outcomes."""
from __future__ import annotations

import contextlib
import datetime as dt
import os

from . import reaction_rules
from . import scoped_pause
from .errors import Cancelled, CaptureLimitExceeded, MissingFinish
from .fs import ID, now, read_json, touch_directory, write_json
from .snapshot import MAX_MISSING_FINISH_STREAK, missing_finish_streak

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
MAX_OBSERVED_COUNT = MAX_MISSING_FINISH_STREAK


def _failure_event_path(project, role_name):
    """Bounded per-role failure-event path (None when unusable, never raises)."""
    try:
        name = str(role_name)
        if (not name or "/" in name or "\\" in name or "\x00" in name
                or ".." in name):
            return None
        return project.root / "health" / "events" / f"{name}.json"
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
    try:
        name = str(role_name)
        path = _failure_event_path(project, name)
        if path is None:
            return None
        value = read_json(path, None, max_bytes=MAX_FAILURE_EVENT_BYTES)
        if not isinstance(value, dict) or value.get("kind") != FAILURE_EVENT_KIND:
            return None
        if (value.get("role") != name
                or not isinstance(value.get("error_class"), str)
                or not isinstance(value.get("error"), str)
                or len(value["error"]) > MAX_ERROR_TEXT
                or not isinstance(value.get("unit"), str)
                or len(value["unit"]) > MAX_UNIT_CHARS
                or not isinstance(value.get("at"), str)
                or type(value.get("generation")) is not int
                or not 0 <= value["generation"] <= MAX_FAILURE_GENERATION):
            return None
        return value
    except Exception:
        return None


def emit_failure_event(project, role_name, run_id, exc, *, at=None):
    """Persist one bounded named failure event, or return None on any failure.

    The record is one bounded file per role, replaced on each failure; a
    generation counter distinguishes a new event from one already routed.
    This is additive: the configured reaction, control state and
    dispatch are untouched. Never raises, so failure bookkeeping cannot break
    the run it observes.
    """
    try:
        name = str(role_name)
        path = _failure_event_path(project, name)
        if path is None:
            return None
        previous = read_failure_event(project, name)
        if previous is None:
            # A record already at this path that cannot be read is not a fresh
            # start: writing generation 0 would regress a load-bearing counter.
            try:
                # lexists sees a dangling symlink as present; exists() would
                # follow it and report absent, regressing the counter.
                if os.path.lexists(path):
                    return None
            except Exception:
                return None
        generation = (previous["generation"] + 1) if previous else 0
        generation = min(generation, MAX_FAILURE_GENERATION)
        record = {
            "kind": FAILURE_EVENT_KIND,
            "role": name,
            "unit": (str(run_id) if isinstance(run_id, str) else "")[:MAX_UNIT_CHARS],
            "error_class": type(exc).__name__[:MAX_UNIT_CHARS],
            "error": str(exc)[:MAX_ERROR_TEXT],
            "at": at if isinstance(at, str) and at else now(),
            "generation": generation,
        }
        write_json(path, record)
        return record
    except Exception:
        return None


def _success_event_path(project, role_name):
    """Bounded per-role success-event path (None when unusable, never raises).

    Success events live under ``health/events/success/`` so they never collide
    with the per-role failure events directly under ``health/events/`` and are
    not read by the ``health/*.json`` health-record globs.
    """
    try:
        name = str(role_name)
        if (not name or "/" in name or "\\" in name or "\x00" in name
                or ".." in name):
            return None
        return project.root / "health" / "events" / "success" / f"{name}.json"
    except Exception:
        return None


def read_success_event(project, role_name):
    """Return one bounded named success event for a role (never raises).

    Schema: ``kind`` names the event, ``role`` and ``unit`` identify its source,
    ``at`` is its time and ``generation`` lets a routing gate detect a new
    success without interpreting the fact. Unknown kinds, wrong roles,
    unbounded fields and malformed records fail closed as absent.
    """
    try:
        name = str(role_name)
        path = _success_event_path(project, name)
        if path is None:
            return None
        value = read_json(path, None, max_bytes=MAX_SUCCESS_EVENT_BYTES)
        if not isinstance(value, dict) or value.get("kind") != SUCCESS_EVENT_KIND:
            return None
        if (value.get("role") != name
                or not isinstance(value.get("unit"), str)
                or len(value["unit"]) > MAX_UNIT_CHARS
                or not isinstance(value.get("at"), str)
                or type(value.get("generation")) is not int
                or not 0 <= value["generation"] <= MAX_SUCCESS_GENERATION):
            return None
        return value
    except Exception:
        return None


def emit_success_event(project, role_name, run_id, *, at=None):
    """Persist one bounded named success event, or return None on any failure.

    The record is one bounded file per role, replaced on each success; a
    generation counter distinguishes a new success from one already routed.
    This is additive: the configured reaction, control state and
    dispatch are untouched. Never raises, so success bookkeeping cannot break
    the run it observes.
    """
    try:
        name = str(role_name)
        path = _success_event_path(project, name)
        if path is None:
            return None
        previous = read_success_event(project, name)
        if previous is None:
            # A record already at this path that cannot be read is not a fresh
            # start: writing generation 0 would regress a load-bearing counter
            # and let a released fact-ended pause re-engage or a new one release
            # spuriously. Fail closed rather than reset.
            try:
                # lexists sees a dangling symlink as present; exists() would
                # follow it and report absent, regressing the counter.
                if os.path.lexists(path):
                    return None
            except Exception:
                return None
        generation = (previous["generation"] + 1) if previous else 0
        generation = min(generation, MAX_SUCCESS_GENERATION)
        record = {
            "kind": SUCCESS_EVENT_KIND,
            "role": name,
            "unit": (str(run_id) if isinstance(run_id, str) else "")[:MAX_UNIT_CHARS],
            "at": at if isinstance(at, str) and at else now(),
            "generation": generation,
        }
        write_json(path, record)
        # Success facts can end a scoped pause. Publish a portable mtime hint
        # on the nested directory so an idle daemon observes the new fact even
        # where replacing a child does not advance the directory timestamp.
        touch_directory(path.parent)
        return record
    except Exception:
        return None


def _missing_finish_event_path(project, role_name):
    """Bounded per-role missing-finish-event path (None when unusable, never raises).

    Missing-finish events live under ``health/events/missing_finish/`` so they
    never collide with failure or success events directly under
    ``health/events/`` or ``health/events/success/``, and are not read by the
    ``health/*.json`` health-record globs.
    """
    try:
        name = str(role_name)
        if (not name or "/" in name or "\\" in name or "\x00" in name
                or ".." in name):
            return None
        return (project.root / "health" / "events" / "missing_finish" /
                f"{name}.json")
    except Exception:
        return None


def read_missing_finish_event(project, role_name):
    """Return one bounded named missing-finish event for a role (never raises).

    Schema: ``kind`` names the event, ``role`` and ``unit`` identify its source,
    ``at`` is its time and ``generation`` lets a later routing slice detect a
    new event without interpreting the fact. Unknown kinds, wrong roles,
    unbounded fields and malformed records fail closed as absent.
    """
    try:
        name = str(role_name)
        path = _missing_finish_event_path(project, name)
        if path is None:
            return None
        value = read_json(path, None, max_bytes=MAX_MISSING_FINISH_EVENT_BYTES)
        if (not isinstance(value, dict)
                or value.get("kind") != MISSING_FINISH_EVENT_KIND):
            return None
        if (value.get("role") != name
                or not isinstance(value.get("unit"), str)
                or len(value["unit"]) > MAX_UNIT_CHARS
                or not isinstance(value.get("at"), str)
                or type(value.get("generation")) is not int
                or not 0 <= value["generation"] <= MAX_MISSING_FINISH_GENERATION):
            return None
        return value
    except Exception:
        return None


def emit_missing_finish_event(project, role_name, run_id, *, at=None):
    """Persist one bounded named missing-finish event, or None on any failure.

    The record is one bounded file per role, replaced on each counted
    missing-finish; its own generation counter distinguishes a new event from
    one already observed. This is additive: the configured reaction, control
    state, dispatch and the failure and success facts are untouched. Never
    raises, so bookkeeping cannot break the run it observes.
    """
    try:
        name = str(role_name)
        path = _missing_finish_event_path(project, name)
        if path is None:
            return None
        previous = read_missing_finish_event(project, name)
        if previous is None:
            # A record already at this path that cannot be read is not a fresh
            # start: writing generation 0 would regress a load-bearing counter.
            try:
                # lexists sees a dangling symlink as present; exists() would
                # follow it and report absent, regressing the counter.
                if os.path.lexists(path):
                    return None
            except Exception:
                return None
        generation = (previous["generation"] + 1) if previous else 0
        generation = min(generation, MAX_MISSING_FINISH_GENERATION)
        record = {
            "kind": MISSING_FINISH_EVENT_KIND,
            "role": name,
            "unit": (str(run_id) if isinstance(run_id, str) else "")[:MAX_UNIT_CHARS],
            "at": at if isinstance(at, str) and at else now(),
            "generation": generation,
        }
        write_json(path, record)
        return record
    except Exception:
        return None


def observed_facts(project, roles=None):
    """Return observed named facts as ``{(kind, role): generation}``.

    Only durable, bounded named events are facts; failure, success and
    missing-finish events contribute, keyed by their kind and role at the
    highest valid generation observed. ``roles`` defaults to the project's
    enabled roles.
    Malformed or unreadable events fail closed as absent. Never raises.
    """
    facts = {}
    try:
        names = list(project.roles) if roles is None else list(roles)
    except Exception:
        return facts
    for role in names:
        for kind, reader in ((FAILURE_EVENT_KIND, read_failure_event),
                             (SUCCESS_EVENT_KIND, read_success_event),
                             (MISSING_FINISH_EVENT_KIND,
                              read_missing_finish_event)):
            try:
                event = reader(project, role)
            except Exception:
                continue
            if not isinstance(event, dict) or event.get("role") != role:
                continue
            generation = event.get("generation")
            if type(generation) is int and generation >= 0:
                key = (kind, role)
                if generation > facts.get(key, -1):
                    facts[key] = generation
    return facts


def outcome_facts(health) -> dict[str, int]:
    """Expose already-recorded per-role outcome counts as bounded named facts.

    A failure count and a missing-finish count are read from a role health
    record; nothing is counted, inferred or written here. Values must be
    exact non-negative integers no greater than ``MAX_OBSERVED_COUNT``:
    absent, malformed, negative and oversized values are omitted entirely so
    a declared policy sees them as zero through its own default. Fail closed
    on any unexpected input, never raise and never mutate the input.

    These are named facts only. The kernel interprets no threshold from them
    and creates no action; a caller passes them to declared policy, which
    decides what, if anything, a count means.
    """
    facts = {}
    try:
        if isinstance(health, dict):
            for name in (FAILURE_COUNT_FACT, MISSING_FINISH_COUNT_FACT):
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


def _failure_reaction_rule(reaction):
    """Translate one validated config reaction into one opaque declared rule.

    The caller owns the meaning of the descriptor; the evaluator only matches
    the named fact against ``at_least``. Malformed input yields no rule, so a
    bad configuration cannot create a pause. Never raises.
    """
    try:
        if not isinstance(reaction, dict):
            return None
        scope = reaction.get("scope")
        if scope not in (scoped_pause.SCOPE_ROLE, scoped_pause.SCOPE_PROJECT):
            return None
        after = reaction.get("after")
        if type(after) is not int or not 0 < after <= reaction_rules.MAX_AT_LEAST:
            return None
        seconds = reaction.get("seconds")
        if type(seconds) is not int or not 1 <= seconds <= MAX_REACTION_PAUSE_SECONDS:
            return None
        retry = reaction.get("retry_seconds", 0)
        if type(retry) is not int or not 0 <= retry <= MAX_REACTION_PAUSE_SECONDS:
            return None
        end_role = reaction.get("end_role")
        if not isinstance(end_role, str) or (end_role and not ID.fullmatch(end_role)):
            return None
        return {"name": "failure_pause", "fact": FAILURE_COUNT_FACT,
                "at_least": after,
                "action": {"kind": "pause", "scope": scope, "seconds": seconds,
                           "retry_seconds": retry, "end_role": end_role,
                           "after": after}}
    except Exception:
        return None


def apply_failure_reaction(project, role_name, exc, reaction, *, failures,
                           recorded_cause=None, at=None):
    """Record the operator-declared reaction to a consecutive failure.

    ``reaction`` is ``config.failure_reaction(config)``: ``scope`` selects a
    role or the whole project, ``after`` is the failure threshold, ``seconds``
    bounds the time end and ``retry_seconds`` spaces a configured self-observer's
    admission. This caller declares one opaque rule and the
    kernel-neutral evaluator (``reaction_rules.select``) decides whether the
    observed failure count reaches its threshold; only this caller boundary
    interprets the selected action descriptor. A configured observer role may
    release a role-scoped pause early through its next success fact; a
    self-observer does so only after its configured retry spacing has admitted
    it for a new unit. The cause is opaque bounded policy data; no error text
    enters the pause record. Never touches control state and never raises.
    """
    if isinstance(exc, Cancelled):
        return None
    try:
        rule = _failure_reaction_rule(reaction)
        if rule is None:
            return None
        selected = reaction_rules.select({FAILURE_COUNT_FACT: failures}, [rule])
        if not selected:
            return None
        action = selected[0]
        if not isinstance(action, dict) or action.get("kind") != "pause":
            return None
        scope = action.get("scope")
        if scope not in (scoped_pause.SCOPE_ROLE, scoped_pause.SCOPE_PROJECT):
            return None
        seconds = action.get("seconds")
        if type(seconds) is not int or not 1 <= seconds <= MAX_REACTION_PAUSE_SECONDS:
            return None
        retry = action.get("retry_seconds")
        if type(retry) is not int or not 0 <= retry <= MAX_REACTION_PAUSE_SECONDS:
            retry = 0
        end_role = action.get("end_role")
        if not isinstance(end_role, str) or (end_role and not ID.fullmatch(end_role)):
            return None
        after = action["after"]
        if type(after) is not int or not 0 < after <= reaction_rules.MAX_AT_LEAST:
            return None
        time_end = {"kind": scoped_pause.END_TIME, "at": _reaction_end(at, seconds)}
        if not time_end["at"]:
            return None
        pause_name = (f"failure-{role_name}" if scope == scoped_pause.SCOPE_ROLE
                      else "failure-project")
        pause_scope = ({"kind": scoped_pause.SCOPE_ROLE, "role": role_name}
                       if scope == scoped_pause.SCOPE_ROLE
                       else {"kind": scoped_pause.SCOPE_PROJECT})
        cause = {"kind": "failure_reaction",
                 "error_class": type(exc).__name__[:MAX_UNIT_CHARS], "after": after}
        if (isinstance(recorded_cause, str) and recorded_cause
                and len(recorded_cause) <= MAX_ERROR_TEXT):
            cause["capture_limit"] = recorded_cause
        ends = time_end
        admit_after = None
        observer = (scope == scoped_pause.SCOPE_ROLE
                    and isinstance(end_role, str) and end_role
                    and len(end_role) <= scoped_pause.MAX_ROLE_CHARS
                    and ID.fullmatch(end_role))
        self_retry = observer and end_role == role_name and retry > 0
        use_fact = observer and (end_role != role_name or self_retry)
        if self_retry:
            admit_after = _reaction_end(at, retry)
            if not admit_after:
                use_fact = False
        if use_fact:
            event = read_success_event(project, end_role)
            generation = (event["generation"] + 1
                          if isinstance(event, dict)
                          and type(event.get("generation")) is int else 0)
            fact_end = {"kind": scoped_pause.END_FACT, "name": SUCCESS_EVENT_KIND,
                        "role": end_role, "generation": generation}
            if 0 <= generation <= scoped_pause.MAX_GENERATION:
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


def _record_health_failure(project, role_name, run_id, exc, reaction, cause=None,
                           resolved=False):
    """Advance the consecutive-failure counter once for a terminal failure.

    A configured reaction records a bounded scoped pause at the threshold;
    the counter, capture-cause and missing-finish semantics are unchanged. A terminal
    missing-finish increments the dedicated consecutive-missing-finish
    streak; any other counted failure resets it to zero. The streak lives
    in the same health record (``consecutive_missing_finish``) and is
    bounded by ``MAX_MISSING_FINISH_STREAK``.
    """
    with contextlib.suppress(OSError, ValueError, TypeError):
        health = read_json(project.root / "health" / f"{role_name}.json", {})
        if not isinstance(health, dict):
            health = {}
        failures = health.get("consecutive_failures", 0)
        if type(failures) is not int or failures < 0:
            failures = 0
        failures += 1
        if isinstance(exc, MissingFinish):
            streak = missing_finish_streak(health) + 1
            streak = min(streak, MAX_MISSING_FINISH_STREAK)
            emit_missing_finish_event(project, role_name, run_id)
        else:
            streak = 0
        observed = _capture_cause(exc, cause)
        previous = health.get("capture_limit") if isinstance(health, dict) else None
        # The cause that still applies: this unit's, or the recorded one while
        # nothing proved the workspace representable again.
        if observed:
            recorded = observed
        elif resolved:
            recorded = None
        else:
            recorded = previous if isinstance(previous, str) and previous else None
        write_json(project.root / "health" / f"{role_name}.json",
                   {"consecutive_failures": failures, "consecutive_missing_finish": streak,
                    "last_run": run_id, "updated_at": now(), **_failure_fact(exc),
                    **({"capture_limit": recorded} if recorded else {})})
        emit_failure_event(project, role_name, run_id, exc)
        apply_failure_reaction(project, role_name, exc, reaction,
                               failures=failures, recorded_cause=recorded)


def _record_missing_finish_only(project, role_name, run_id, exc, cause=None,
                                resolved=False):
    """Count a suppressed missing-finish toward the rotation streak only.

    A missing-finish with ``missing_finish_counts_as_failure`` disabled never
    touches the consecutive-failure brake or the pause control; it only
    advances the dedicated consecutive-missing-finish streak so a stuck
    session still rotates. Failure: never raises.
    """
    with contextlib.suppress(OSError, ValueError, TypeError):
        health = read_json(project.root / "health" / f"{role_name}.json", {})
        if not isinstance(health, dict):
            health = {}
        streak = min(missing_finish_streak(health) + 1, MAX_MISSING_FINISH_STREAK)
        failures = health.get("consecutive_failures", 0)
        if type(failures) is not int or failures < 0:
            failures = 0
        observed = _capture_cause(exc, cause)
        previous = health.get("capture_limit") if isinstance(health, dict) else None
        if observed:
            recorded = observed
        elif resolved:
            recorded = None
        else:
            recorded = previous if isinstance(previous, str) and previous else None
        write_json(project.root / "health" / f"{role_name}.json",
                   {"consecutive_failures": failures, "consecutive_missing_finish": streak,
                    "last_run": run_id, "updated_at": now(), **_failure_fact(exc),
                    **({"capture_limit": recorded} if recorded else {})})
        emit_failure_event(project, role_name, run_id, exc)
        emit_missing_finish_event(project, role_name, run_id)


def _clear_missing_finish_streak(project, role_name):
    """Reset the missing-finish streak after a non-missing-finish unit.

    Best-effort and byte-preserving when there is nothing to reset: a
    health record without the streak field (or already zero) is left
    untouched so bounded/deferred paths stay exactly as before.
    Failure: never raises.
    """
    with contextlib.suppress(OSError, ValueError, TypeError):
        path = project.root / "health" / f"{role_name}.json"
        health = read_json(path, {})
        if not isinstance(health, dict):
            return
        if health.get("consecutive_missing_finish", 0) == 0 and "consecutive_missing_finish" not in health:
            return
        if missing_finish_streak(health) == 0 and health.get("consecutive_missing_finish") == 0:
            return
        health = {**health, "consecutive_missing_finish": 0, "updated_at": now()}
        write_json(path, health)


# The run-entry policy window lives in [usage]. These fixed safety ceilings
# bound one untrusted record and total status-read content.
MAX_RATE_FILE_BYTES = 64 * 1024
MAX_RATE_BYTES = 8 * 1024 * 1024


def finish_only_rates(project, *, as_of=None) -> dict:
    """Prior-24h rates from retained normal-unit results, without text inspection.

    Counts are observed lower bounds when status is unknown/incomplete; only
    complete coverage with a nonempty denominator yields a numeric rate.
    """
    import datetime as dt
    import json
    import os
    import stat
    from pathlib import Path

    from .errors import Denied, LimitExceeded
    from .fs import ID, loads_finite, safe_read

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

    def unique_object(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                raise ValueError("duplicate key")
            obj[key] = value
        return obj

    def real_dir(path):
        try:
            info = path.lstat()
        except OSError:
            return False
        if not stat.S_ISDIR(info.st_mode):
            return False
        try:
            if path.is_symlink():
                return False
        except OSError:
            return False
        if getattr(info, "st_file_attributes", 0) & 0x400:
            return False
        if getattr(info, "st_reparse_tag", 0):
            return False
        return True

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

    def activity_valid(activity):
        if not isinstance(activity, dict) or type(activity.get("schema")) is not int or activity["schema"] != 1:
            return False
        if any(activity.get(key) is not False for key in
               ("truncated", "counts_truncated", "incomplete") if key in activity):
            return False
        if type(activity.get("open_model_requests")) is not int or activity["open_model_requests"] != 0:
            return False
        counts = activity.get("counts")
        return (isinstance(counts, dict) and 0 < len(counts) <= 128
                and all(isinstance(key, str) and 0 < len(key) <= 128 and key.isprintable()
                        and type(value) is int and 0 <= value <= 2**63 - 1
                        for key, value in counts.items())
                and counts.get("tool_call:finish", 0) > 0)

    try:
        runs = project.root / "runs"
        if not real_dir(runs):
            raise OSError("unsafe runs directory")
        with os.scandir(runs) as scanned_entries:
            # Newest first by directory change time, which a run advances when
            # it writes its result: an entry last changed before the window
            # cannot have finished inside it, so the bound covers the recent
            # runs rather than an arbitrary sample.
            entries = []
            for entry in scanned_entries:
                try:
                    entries.append((entry.stat(follow_symlinks=False).st_mtime, entry))
                except OSError:
                    entries.append((float("inf"), entry))
            entries.sort(key=lambda pair: pair[0], reverse=True)
        for changed, entry in entries:
            if changed < start.timestamp():
                break
            if scanned >= rate_run_limit or used_bytes >= MAX_RATE_BYTES:
                issue("scan_limit")
                break
            scanned += 1
            if not real_dir(Path(entry.path)):
                issue("unsafe_run_entry")
                continue
            name = entry.name
            if not ID.fullmatch(name):
                issue("invalid_identity")
                continue
            try:
                record = read(f"runs/{name}/result.json")
            except (OSError, ValueError, Denied, LimitExceeded, RecursionError) as exc:
                # Child records live in consultation/delegation.json, not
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
                if not real_dir(runs / parent):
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
            if (any(record.get(key) is not False for key in ("truncated", "incomplete") if key in record)
                    or not activity_valid(record.get("activity"))):
                issue("incomplete_activity", role)
                continue
            counts = record["activity"]["counts"]
            if not any(key.startswith("tool_call:") and key != "tool_call:finish" and value > 0
                       for key, value in counts.items()):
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
