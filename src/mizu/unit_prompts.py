"""Unit-opening prompt projections: full and resumed delta views.

This module owns one model-facing contract: the full unit prompt
(:func:`prompt_for`) and the resumed-session delta (:func:`prompt_delta_for`)
plus their tightly coupled bounded projection helpers and role-configured
opening text. Snapshot proof and its diagnostic are projected together
for both prompt variants.

Cached-CI facts are prompt enrichment from a host-authored declared queue
event; generic queue delivery owns admission. Fixed ``ci_head_state`` facts
come from the declared observation driver in `mizu_development.ci_opening`,
and opt-in ``ci_summary`` aggregates are projected by the ``ci_summary``
observation driver the same way. Session selection and its rotation/recovery/fallback
policy (:func:`session_prompt`) now also live here, re-exported by ``runtime``.
Session selection uses the ready-work presence probe in
``mizu_development.open_pages``.
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import TYPE_CHECKING

from mizu_development import open_pages, work_rows

from .shared_records import ack_handle
from . import acceptance, check_jobs, reaction_rules
from mizu_development import reviews
from mizu_development import ci_opening
from .errors import ConfigError, Denied, LimitExceeded
from .fs import DIGEST, canonical, digest, read_json
from .protocol import DEFINITIONS, tool_definitions
from .report import previous as _previous_report
from .run_health import FINISH_ONLY_COUNT_FACT, MISSING_FINISH_COUNT_FACT, outcome_facts
from mizu_development.progress import no_progress_recovery_due, validate_next_step

#: Operator-facing names for declared rotation facts in the audit reason.
ROTATION_FACT_LABELS = {MISSING_FINISH_COUNT_FACT: "missing-finish",
                        FINISH_ONLY_COUNT_FACT: "finish-only"}

if TYPE_CHECKING:  # pragma: no cover - annotations only, never a runtime cycle.
    from .runtime import Context


def _prompt_clock(context: Context) -> dict:
    """Current wall-clock time plus the configured zone for agent reasoning.

    Schema: ``{"now": <ISO-8601 with offset>, "timezone": <name>}`` appended
    last so the stable prefix keeps working caches warm. Bounds: two small
    string fields. Trust: local clock plus operator ``timezone`` (default
    UTC). Retry/cancellation: n/a (pure projection). Evidence: recorded in
    ``prompt_projection.json`` bytes only. Failure: raises on broken
    configuration (fail closed, never a silent UTC day).
    """
    import datetime as _dt
    tz = context.config.tzinfo
    name = context.config.timezone
    return {"now": _dt.datetime.now(tz).isoformat(timespec="seconds"), "timezone": str(name)}


def _prompt_research_state(context: Context):
    """Own role's current research record for prompt injection.

    Returns None without the read capability; ``absent``/``unavailable``
    statuses inject bare so absence never reads as "nothing
    researched"; current records inject whole while within
    ``role_state_prompt_bytes``, else ``truncated`` with generation
    and sizes and no partial content. Constant-size by construction,
    so resumed-session deltas may carry it without unbounded growth.
    """
    caps = set(context.role.capabilities)
    if "research_read" not in caps and "research" not in caps:
        return None
    seen = context.project.role_state.read(context.role.name)
    if seen["status"] != "current":
        return {"status": seen["status"]}
    record = seen["record"]
    body = canonical(record["state"])
    cap = context.config.limits.role_state_prompt_bytes
    if len(body) > cap:
        return {"status": "truncated", "generation": seen["generation"],
                "state_bytes": len(body), "prompt_bytes": cap,
                "updated_at": record.get("updated_at")}
    return {"status": "current", "generation": seen["generation"],
            "updated_at": record.get("updated_at"), "state": record["state"]}


def _operator_messages_projection(context: Context) -> list:
    """Current operator-authored previews not already stated in pending queues."""
    ready = getattr(context, "_operator_messages_ready", False)
    if ready is True:
        cached = getattr(context, "operator_messages", [])
        return list(cached) if isinstance(cached, list) else []
    from . import queue_facts
    shown = set()
    for queue in getattr(context, "queues", []):
        if not isinstance(queue, dict):
            continue
        for message in queue.get("messages", []):
            if not isinstance(message, dict):
                continue
            if "body" in message and isinstance(message.get("id"), str):
                shown.add(message["id"])
            for referred in message.get("refers", []):
                if (isinstance(referred, dict) and "body" in referred
                        and isinstance(referred.get("id"), str)):
                    shown.add(referred["id"])
    # Store and authorization errors are display-critical: fail closed rather
    # than synthesizing an empty operator view.
    rows = queue_facts.operator_messages(context.project, context.role.name,
                                         exclude_ids=shown)
    context.operator_messages = list(rows)
    context._operator_messages_ready = True
    return context.operator_messages


def _wait_delivery(context: Context) -> dict:
    """Identify only sources with frozen deliveries in this opening."""
    sources = [source for source, entries in context.wait_manifests.items() if entries]
    return {"wait_delivery": {"sources": sources, "trust": "external-untrusted"}} if sources else {}


def _work_order_projection(context) -> dict | None:
    """Writer's explicit order freshness for this unit opening (never raises).

    Uses the unit-frozen semantic generation so full and delta share one
    review; arrivals after opening stay unreviewed until the next unit.
    ``absent`` means no plan, ``current`` means the stored generation
    equals the opening one, ``review_due`` means inputs moved, and
    ``unavailable`` means corrupt/unsafe state or an uncomputable opening
    (fail closed, never empty/current). Only roles holding ``work_order``
    see the field; others omit it. A valid plan only changes this display,
    never ready-work, admission or selection.
    """
    try:
        if "work_order" not in set(getattr(context.role, "capabilities", ())):
            return None
    except Exception:
        return {"status": "unavailable"}
    try:
        from mizu_development import work_order as _plan
        projected = _plan.projection_for(context)
    except Exception:
        return {"status": "unavailable"}
    if projected is None:
        return None
    try:
        from .fs import canonical as _canonical
        if len(_canonical(projected)) > 1024 * 1024:
            return {"status": "unavailable"}
    except Exception:
        return {"status": "unavailable"}
    return projected


def _prompt_tool_surface(context: Context) -> dict:
    """Names-only broker surface, bounded by this dispatch role's configured grants.

    This is an opening snapshot, not a live grant: narrowed re-dispatches
    prepend their notice to the original prompt later in the same unit.
    """
    return {
        "tools": [tool["name"] for tool in tool_definitions(
            context.role.capabilities, role=context.role, config=context.config)],
    }


def broker_grant(context: Context) -> dict:
    """Names-only effective broker grant for one physical dispatch, not authority."""
    return {"tools": _prompt_tool_surface(context)["tools"],
            "bound": context.bound_hit, "wrap_up": context.wrap_up_attempted}


def _grant_session(saved, directory):
    from .engine_config import session_generation
    if not isinstance(saved, dict) or not isinstance(saved.get("id"), str) or not saved["id"]:
        return None
    return digest(canonical({"id": saved["id"], "created_at": saved.get("created_at"),
                             "generation": session_generation(directory)}))


def session_grant_evidence(context: Context, directory) -> dict | None:
    """Tail-only evidence, bound to an observed persistent driver selection.

    No provider identifier is projected. Unknown selection, selector fallback,
    failed dispatch, or unreadable session data supplies no transition evidence.
    This record is replaced with the existing prompt cursor after settlement.
    """
    try:
        from .engine_config import read_session, session_generation
        attempt = context._dispatch_evidence["attempts"][-1]
        session = attempt["session"]
        if (attempt["status"] != "returned" or session["unknown_reason"] is not None
                or session["key"] != directory.name
                or session["generation"] != session_generation(directory)):
            return None
        identity = _grant_session(read_session(directory / "session.json"), directory)
        if identity is not None:
            return {"session": identity, **attempt["broker_grant"]}
    except (AttributeError, ConfigError, KeyError, IndexError, OSError, TypeError, ValueError):
        pass
    return None


def session_grant_transition(context: Context, last, saved, directory) -> dict:
    """Explain only an evidenced broker-grant change on this same session.

    Unversioned/malformed/unknown records cannot justify a grant claim. A prior
    unit's per-run bound explains a wrap-up-only reduction; otherwise the exact
    changed tool lists are stated without guessing why they changed.
    """
    from .engine_config import PROMPT_STATE_SCHEMA
    from .protocol import DEFINITIONS
    try:
        if (not isinstance(last, dict) or type(last.get("schema")) is not int
                or last["schema"] != PROMPT_STATE_SCHEMA
                or not isinstance(last.get("snapshot"), str)
                or not DIGEST.fullmatch(last["snapshot"])):
            return {}
        prior = last["broker_grant"]
        tools = prior["tools"]
        current = _prompt_tool_surface(context)["tools"]
        identity = _grant_session(saved, directory)
        bound = prior["bound"]
        wrapped = prior["wrap_up"]
        if (identity is None or set(prior) != {"session", "tools", "bound", "wrap_up"}
                or prior["session"] != identity or type(wrapped) is not bool
                or bound is not None and bound not in ("drain", "deadline", "requests", "tools")
                or wrapped and bound is None
                or not isinstance(tools, list) or len(tools) > len(DEFINITIONS)
                or any(not isinstance(tool, str) or not tool.startswith("mizu_")
                       or tool.removeprefix("mizu_") not in DEFINITIONS for tool in tools)
                or len(set(tools)) != len(tools)
                or context.bound_hit is not None or context.wrap_up_attempted
                or (bound == "drain" and context.project.control().get("draining"))):
            return {}
        old_tools, current_tools = set(tools), set(current)
        if old_tools == current_tools:
            return {}
        added = [tool for tool in current if tool not in old_tools]
        removed = [tool for tool in tools if tool not in current_tools]
        return {"grant_transition": {"previous_bound": bound, "previous_tools": tools,
                                     "added_tools": added, "removed_tools": removed,
                                     "previous_wrap_up": wrapped}}
    except (AttributeError, ConfigError, KeyError, OSError, TypeError, ValueError):
        return {}


def session_row_details(context: Context, last, saved, directory) -> dict | None:
    """Validate the entire bounded cursor before omitting any row details.

    Only observed session identity/generation is used, never an inferred
    adapter compaction signal. Unsupported or unversioned cursors resend full details.
    """
    try:
        from .engine_config import PROMPT_STATE_SCHEMA, session_generation
        required = {"schema", "snapshot", "created_at"}
        allowed = required | {"broker_grant", "row_details", "sections", "generation",
                              "note_snapshot", "opening"}
        if (not isinstance(last, dict) or not required <= set(last) or not set(last) <= allowed
                or type(last["schema"]) is not int or last["schema"] != PROMPT_STATE_SCHEMA
                or not isinstance(last["snapshot"], str) or not DIGEST.fullmatch(last["snapshot"])
                or ("note_snapshot" in last and last["note_snapshot"] is not None
                    and (not isinstance(last["note_snapshot"], str)
                         or not DIGEST.fullmatch(last["note_snapshot"])))
                or ("generation" in last and (type(last["generation"]) is not int
                                              or last["generation"] != session_generation(directory)))
                or ("sections" in last and not (isinstance(last["sections"], list)
                                                and all(isinstance(s, str) for s in last["sections"])))):
            return None
        created = last["created_at"]
        if (not isinstance(created, str) or len(created) > 64
                or dt.datetime.fromisoformat(created).tzinfo is None):
            return None
        details = last["row_details"]
        rows = details["rows"]
        grant = last["broker_grant"]
        from .protocol import DEFINITIONS
        tools = grant["tools"]
        if (not isinstance(grant, dict) or set(grant) != {"session", "tools", "bound", "wrap_up"}
                or not isinstance(tools, list) or len(tools) > len(DEFINITIONS)
                or any(not isinstance(tool, str) or not tool.startswith("mizu_")
                       or tool.removeprefix("mizu_") not in DEFINITIONS for tool in tools)
                or len(set(tools)) != len(tools)
                or type(grant["wrap_up"]) is not bool
                or grant["bound"] is not None and grant["bound"] not in ("drain", "deadline", "requests", "tools")
                or set(details) != {"session", "key", "rows"}
                or details["key"] != directory.name
                or details["session"] != grant["session"]
                or details["session"] != _grant_session(saved, directory)
                or details["session"] is None
                or set(rows) != {"open_work_items", "check_jobs", "shared_checks"}):
            return None
        for group, bound in (("open_work_items", context.config.limits.work_items_prompt),
                             ("check_jobs", 32), ("shared_checks", 32)):
            page = rows[group]
            if (not isinstance(page, dict) or len(page) > bound
                    or any(not isinstance(key, str) or not 0 < len(key) <= 64
                           or not isinstance(value, str) or not DIGEST.fullmatch(value)
                           for key, value in page.items())):
                return None
        return rows
    except (AttributeError, ConfigError, KeyError, OSError, TypeError, ValueError):
        return None


def session_row_evidence(context: Context, directory, grant) -> dict | None:
    """Replace cursor rows only after the driver proved same-session settlement."""
    rows = getattr(context, "prompt_row_fingerprints", None)
    if grant is None or rows is None:
        return None
    return {"session": grant["session"], "key": directory.name, "rows": rows}


def _row_detail_projection(context: Context, work: dict, checks: dict, prior=None) -> tuple:
    """Copy only display rows; never mutate captured work/order or discovery state.

    Fingerprint the complete bounded row, excluding only volatile age counters.
    Identity, status, revision, wait, liveness, truncation and discovery metadata
    always remain explicit. With elision enabled, exact-read-capable roles get
    detail references in full and delta prompts; only validated prior rows can
    additionally be marked unchanged. Current fingerprints replace (never accumulate in)
    the existing session cursor after a settled dispatch.
    """
    fingerprints = {}
    projected = {}
    caps = set(context.role.capabilities)
    for group, rows in (("open_work_items", work["items"]),
                        ("check_jobs", checks["check_jobs"]),
                        ("shared_checks", checks["shared_checks"])):
        fingerprints[group] = {}
        projected[group] = []
        for row in rows:
            identifier = row["id"]
            stable = {k: v for k, v in row.items()
                      if k not in {"age_seconds", "doing_age_seconds", "blocked_age_seconds"}}
            fingerprint = digest(canonical(stable))
            fingerprints[group][identifier] = fingerprint
            detail_keys = (work_rows.PREVIEW_KEYS
                           if group == "open_work_items" else {"command_preview", "error"})
            # Shared candidates are projected before full input validation.
            # `join` revalidates and subscribes, so it is not a guaranteed read.
            if (group != "shared_checks"
                    and context.config.limits.session_delta_details == "elide"
                    and ("work_items_read" if group == "open_work_items" else "check_job") in caps
                    and detail_keys.intersection(row)):
                row = {k: v for k, v in row.items() if k not in detail_keys}
                request = ({"tool": "mizu_work_items_read", "arguments": {"id": identifier}}
                           if group == "open_work_items" else
                           {"tool": "mizu_check_job", "arguments": {
                               "action": "result", "id": identifier}})
                row = {**row, "details_reference": request}
                if prior is not None and prior[group].get(identifier) == fingerprint:
                    row["details_unchanged"] = True
            projected[group].append(row)
    context.prompt_row_fingerprints = fingerprints
    return ({**work, "items": projected["open_work_items"]},
            {**checks, **{k: projected[k] for k in ("check_jobs", "shared_checks")}})


def _prompt_run_identity(context: Context) -> dict:
    """Bounded run identity for the opening prompt (never fails).

    The run directory name is the run id. ``started_at`` is read back from
    the run's own ``started.json`` when present; prompts built before it is
    written (or with an unreadable record) carry the id alone.
    """
    identity = {"id": context.run_dir.name}
    try:
        started = read_json(context.run_dir / "started.json", {})
    except Exception:
        started = {}
    if isinstance(started, dict) and isinstance(started.get("started_at"), str):
        identity["started_at"] = started["started_at"]
    return identity


def _prompt_capture_limit(context: Context) -> str | None:
    """The capture-limit cause that still applies to this role, if any.

    A workspace file that cannot be captured ends the unit that produced it.
    The cause is set when a capture fails, kept while it applies, and
    cleared when a capture succeeds, so the next unit reads a live cause
    instead of repeating the same capture failure. Bounded to the stored
    health record value.
    """
    try:
        health = read_json(context.project.root / "health" / f"{context.role.name}.json", {})
    except (OSError, ValueError, TypeError):
        return None
    if not isinstance(health, dict):
        return None
    cause = health.get("capture_limit")
    return cause if isinstance(cause, str) and cause else None


def _published_snapshot(context: Context) -> dict:
    proof, diagnostic = acceptance.effective_projection(context.project, context.snapshot)
    return {**{k: context.snapshot[k] for k in (
        "id", "code_digest", "created_at", "verification")},
        "effective_verification": proof, "effective_verification_diagnostic": diagnostic}


def _continuation_step(context: Context) -> str | None:
    """Expose the pending typed handoff even when a higher-priority event wins.

    Schema: one validated finish ``next_step`` string or None. Trust: the
    dispatch path already validated the writer handoff and copied it into the
    Context; admission cause does not erase it. Bounds: the protocol's intrinsic
    next-step limit. Failure: malformed or absent step fails closed to None.
    """
    value = getattr(context, "pending_next_step", None)
    if value is None:
        return None
    try:
        return validate_next_step(value)
    except (Denied, OSError, ValueError, TypeError):
        return None


def _previous_state(context: Context) -> dict | None:
    """The prior finish summary and note only while this dispatch resumes its conversation.

    Schema: a bounded object of available summary and state strings,
    or None. Trust: the cursor's explicit note binding and generation, checked
    against the opening's pinned snapshot id; observing a snapshot does not make
    its prose yours. The object is untrusted data and is never interpreted as an
    instruction. Bounds are the corresponding finish-field ceilings already
    validated at seal time. Rotation (a generation bump), a reset (missing
    session directory), a stale cursor, malformed records, and ephemeral or
    non-persistent dispatches deliver None. Failure: unreadable or malformed
    state fails closed to None.
    """
    directory = getattr(context, "previous_state_session_dir", None)
    if directory is None or getattr(context, "ephemeral", False):
        return None
    try:
        from .engine_config import read_prompt_state, session_generation
        cursor = read_prompt_state(Path(directory))
        if (not isinstance(cursor, dict)
                or cursor.get("note_snapshot") != context.snapshot.get("id")
                or type(cursor.get("generation")) is not int
                or cursor["generation"] != session_generation(directory)):
            return None
    except (ConfigError, Denied, LimitExceeded, OSError, TypeError, ValueError):
        return None
    snapshot = context.snapshot
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("summary"), str):
        return None
    properties = DEFINITIONS["finish"][1]["properties"]
    prose = {}
    for field in ("summary", "state"):
        if field not in snapshot:
            continue
        value = snapshot[field]
        if not isinstance(value, str):
            return None
        prose[field] = value[:properties[field]["maxLength"]]
    return prose or None


def _event_sections(context, opening):
    """Decorate prompt copies only, never the frozen rows used for settlement."""
    for name, rows in (("failure_events", getattr(context, "failure_events", ())),
                       ("wait_events", opening["wait_events"])):
        if rows or name == "wait_events":
            yield name, [{**row, "ack_handle": ack_handle(context, row["ack_token"])}
                         if "ack_token" in row else row for row in rows]


def prompt_for(context: Context) -> str:
    return _render(context, ci_opening.opening(context))


def prompt_delta_for(context: Context, *, grant_transition: dict | None = None,
                     prior_rows: dict | None = None) -> str:
    """Restate bounded unit facts without history for a resumed session.

    Only validated same-session evidence may identify unchanged detail rows
    or a change of broker grants. The charter stays in system instructions.
    """
    return _render(context, ci_opening.opening(context), delta=True,
                   grant_transition=grant_transition, prior_rows=prior_rows)


def _render(context, captured, *, delta=False, grant_transition=None, prior_rows=None):
    """Use one section contract for both forms; keep run identity and clock last.

    Queue bodies and operator previews are budgeted separately before the
    final driver cap. Only serialized bodies can earn delivery credit. Work
    inventory errors propagate rather than masquerading as an empty page.
    """
    caps = set(context.role.capabilities)
    sections, ci, opening = captured
    work = opening["open_work_items"] if "open_work_items" in sections else {"items": []}
    checks = (check_jobs.prompt_projection(context) if "check_jobs" in sections
              else {"check_jobs": [], "shared_checks": []})
    work, checks = _row_detail_projection(context, work, checks, prior_rows)
    if delta:
        snapshot_fields = {"snapshot_delta": {key: context.snapshot[key] for key in ("id", "code_digest")}}
    else:
        history = context.project.snapshots.history(context.snapshot["id"], context.config.limits.prompt_snapshots)
        snapshot_fields = {"recent_snapshots": [
            {key: row[key] for key in ("id", "created_at", "outcome", "code_digest")} for row in history]}
    payload = {
        "unit": context.role.unit_opening,
        "unit_tool_surface": _prompt_tool_surface(context),
        "goal_digest": context.goal_digest,
        **(grant_transition or {}),
        "admission": context.admission,
        "continuation_step": _continuation_step(context),
        "published_snapshot": _published_snapshot(context),
    }
    if source := getattr(context, "continuation_source_snapshot", None):
        payload["continuation_source_snapshot"] = source
    if "previous_state" in sections:
        payload["previous_state"] = _previous_state(context)
    payload.update(snapshot_fields)
    payload.update(workspace="/workspace", workspace_mode=context.role.workspace)
    payload.update(reviews.prompt(context))
    if "queues" in sections:
        payload.update(queues=list(getattr(context, "queues", [])),
                       operator_messages=_operator_messages_projection(context))
    if "open_work_items" in sections:
        payload["open_work_items"] = work
    payload.update(_event_sections(context, opening))
    payload.update(_wait_delivery(context))
    if "ready_work" in sections:
        payload["ready_work"] = opening["ready_work"]
    if "check_jobs" in sections:
        payload.update(checks)
    if "acceptance" in sections:
        payload["acceptance_commands"] = list(context.project.verify) if "verify" in caps else []
    if "research" in sections:
        payload["research_state"] = _prompt_research_state(context)
    payload["capture_limit"] = _prompt_capture_limit(context)
    payload.update(ci)
    if "report" in sections:
        payload["previous_report"] = _previous_report(context.project) if "report" in caps else None
    if "work_order" in sections:
        payload["work_order"] = _work_order_projection(context)
    payload["run"] = _prompt_run_identity(context)
    payload.update(_prompt_clock(context))
    return json.dumps(payload, ensure_ascii=False)


def fitted_opening(context, driver, directory, decoded, prompt):
    """Reduce fitted JSON in place, keeping each delivery and its credit together."""
    from . import opening_delta
    deliveries = ci_opening.deliveries(context.project, context.role.name, decoded)
    results = [job['id'] for job in decoded.get('check_jobs', [])
               if job.get('status') in check_jobs.TERMINAL_WAKE_STATUSES]
    pinned = set(deliveries)
    if results:
        pinned.add('check_jobs')
    display, index, sizes = opening_delta.project(context, driver, directory, decoded, prompt, pinned=pinned)
    return display, index, sizes, results, tuple(deliveries.values())


def session_prompt(context: Context, role, run_dir: Path) -> tuple:
    """Choose the full or delta prompt for this dispatch.

    Schema: peeks at the content-bound session record for the role profile;
    returns ``(prompt, mode, session_key, rotation, session_dir)`` where mode
    is ``"full"`` or ``"delta"`` and rotation is the ``rotation.json`` record
    (or None). Bounds: prompt-state and rotation evidence are small JSON
    files. Once a persistent profile is selected, session read and rotation
    failures propagate before dispatch. No-progress recovery also
    rotates a due persistent session before dispatch, even if its session
    record is missing. A configured missing-finish ``rotate`` reaction also
    rotates a persistent session, but only when the filtered ready-work scan
    shows actionable (open/doing) work without structured waits.
    Evidence: rotations write ``rotation.json``; dispatches record the mode
    in ``prompt_projection.json``; the Engine records failed rotations in the
    run ``error.json``. Failure: a due rotation removes
    ``session.json`` so the next dispatch mints a fresh provider session
    while the published snapshot and composed policy reload unchanged; a
    missing record otherwise takes the full prompt.
    """
    from .engine_config import (effective, read_prompt_state, rotate_session,
                                rotation_due, session_record)
    context.opening_baseline = None
    if getattr(context, "ephemeral", False):
        return prompt_for(context), "full", "", None, None

    def full(key="", rotation=None, directory=None):
        return _render(context, ci_opening.opening(context, requester=True)), "full", key, rotation, directory

    try:
        settings = effective(context.config, role, role.profile)
    except Exception:
        return full()
    if settings.get("session") != "persistent":
        return full()
    path, saved = session_record(context, role.profile, settings)
    session_dir = path.parent
    key = session_dir.name
    baseline = context.role_cursor if context.role_cursor is not None else context.snapshot
    progress = baseline.get("progress")
    recovery_due = no_progress_recovery_due(baseline, context.config, context.role.name)
    recovery_reason = (
        f"no-progress units {progress['no_progress_count']} "
        f">={context.config.limits.no_progress_recovery_after}") if recovery_due else None
    rotation_reason = None
    try:
        rules = context.config.reaction_rules
        if rules:
            health = read_json(context.project.root / "health" / f"{context.role.name}.json", {})
            if isinstance(health, dict):
                facts = outcome_facts(health)
                # Keep each selection tied to its declaration for the audit
                # reason. The first matching rotation rule decides, even when
                # the ready-work guard refuses this dispatch's rotation.
                for rule in rules:
                    if reaction_rules.select(facts, (rule,)) != [{"kind": "rotate"}]:
                        continue
                    if open_pages._has_ready_work(context.project, context.role):
                        label = ROTATION_FACT_LABELS.get(rule["fact"], rule["fact"])
                        rotation_reason = (f"{label} units {facts.get(rule['fact'], 0)} "
                                           f">={rule['at_least']}")
                    break
    except Exception:
        rotation_reason = None
    # Rotation failures must propagate before any driver observation or dispatch.
    due, reason = rotation_due(context.config.limits, saved) if saved is not None else (False, None)
    if due or recovery_due or rotation_reason:
        record = rotate_session(path, run_dir, reason if due else recovery_reason or rotation_reason)
        return full(key, record, session_dir)
    if saved is None:
        return full(key, directory=session_dir)

    context.previous_state_session_dir = session_dir
    try:
        last = read_prompt_state(session_dir)
        prior_rows = session_row_details(context, last, saved, session_dir)
        transition = session_grant_transition(context, last, saved, session_dir)
    except Exception:
        return full(key, directory=session_dir)
    # Observing a driver writes queue evidence. A display fallback must not
    # repeat the observation or switch to a different poll generation.
    captured = ci_opening.opening(context, requester=True)
    try:
        prompt = _render(context, captured, delta=True, grant_transition=transition, prior_rows=prior_rows)
        if prior_rows is not None:
            context.opening_baseline = last.get("opening")
        return prompt, "delta", key, None, session_dir
    except Exception:
        return _render(context, captured), "full", key, None, session_dir
