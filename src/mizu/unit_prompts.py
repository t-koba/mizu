"""Unit-opening prompt projections: full and resumed delta views.

This module owns one model-facing contract: the full unit prompt
(:func:`prompt_for`) and the resumed-session delta (:func:`prompt_delta_for`)
plus their tightly coupled bounded projection helpers and role-configured
opening text. Snapshot proof and its diagnostic are projected together
for both prompt variants.

Development policy supplies its opening fields and delivery selection.
Session selection and its rotation/recovery/fallback
policy (:func:`session_prompt`) now also live here, re-exported by ``runtime``.
Deployment policy gates reaction-driven rotation.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING

from .shared_records import ack_handle
from . import acceptance, check_jobs, reaction_rules
from .errors import Busy, ConfigError, Denied, LimitExceeded
from .fs import DIGEST, canonical, digest, read_json
from .protocol import FINISH_PROSE_LIMITS, operation_names, tool_definitions
from .report import previous as _previous_report
from .run_health import FINISH_ONLY_COUNT_FACT, MISSING_FINISH_COUNT_FACT, outcome_facts, read_health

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


def _valid_message_id(value) -> bool:
    return (isinstance(value, str) and len(value) == 32
            and all(char in "0123456789abcdef" for char in value))


def _valid_work_item_id(value) -> bool:
    return (isinstance(value, str) and len(value) == 35 and value.startswith("wi_")
            and all(char in "0123456789abcdef" for char in value[3:]))


def _shown_message_rows(queues, operator_messages):
    """Top-level and embedded messages the queue sections actually display."""
    for row in queues:
        messages = row.get("messages") if isinstance(row, dict) else None
        if not isinstance(messages, list):
            continue
        for message in messages:
            if not isinstance(message, dict):
                continue
            yield message
            refers = message.get("refers")
            if isinstance(refers, list):
                yield from (entry for entry in refers if isinstance(entry, dict))
    for row in operator_messages:
        messages = row.get("messages") if isinstance(row, dict) else None
        if isinstance(messages, list):
            yield from (message for message in messages if isinstance(message, dict))


def _decorate_message(message, handling):
    result = dict(message)
    message_id = result.get("id")
    if _valid_message_id(message_id):
        result["handling"] = handling[message_id]
    refers = result.get("refers")
    if isinstance(refers, list):
        result["refers"] = [_decorate_message(entry, handling) if isinstance(entry, dict) else entry
                             for entry in refers]
    return result


def _decorate_message_rows(rows, handling):
    decorated = []
    for row in rows:
        if not isinstance(row, dict):
            decorated.append(row)
            continue
        result = dict(row)
        messages = row.get("messages")
        if isinstance(messages, list):
            result["messages"] = [_decorate_message(message, handling)
                                   if isinstance(message, dict) else message for message in messages]
        decorated.append(result)
    return decorated


def _message_opening_projection(context):
    """Attach prior-handling facts to every message shown by a queues opening."""
    from . import queue_facts

    queues = list(getattr(context, "queues", []) or [])
    operator_messages = _operator_messages_projection(context)
    messages = list(_shown_message_rows(queues, operator_messages))
    ids = list(dict.fromkeys(message["id"] for message in messages
                             if _valid_message_id(message.get("id"))))
    if not ids:
        return queues, operator_messages
    reply_ids = list(dict.fromkeys(message["id"] for message in messages
                                   if _valid_message_id(message.get("id"))
                                   and message.get("body_omitted") != "unreadable"))

    try:
        replies = queue_facts.latest_replies(context.project, context.role.name, reply_ids)
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
            RecursionError, AttributeError):
        replies = None
    try:
        work = context.config.deployment.message_origin_facts(context, ids)
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
            RecursionError, AttributeError):
        work = None

    handling = {}
    for message_id in ids:
        if replies is None or message_id not in reply_ids or message_id not in replies:
            reply = {"unavailable": True}
        else:
            row = replies[message_id]
            if row is None or (isinstance(row, str) and _valid_message_id(row)):
                reply = row
            elif row == {"unavailable": True}:
                reply = row
            else:
                reply = {"unavailable": True}

        work_item = {"unavailable": True}
        work_count = None
        if isinstance(work, dict) and message_id in work:
            row = work[message_id]
            if (isinstance(row, dict) and type(row.get("total")) is int
                    and row["total"] >= 0):
                latest = row.get("latest")
                if latest is None and row["total"] == 0:
                    work_item, work_count = None, 0
                elif (isinstance(latest, dict) and _valid_work_item_id(latest.get("id"))
                      and latest.get("status") in {"open", "doing", "blocked", "done", "dropped"}
                      and row["total"] > 0):
                    work_item = {"id": latest["id"], "status": latest["status"]}
                    work_count = row["total"]
        handling[message_id] = {"latest_reply": reply, "work_item": work_item,
                                "work_items": work_count}

    return (_decorate_message_rows(queues, handling),
            _decorate_message_rows(operator_messages, handling))


def _wait_delivery(context: Context) -> dict:
    """Identify only sources with frozen deliveries in this opening."""
    sources = [source for source, entries in context.wait_manifests.items() if entries]
    return {"wait_delivery": {"sources": sources, "trust": "external-untrusted"}} if sources else {}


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


def _grant_session(saved, generation, key):
    if (not isinstance(saved, dict) or saved.get("generation") != generation
            or not isinstance(saved.get("id"), str) or not saved["id"]):
        return None
    return digest(canonical({"id": saved["id"], "created_at": saved.get("created_at"),
                             "generation": generation, "key": key}))


def session_grant_evidence(context: Context, directory) -> dict | None:
    """Tail-only evidence, bound to an observed persistent driver selection.

    No provider identifier is projected. Unknown selection, selector fallback,
    failed dispatch, or unreadable session data supplies no transition evidence.
    This record is replaced with the existing prompt cursor after settlement.
    """
    try:
        from .engine_config import read_session
        attempt = context._dispatch_evidence["attempts"][-1]
        session = attempt["session"]
        if (attempt["status"] != "returned" or session["unknown_reason"] is not None
                or session["key"] != directory.name):
            return None
        identity = _grant_session(read_session(directory / "session.json"), session["generation"], directory.name)
        if identity is not None:
            return {"session": identity, **attempt["broker_grant"]}
    except (AttributeError, ConfigError, KeyError, IndexError, OSError, TypeError, ValueError):
        pass
    return None


def _prior_grant(last, saved, directory, deployment):
    """Bind the schema-checked prompt cursor to one observed session generation."""
    try:
        if not last:
            return None
        identity = _grant_session(saved, last["generation"], directory.name)
        prior = last["broker_grant"]
        available = operation_names(deployment)
        tools, bound, wrapped = prior["tools"], prior["bound"], prior["wrap_up"]
        if (identity is None or set(prior) != {"session", "tools", "bound", "wrap_up"}
                or prior["session"] != identity or type(wrapped) is not bool
                or bound is not None and bound not in ("drain", "deadline", "requests", "tools")
                or wrapped and bound is None
                or not isinstance(tools, list) or len(tools) > len(available)
                or any(not isinstance(tool, str) or not tool.startswith("mizu_")
                       or tool.removeprefix("mizu_") not in available for tool in tools)
                or len(set(tools)) != len(tools)):
            return None
        return prior
    except (AttributeError, ConfigError, KeyError, OSError, TypeError, ValueError):
        return None


def session_grant_transition(context: Context, prior, current) -> dict:
    """Explain only an evidenced broker-grant change on this same session."""
    try:
        if prior is None:
            return {}
        tools, bound, wrapped = prior["tools"], prior["bound"], prior["wrap_up"]
        if (context.bound_hit is not None or context.wrap_up_attempted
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


def session_row_details(context: Context, last, grant) -> dict | None:
    """Only reuse bounded row fingerprints under the validated prior grant."""
    if grant is None:
        return None
    try:
        rows = last["row_details"]
        bounds = {key: spec[0] for key, spec in context.config.deployment.detail_pages(context.config).items()}
        bounds["check_jobs"] = check_jobs.MAX_CHECK_JOB_PROJECTION_ROWS
        if not isinstance(rows, dict) or rows.keys() != bounds.keys():
            return None
        for group, bound in bounds.items():
            page = rows[group]
            if (not isinstance(page, dict) or len(page) > bound
                    or any(not isinstance(key, str) or not 0 < len(key) <= 64
                           or not isinstance(value, str) or not DIGEST.fullmatch(value)
                           for key, value in page.items())):
                return None
        return rows
    except (AttributeError, ConfigError, KeyError, OSError, TypeError, ValueError):
        return None


def session_row_evidence(context: Context, grant) -> dict | None:
    """Replace cursor rows only after the driver proved same-session settlement."""
    rows = getattr(context, "prompt_row_fingerprints", None)
    if grant is None or not rows or not any(rows.values()):
        return None
    return rows


def _row_detail_projection(context: Context, facts: dict, prior=None) -> dict:
    """Fingerprint only rows whose previews are replaced by exact reads."""
    fingerprints = {}
    context.prompt_row_fingerprints = fingerprints

    def project(group, rows, previews, capability, **arguments):
        page = fingerprints[group]
        if (context.config.limits.session_delta_details != "elide"
                or capability not in context.role.capabilities):
            return rows
        view = context.config.deployment.opening_rows().get(group)
        projected = []
        for row in rows:
            if previews.intersection(row):
                identifier = row["id"]
                page[identifier] = digest(canonical(view(row) if view else row))
                row = {k: v for k, v in row.items() if k not in previews}
                row["details_reference"] = {"tool": "mizu_" + capability,
                                            "arguments": {**arguments, "id": identifier}}
                if prior is not None and prior[group].get(identifier) == page[identifier]:
                    row["details_unchanged"] = True
            projected.append(row)
        return projected

    payload = facts.copy()
    for name, (_, previews, capability) in context.config.deployment.detail_pages(context.config).items():
        fingerprints[name] = {}
        if name in facts:
            page = facts[name]
            payload[name] = {**page, "items": project(name, page["items"], previews, capability)}
    # Joining a shared candidate requires revalidation, not just a read grant.
    fingerprints["check_jobs"] = {}
    if "check_jobs" in facts:
        payload["check_jobs"] = project("check_jobs", facts["check_jobs"], {"command_preview", "error"},
                                        "check_job", action="result")
    return payload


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
    health = read_health(context.project, context.role.name)
    if health is None:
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
        return context.config.deployment.validate_next_step(value)
    except (Denied, OSError, ValueError, TypeError):
        return None


def _previous_state(context: Context, cursor) -> dict | None:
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
    if not cursor or cursor["note_snapshot"] != context.snapshot["id"]:
        return None
    snapshot = context.snapshot
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("summary"), str):
        return None
    prose = {}
    for field, limit in FINISH_PROSE_LIMITS.items():
        if field not in snapshot:
            continue
        value = snapshot[field]
        if not isinstance(value, str):
            return None
        prose[field] = value[:limit]
    return prose or None


def _event_sections(context, opening):
    """Decorate prompt copies only, never the frozen rows used for settlement."""
    for name, rows in (("failure_events", getattr(context, "failure_events", ())),
                       ("wait_events", opening["wait_events"])):
        if rows or name == "wait_events":
            yield name, [{**row, "ack_handle": ack_handle(context, row["ack_token"])}
                         if "ack_token" in row else row for row in rows]


def prompt_for(context: Context) -> str:
    return _render(context, _capture(context))


def prompt_delta_for(context: Context, *, grant_transition: dict | None = None,
                     prior_rows: dict | None = None) -> str:
    """Restate bounded unit facts without history for a resumed session.

    Only validated same-session evidence may identify unchanged detail rows
    or a change of broker grants. The charter stays in system instructions.
    """
    return _render(context, _capture(context), delta=True,
                   grant_transition=grant_transition, prior_rows=prior_rows)


def _capture(context, *, requester=False, cursor=None):
    """Read common facts once. A failed capture is not a rendering failure."""
    sections, fields, opening = context.config.deployment.opening_facts(context, requester=requester)
    caps = context.role.capabilities
    payload = {
        "unit": context.role.unit_opening,
        "unit_tool_surface": _prompt_tool_surface(context),
        "goal_digest": context.goal_digest,
        "admission": context.admission,
        "continuation_step": _continuation_step(context),
        "published_snapshot": _published_snapshot(context),
    }
    if source := getattr(context, "continuation_source_snapshot", None):
        payload["continuation_source_snapshot"] = source
    if "previous_state" in sections:
        payload["previous_state"] = _previous_state(context, cursor)
    payload.update(workspace="/workspace", workspace_mode=context.role.workspace)
    if "queues" in sections:
        queues, operator_messages = _message_opening_projection(context)
        payload.update(queues=queues, operator_messages=operator_messages)
    for name in context.config.deployment.opening_rows():
        if name in sections:
            payload[name] = opening[name]
    payload.update(_event_sections(context, opening))
    payload.update(_wait_delivery(context))
    if "check_jobs" in sections:
        payload.update(check_jobs.prompt_projection(context))
    if "acceptance" in sections:
        payload["acceptance_commands"] = list(context.project.verify) if "verify" in caps else []
    if "research" in sections:
        payload["research_state"] = _prompt_research_state(context)
    payload["capture_limit"] = _prompt_capture_limit(context)
    payload.update(fields)
    if "report" in sections:
        payload["previous_report"] = _previous_report(context.project) if "report" in caps else None
    return payload, {"run": _prompt_run_identity(context), **_prompt_clock(context)}


def _render(context, captured, *, delta=False, grant_transition=None, prior_rows=None):
    """Render a copy so a full fallback drops all delta-only claims."""
    facts, tail = captured
    payload = _row_detail_projection(context, facts, prior_rows)
    payload.update(grant_transition or {})
    if delta:
        payload["snapshot_delta"] = {key: context.snapshot[key] for key in ("id", "code_digest")}
    else:
        history = context.project.snapshots.history(context.snapshot["id"], context.config.limits.prompt_snapshots)
        payload["recent_snapshots"] = [
            {key: row[key] for key in ("id", "created_at", "outcome", "code_digest")} for row in history]
    payload.update(tail)
    return json.dumps(payload, ensure_ascii=False)


def fitted_opening(context, driver, directory, decoded, prompt):
    """Reduce fitted JSON in place, keeping each delivery and its credit together."""
    from . import opening_delta
    deliveries = context.config.deployment.check_deliveries(context.project, context.role.name, decoded)
    results = [job['id'] for job in decoded.get('check_jobs', [])
               if job.get('status') in check_jobs.TERMINAL_WAKE_STATUSES]
    pinned = set(deliveries)
    if results:
        pinned.add('check_jobs')
    display, index, sizes = opening_delta.project(
        context, driver, directory, decoded, prompt, pinned=pinned, row_views=context.config.deployment.opening_rows())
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
    rotates a persistent session, but only when deployment policy permits.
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
        return _render(context, _capture(context, requester=True)), "full", key, rotation, directory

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
    recovery_due = context.config.deployment.no_progress_recovery_due(baseline, context.config, context.role.name)
    recovery_reason = (
        f"no-progress units {progress['no_progress_count']} "
        f">={context.config.limits.no_progress_recovery_after}") if recovery_due else None
    rotation_reason = None
    try:
        rules = context.config.reaction_rules
        if rules:
            health = read_health(context.project, context.role.name)
            if isinstance(health, dict):
                facts = outcome_facts(health)
                # Keep each selection tied to its declaration for the audit
                # reason. The first matching rotation rule decides, even when
                # deployment policy refuses this dispatch's rotation.
                for rule in rules:
                    if reaction_rules.select(facts, (rule,)) != [{"kind": "rotate"}]:
                        continue
                    if context.config.deployment.rotation_allowed(context.project, context.role):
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

    try:
        last = read_prompt_state(session_dir)
        if last and last["generation"] != saved["generation"]:
            last = None
    except (ConfigError, Denied, LimitExceeded, OSError, TypeError, ValueError):
        last = None
    captured = _capture(context, requester=True, cursor=last)
    try:
        grant = _prior_grant(last, saved, session_dir, context.config.deployment)
        prior_rows = session_row_details(context, last, grant)
        transition = session_grant_transition(context, grant, captured[0]["unit_tool_surface"]["tools"])
        prompt = _render(context, captured, delta=True, grant_transition=transition, prior_rows=prior_rows)
        if grant is not None:
            context.opening_baseline = last.get("opening")
        return prompt, "delta", key, None, session_dir
    except Exception:
        return _render(context, captured), "full", key, None, session_dir
