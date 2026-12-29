"""Managed pi-durable driver: distinct engine with persisted turns/tasks.

Runs one admitted durable submission per call through the pinned
pi-durable Harness over file-backed SQLite (adapters/pi-durable). The
launcher speaks a one-shot protocol: effective file in, a single JSON
result document on stdout, no RPC or event stream. This preserves every
Pi authority boundary (sandbox, admission/budget accounting,
cancellation, single-writer, verification/publication) while durable
commits add idempotent recovery around it. Resume binds to valid
current authority; persisted state never revives obsolete grants or
bypasses pause/stop. Interrupted side effects are marked unknown,
never blindly repeated.
"""
from __future__ import annotations

from contextlib import contextmanager
import json
import time
from pathlib import Path

from . import pi as _pi
from .bridge import Bridge
from .config import system_context_text
from .drivers import EVENT_RECORD_BYTES, require_pi_admission
from .engine_config import (adapter_digest, effective, pi_session_tokens,
                             save_session, session_generation, session_record,
                             validate_compaction_summary_instructions)
from .errors import (Cancelled, ConfigError, DeadlineWrapUp, DrainYieldExceeded,
                     DurableRecoveryRefused, LimitExceeded, ModelFailure, ProtocolError,
                     RequestYieldExceeded, RunDeadlineExceeded)
from .fs import atomic_write, canonical, digest, mkdir, prepare_sqlite_path, write_json
from .pi_durable_store import (BACKENDS, RESUME_MODES, complete_run, complete_turn,
                               begin_run, check_grant, grant_digest, last_prompt, latest_opening,
                               open_store, project_context, prune, prune_generations,
                               record_turn, run_status, store_path_for)
from .process import environment, run, stop_note
from .protocol import tool_definitions

ROOT = Path(__file__).resolve().parents[2]
ENGINE = "pi-durable"
#: Single bounded result document from the one-shot launcher.
RESULT_BYTES = 1024 * 1024
#: Selectors allow 64 rules of 64 candidates; ordinals count fallback advances.
MAX_ATTEMPT_ORDINAL = 64 * 64


#: Compaction token bound (matches limits.session_max_tokens ceiling).
#: Pi cannot adopt a moved cut. Speculation is opt-in; reserve and recent
#: retain engine defaults. Disabling automatic compaction is not exposed.
COMPACTION_TOKEN_MAX = 1073741824
#: Profile-option to Harness-policy field names for the live-context bound.
COMPACTION_FIELDS = {
    "durable_compaction_reserve_tokens": "reserveTokens",
    "durable_compaction_keep_recent_tokens": "keepRecentTokens",
    "durable_compaction_background_tokens": "backgroundTokens",
}


def _stop_detail(result) -> str:
    """The host stop fault recorded beside a decided transport outcome.

    Every refusal the driver raises from a decided outcome carries it, so
    one host condition is never hidden by the reason that interrupted the
    run. It is empty for a run whose stop was clean, so a refusal can name
    the fault without changing the detail it reports for any other reason.
    The survivors are read tolerantly: the driver accepts any result-shaped
    object.
    """
    note = stop_note(result) if getattr(result, "survivors", ()) else ""
    return f" ({note})" if note else ""


def durable_options(settings: dict) -> dict:
    """Explicit durable policy with documented defaults (no silent fallback)."""
    options = dict(settings.get("options", {}))
    backend = options.get("durable_backend", "sqlite")
    if backend not in BACKENDS:
        raise ConfigError("Unknown durable backend (supported: sqlite)")
    resume = options.get("durable_resume", "compatible")
    if resume not in RESUME_MODES:
        raise ConfigError("durable_resume must be compatible or fresh")
    retention = options.get("durable_retention_days", None)
    if retention is not None and (type(retention) is not int or not 0 <= retention <= 3650):
        raise ConfigError("durable_retention_days must be an integer in [0, 3650]")
    if "durable_max_turns" in options:
        raise ConfigError("durable_max_turns was removed; requests_per_run is the single per-unit spend bound")
    compaction = {"backgroundTokens": 0}
    for option_key, policy_key in COMPACTION_FIELDS.items():
        if option_key not in options:
            continue
        value = options[option_key]
        if type(value) is not int or not 0 <= value <= COMPACTION_TOKEN_MAX:
            raise ConfigError(f"{option_key} must be an integer in [0, 1073741824]")
        compaction[policy_key] = value
    summary_instructions = options.get("compaction_summary_instructions", None)
    if "compaction_summary_instructions" in options:
        validate_compaction_summary_instructions(summary_instructions)
    return {"backend": backend, "resume": resume, "retention_days": retention,
            "compaction": compaction,
            "summary_instructions": summary_instructions}


def durable_resources(settings: dict) -> list[dict]:
    """Reviewed local resources the durable engine loads: extensions only.

    The launcher loads each entry as a durable extension module after
    re-verifying its bytes against the declared digest; every other resource
    kind (skills, prompts, themes, provider plugins) belongs to the Pi
    resource loader this engine does not run, so it stays refused.
    """
    resources = settings.get("resources") or []
    if any(item.get("kind") != "extension" for item in resources):
        raise ConfigError("Resource kinds are unsupported on pi-durable")
    return [{"kind": item["kind"], "path": item["path"], "sha256": item["sha256"]}
            for item in resources]


def durable_auth_path(config) -> Path:
    """Pi login store read by the durable launcher (same source as pi).

    Schema: ``config.agent_dir("pi-durable")/auth.json`` (operator-owned
    engine directory, like the pi engine's own ``auth.json``). Pi's own
    model runtime opens the shared store file-backed and persists OAuth
    refreshes under Pi's cross-process lock, so a rotating refresh is
    never spent without write-back (observed 2026-10-11 ``invalid_grant``
    from the prior read-only seed). Bounds:
    path only, never content: credentials stay out of evidence and content
    hashes. Trust: operator-owned login state, read host-side by the
    controller, never mounted into command containers. Failure: the
    launcher treats a missing file as env-only auth (reads resolve
    absent without creating it) and refuses a malformed store loudly.
    """
    agent_dir = config.agent_dir(ENGINE)
    mkdir(agent_dir)
    return agent_dir / "auth.json"


def durable_models_path(config) -> Path:
    """Operator-defined model catalog read by the durable launcher.

    Schema: ``config.agent_dir("pi-durable")/models.json`` (the same
    engine directory the pi engine reads, so one file defines a model for
    both engines). Bounds: path only, never content: the catalog names
    providers, endpoints and prices, and the model file stays out of
    evidence and content hashes. Trust: operator-owned engine state, read
    host-side by the controller. Failure: a missing file leaves the
    bundled catalog in force; a malformed file refuses loudly.
    """
    agent_dir = config.agent_dir(ENGINE)
    mkdir(agent_dir)
    return agent_dir / "models.json"


#: Options bound into the durable resume grant. Reasoning effort is
#: excluded: like the session-identity live keys in
#: CONVERSATION_LIVE_OPTIONS, it is applied per turn to the ongoing
#: conversation, so an effort-only retune resumes instead of refusing.
#: Every other listed option still binds; unlisted keys stay out.
GRANT_BOUND_OPTIONS = frozenset((
    "cacheRetention",
    "durable_backend",
    "durable_resume",
    "durable_retention_days",
    "durable_compaction_reserve_tokens",
    "durable_compaction_keep_recent_tokens",
    "durable_compaction_background_tokens",
    "compaction_summary_instructions",
))


def grant_for(settings: dict, role, model: dict, goal: str) -> str:
    # Bind the exact pinned charter with policy in both resume authority and
    # current-turn grants, without re-keying the live durable conversation.
    policy = system_context_text(role, goal)
    options_digest = digest(canonical({k: v for k, v in settings.get("options", {}).items()
                                       if k in GRANT_BOUND_OPTIONS}))
    return grant_digest(policy_text=policy, capabilities=tuple(role.capabilities),
                        model=model, adapter_digest_value=adapter_digest(ENGINE),
                        options_digest=options_digest)


def _session_key(base, generation):
    return f"{base}-g{generation}" if generation else base


class PiDurableDriver:
    requires_sandbox = True
    #: Local hard prompt cap: one bounded engine record (EVENT_RECORD_BYTES).
    PROMPT_LIMIT_BYTES = EVENT_RECORD_BYTES

    def __init__(self, config):
        self.config = config

    def opening_history(self, context, directory):
        """Opaque identity of the latest intact opening in this rotation."""
        key = _session_key(directory.name, session_generation(directory))
        return latest_opening(self.config.data, context.project.name, context.role.name, key)

    def preflight_prompt(self, prompt: str) -> bytes:
        """Refuse an invalid prompt before any opening handoff credit."""
        prompt_bytes = prompt.encode("utf-8")
        if not prompt_bytes:
            raise ConfigError("Durable prompt must be nonempty")
        if len(prompt_bytes) > self.PROMPT_LIMIT_BYTES:
            raise ConfigError("Durable prompt exceeds the bounded record")
        return prompt_bytes

    def argv(self, role, run_dir: Path, profile: str, goal_digest: str) -> list[str]:
        return [*self.config.command(ENGINE), str(ROOT / "adapters/pi-durable/launcher.mjs"),
                str(run_dir / "pi-durable-effective.json")]

    def execute(self, context, prompt: str, *, profile: str | None = None) -> dict:
        prompt_bytes = self.preflight_prompt(prompt)
        context.begin_driver('pi-durable', 'model_request')
        profile = profile or context.role.profile
        authority = getattr(context, "turn_authority_role", None) or context.role
        settings = effective(self.config, authority, profile)
        if settings.get("engine") != ENGINE:
            raise ConfigError("pi-durable driver requires a pi-durable profile")
        policy = durable_options(settings)
        # Capability/extension incompatibility is explicit: durable refuses
        # native host tools that bypass the bridge (same floor as Pi), and
        # the durable launcher owns no MCP surface to grant. Reviewed local
        # extension resources are its only extension kind (durable_resources).
        for tool in context.role.engine_tools:
            if tool in ("bash", "powershell", "edit", "write", "read", "Bash", "Read", "Edit",
                        "Write", "NotebookEdit", "Computer", "Glob", "Grep"):
                raise ConfigError("Native host tools bypass the OCI bridge; grant mizu operations instead")
        if settings.get("mcp_servers"):
            raise ConfigError("MCP servers are unsupported on pi-durable")
        durable_resources(settings)
        run_key = context.run_dir.name
        attempt_ordinal = getattr(context, "attempt_ordinal", 0)
        if type(attempt_ordinal) is not int or not 0 <= attempt_ordinal <= MAX_ATTEMPT_ORDINAL:
            raise ConfigError("Durable selector attempt ordinal is outside its bound")
        if attempt_ordinal:
            run_key = f"{run_key}-a{attempt_ordinal}"
        # The durable SQLite store (keyed by session_key) owns conversation
        # resume and supersedes native session files; the session record
        # still carries cumulative usage for rotation, like the pi engine.
        # Conversation identity: a persistent session shares one store per
        # rotation generation (the content-bound key alone at generation
        # zero, suffixed after), so rotation starts a fresh conversation;
        # every other run gets a distinct key that is stable across retries
        # of the same run, so two runs never meet in one store while crash
        # recovery still resumes the active run.
        path, saved = session_record(context, profile, settings)
        base_key = ""
        generation = 0
        if settings.get("session") == "persistent" and not context.ephemeral:
            base_key = path.parent.name
            generation = session_generation(path.parent)
            session_key = _session_key(base_key, generation)
        else:
            session_key = f"run-{context.run_dir.name}"
        project_name = getattr(getattr(context, "project", None), "name", "unknown")
        model = self.config.model(profile)
        grant = grant_for(settings, authority, model, context.goal)
        store_root = self.config.data
        if getattr(context, 'recovery_probe', False):
            store_name = (context.run_dir.relative_to(store_root) / 'durable.sqlite').as_posix()
        else:
            store_path = store_path_for(store_root, project_name, context.role.name, session_key)
            store_name = store_path.relative_to(store_root).as_posix()
        store_path = prepare_sqlite_path(store_root, store_name)
        pruned_generations = []
        if generation and not store_path.exists():
            # First dispatch after rotation: retire the abandoned
            # generation stores so the previous conversation is gone,
            # not lingering beside the fresh one.
            pruned_generations = prune_generations(
                self.config.data, project=project_name, role=context.role.name,
                base_key=base_key, generation=generation)
        conn = open_store(store_root, store_name)
        seq = None
        # Permission is host-only and process-local. Persisted rows alone never
        # authorize a new turn, including in fresh mode. Selector ordinals still
        # identify candidates; turn request ids identify submissions within one.
        identity = (run_key, str(store_path), grant)
        continuing = (getattr(context, "turn_continuation", False)
                      and getattr(context, "_durable_dispatch", None) == identity)
        context.turn_continuation = False  # Consume the host's one-dispatch permission.
        try:
            if policy["resume"] == "fresh" and not continuing and run_status(conn, run_key) is not None:
                raise DurableRecoveryRefused("Durable resume mode is fresh; retry with a new run")
            started_record = begin_run(conn, run_key=run_key, session_key=session_key,
                                       project=project_name, role=context.role.name, grant=grant)
            if (started_record.get("resumed") and started_record.get("status") == "completed"
                    and not continuing):
                # Only a persisted host seal makes completed replay useful:
                # a clean unsealed return needs the explicit in-process
                # continuation, never another futile terminal response.
                result = started_record.get("result")
                if not isinstance(result, dict):
                    raise ConfigError("Durable completed run lacks a replayable host finish")
                if result.get("sealed") is not True or not isinstance(result.get("finish"), dict):
                    if result.get("sealed") is False:
                        raise ConfigError("Durable completed unsealed run requires in-process continuation")
                    raise ConfigError("Durable completed run lacks a replayable host finish")
                result = dict(result)
                result["durable"] = {"resumed": True, "duplicate": True,
                                     "projection": project_context(conn, run_key)}
                context.finished = dict(result.pop("finish"))
                return result
            if started_record.get("resumed"):
                check_grant(conn, run_key, grant)
            last = last_prompt(conn, run_key)
            payload = {"bytes": len(prompt_bytes), "prompt_digest": digest(prompt_bytes),
                       "turn_grant": grant_for(settings, context.role, model, context.goal)}
            if continuing:
                if (not started_record["resumed"] or last is None
                        or last["payload"].get("request_id") != context._durable_request_id):
                    raise ConfigError("Durable continuation lacks its previous submission")
                if (started_record.get("result") or {}).get("sealed"):
                    raise ConfigError("Durable continuation refused after seal")
                seq = last["seq"] + 1
            elif last is not None:
                # Recover the *same* interrupted submission, never manufacture
                # a new id for uncertain effects. The Harness's replay-unsafe
                # tools retain unknown completion rather than executing again.
                if (last["state"] not in ("started", "unknown")
                        or not last["payload"].get("request_id")
                        or any(last["payload"].get(k) != v for k, v in payload.items())):
                    raise DurableRecoveryRefused("Durable recovery refused: prompt or turn grant differs, or turn settled")
                seq = last["seq"]
                payload = last["payload"]
            else:
                seq = 1
            request_id = run_key if seq == 1 else f"{run_key}-t{seq}"
            if "request_id" in payload and payload["request_id"] != request_id:
                raise DurableRecoveryRefused("Durable recovery refused: submission identity differs")
            payload["request_id"] = request_id
            reaped = None
            if policy["retention_days"]:
                reaped = prune(conn, retention_days=policy["retention_days"], current_run=run_key, dry_run=False)
            if context.cancelled():
                complete_run(conn, run_key, {"cancelled": True}, status="cancelled")
                context.check_deadlines()
                raise Cancelled("Run cancelled before durable dispatch")
            record_turn(conn, run_key, seq, "prompt", payload)
            context._durable_dispatch = identity
            context._durable_request_id = request_id
            # No turn bound: every provider request inside the submission
            # passes _budget admission, so requests_per_run alone bounds the
            # unit and a refusal returns as request_bound below.
            dispatch_attempt = context.execution_attempt
            outcome = self._run_once(context, settings, model, prompt, profile, run_key, store_path)
            turn = {"engine": ENGINE}
            head = outcome.pop("opening_head", None)
            if (type(head) is int and 0 <= head < 2 ** 53 and seq == 1 and base_key
                    and not started_record.get("resumed") and context.finished is not None):
                opening = digest(canonical([session_key, request_id, payload["prompt_digest"], head]))
                turn["opening_identity"] = outcome["opening_identity"] = opening
            complete_turn(conn, run_key, seq, turn)
            if settings["session"] == "persistent" and not context.ephemeral:
                attempt = context.durable_attempt_evidence.get(dispatch_attempt, {})
                save_session(path, f"pi-durable:{session_key}",
                             {"tokens": pi_session_tokens(saved, attempt.get("usage", ()))})
            # A clean unsealed return is terminal, even when no follow-up is
            # allowed. Only explicit in-process host permission may reopen it.
            run_result = {"engine": outcome.get("engine"), "requests": outcome.get("requests"),
                          "sealed": context.finished is not None}
            if context.finished is not None:
                run_result["finish"] = context.finished
            complete_run(conn, run_key, run_result, status="completed")
            outcome["durable"] = {"resumed": bool(started_record.get("resumed")), "duplicate": False,
                                  "store": str(store_path), "projection": project_context(conn, run_key),
                                  "grant": grant, "reaped": reaped,
                                  "pruned_generations": pruned_generations}
            return outcome
        except (Cancelled, ProtocolError, ModelFailure, ConfigError, LimitExceeded):
            try:
                if seq is not None and run_status(conn, run_key) == "active":
                    # Uncertain side-effect completion: mark unknown, never assume.
                    try:
                        complete_turn(conn, run_key, seq,
                                      {"uncertain": True}, state="unknown")
                    except Exception:
                        pass
                    try:
                        complete_run(conn, run_key, {"interrupted": True}, status="interrupted")
                    except Exception:
                        pass
            except Exception:
                pass
            raise
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def _run_once(self, context, settings, model, prompt, profile, run_key, store_path) -> dict:
        # One admitted durable submission: effective file in, one bounded
        # JSON result document out. The bridge stays open for the whole
        # submission; each provider admission has its own absolute deadline.
        # Spend is bounded only by request admission, never a turn cap.
        policy = system_context_text(context.role, context.goal)
        atomic_write(context.run_dir / "system.md", policy.encode())
        cwd = context.run_dir / "controller"
        mkdir(cwd)
        options = dict(settings.get("options", {}))
        policy_options = durable_options(settings)
        tools = tool_definitions(context.role.capabilities, role=context.role, config=self.config)
        effective_config = {
            "provider": model["provider"], "model": model["model"],
            "instructions": policy,
            "observeOpening": settings.get("session") == "persistent" and not context.ephemeral,
            "tools": tools,
            "cwd": str(cwd), "store": str(store_path),
            "requestId": getattr(context, "_durable_request_id", run_key), "prompt": prompt,
            "authPath": str(durable_auth_path(self.config)),
            "modelsPath": str(durable_models_path(self.config)),
        }
        resources = durable_resources(settings)
        if resources:
            effective_config["resources"] = resources
        effective_config["compaction"] = policy_options["compaction"]
        if policy_options.get("summary_instructions") is not None:
            effective_config["compactionSummaryInstructions"] = policy_options["summary_instructions"]
        if options.get("thinkingLevel") is not None:
            effective_config["thinkingLevel"] = options["thinkingLevel"]
        if options.get("cacheRetention") is not None:
            effective_config["cacheRetention"] = options["cacheRetention"]
        write_json(context.run_dir / "pi-durable-effective.json", effective_config)
        started = time.monotonic()
        context.model_evidence = {"profile": profile, **model, "engine": ENGINE, "requests": 0,
                                  "request_unit": "model_request", "usage": [], "usage_known": False,
                                  "usage_observations": []}
        thinking_level = options.get("thinkingLevel")
        with (_capture_usage(context, model, thinking_level),
              Bridge(context.handle, tools, timeout=self.config.limits.model_request_seconds,
                     on_close=context.cancel_operations) as bridge):
            if "input_history" in context.role.capabilities:
                from . import input_history
                input_history.capture_contexts(context, [(policy, "system"), (tools, "tools")],
                                               provenance={"engine": ENGINE})
            env = environment(extra={"MIZU_BRIDGE_CONFIG": str(bridge.config_file)})
            env.update(_pi.credentials(self.config.file.parent / "credentials.env"))
            try:
                result = run(self.argv(context.role, context.run_dir, profile, context.goal_digest),
                             timeout=context.transport_deadline,
                             maximum=RESULT_BYTES, cwd=cwd, env=env, cancel=context.host_cancelled,
                             channels=context._driver_channels if context.delegated_child else None)
            finally:
                # Provider errors must reach their own result path before drain
                # polling can choose a bounded transition.
                context.request_failure_pending = False
            # Classify known transport timeouts/cancellation by their source.
            # A normal error result is not a deadline merely because its parse
            # or local cleanup finishes after the wall.
            if result.reason in ("timeout", "cancelled"):
                try:
                    context.check_deadlines()
                except (Cancelled, LimitExceeded) as exc:
                    # The host's own bound is the accurate cause, but
                    # the run recorded a stop fault beside it: a pipe
                    # thread that outlived the stop bound is why the
                    # run's output could not be trusted, and a bare
                    # bound would hide it. The refusal keeps its kind,
                    # so the recorded bound does not change.
                    raise type(exc)(str(exc) + _stop_detail(result)) from exc
            # Every refusal raised from a decided transport outcome names
            # the host stop fault the run recorded beside it: a pipe thread
            # that outlived the stop bound is why the run's own output could
            # not be trusted, and the reason alone hides it.
            if context.host_cancelled() or result.reason == "cancelled":
                raise Cancelled("Durable run cancelled" + _stop_detail(result))
            if result.reason == "timeout":
                raise LimitExceeded("Durable run exceeded its deadline"
                                    + _stop_detail(result))
            if result.reason == "output_limit":
                raise ProtocolError("Durable result exceeded its bound"
                                    + _stop_detail(result))
            if result.reason == "input_error" or result.reason == "output_error":
                raise ProtocolError(f"Durable transport failed: {result.reason}"
                                    + _stop_detail(result))
            if getattr(result, 'survivors', ()):
                # A pipe thread that outlived the stop bound leaves the
                # run's output possibly incomplete, so it is never parsed as
                # a successful result; the reason the run decided is kept
                # beside it. The survivors are read tolerantly: the driver
                # accepts any result-shaped object.
                raise ProtocolError(f"Durable transport failed: {result.reason}"
                                    + _stop_detail(result))
            if result.exit_code != 0:
                tail = (result.stderr or result.stdout or "").strip()[-2000:]
                raise ModelFailure("pi-durable", kind="launcher", message=tail or "launcher failed")
            try:
                reported = json.loads(result.stdout.strip())
            except (ValueError, UnicodeError) as exc:
                raise ProtocolError("Durable launcher returned an invalid result") from exc
            interpret_result(reported, context, model, thinking_level)
            context.check_deadlines()
            if getattr(context, 'recovery_probe', False):
                context.model_evidence['settled'] = True
            return {**context.model_evidence, "opening_head": reported.get("openingHead"),
                    "seconds": round(time.monotonic() - started, 3)}


@contextmanager
def _capture_usage(context, model, thinking_level):
    """Keep host reports after bridge teardown if no valid settlement arrived."""
    try:
        yield
    finally:
        if context.execution_attempt not in context.durable_attempt_evidence:
            _record_launcher_evidence({}, context, model, thinking_level)


def _record_launcher_evidence(reported, context, model, thinking_level) -> None:
    """Record this dispatch's host-preferred evidence in the run total.

    Schema: each execution attempt contributes its host per-request usage,
    when present, otherwise its launcher per-dispatch delta (not session totals). Attempt-keyed replacement
    prevents a retry from counting the same usage or requests twice. Raw
    provider shapes are retained. Bounds: evidence stays local. Failure:
    never invents token usage.
    """
    attempt = context.execution_attempt
    with context.mutex:
        items = sorted((key, value) for key, value in context.runtime_usage.items() if key[0] == attempt)
        admitted = sum(dispatch == attempt for dispatch, _ in context.request_sequences)
        models = [context.runtime_models.get(key, {}) for key, _ in items]
    if items:
        usage = [value for _, value in items]
        observations = [{"usage": value, "provider": identity.get("provider"), "model": identity.get("model")}
                        for value, identity in zip(usage, models)]
        observed_models = [identity for identity in models if identity] or [{**model, "thinkingLevel": thinking_level}]
        usage_known = len(usage) == admitted
    else:
        # One launcher delta can cover multiple provider requests.
        delta = reported.get("usage")
        usage = [dict(delta)] if admitted and isinstance(delta, dict) else []
        observed_models = [{**model, "thinkingLevel": thinking_level}] if usage else []
        observations = [{"usage": usage[0], **model}] if usage else []
        count = reported.get("requests")
        usage_known = bool(usage) and type(count) is int and count == admitted
    attempts = context.durable_attempt_evidence
    attempts[attempt] = {"requests": admitted, "usage": usage,
                         "usage_known": usage_known, "observed_models": observed_models,
                         "usage_observations": observations}

    ordered = [attempts[index] for index in sorted(attempts)]
    total_requests = sum(item["requests"] for item in ordered)
    all_usage = [entry for item in ordered for entry in item["usage"]]
    known = bool(all_usage) and all(item["usage_known"] for item in ordered if item["requests"] or item["usage"])
    all_models = [entry for item in ordered for entry in item["observed_models"]]
    all_observations = [entry for item in ordered for entry in item["usage_observations"]]
    context.model_evidence.update(requests=total_requests, usage=all_usage,
                                  usage_known=known, observed_models=all_models,
                                  usage_observations=all_observations)


def interpret_result(reported, context, model, thinking_level) -> None:
    """Validate the launcher result document and record usage evidence.

    Schema: ``reported`` is the parsed one-shot result (``durable_result``
    true, ``status`` done/unanswered/request_bound/drain). ``request_bound``
    maps to ``LimitExceeded`` so the spent budget surfaces as a bound, never a
    silent stop; ``drain`` names the drain bound, so a drained unit is bounded
    as a drain rather than as request-budget exhaustion; only the known terminal ``unanswered`` status maps to
    ``ModelFailure``, while unknown statuses are ``ProtocolError``. A done
    a normal ``done`` result may lack the host seal; Engine._execute applies
    the configured bounded follow-up. A reported finish still must match the
    host seal, and at least one request must have been admitted. Launcher/runtime requests and
    usage are recorded before raising on ``request_bound`` or terminal
    ``unanswered`` so failed submissions keep their accounting. Bounds:
    usage counters pass
    through as-is; evidence stays local. Failure: ``ProtocolError``,
    ``ModelFailure`` or ``LimitExceeded``.
    """
    if not isinstance(reported, dict) or reported.get("durable_result") is not True:
        raise ProtocolError("Durable launcher returned an invalid result")
    if reported.get("status") in ("request_bound", "drain"):
        _record_launcher_evidence(reported, context, model, thinking_level)
        # The launcher names the bound it was given: a reported drain is the
        # drain bound, never the request budget.
        context.bound_hit = "drain" if reported.get("status") == "drain" else (
            context.bound_hit or "requests")
        requests_used, requests_limit = context._wrap_up_request_used_limit()
        if context.bound_hit == "requests" and getattr(context, "request_admission_refused", False):
            if not context.wrap_up_attempted:
                raise DeadlineWrapUp(context._bound_message())
            if getattr(context, "request_bound_exhausted", False):
                raise RequestYieldExceeded("Request wrap-up allowance exhausted")
        if context.bound_hit == "drain":
            if not context.wrap_up_attempted:
                context.drain_refusal(context._bound_message())
            if requests_used >= requests_limit:
                raise DrainYieldExceeded("Drain wrap-up request allowance exhausted")
        if context.bound_hit == "deadline" and requests_used >= requests_limit:
            raise RunDeadlineExceeded("Deadline wrap-up request allowance exhausted")
        raise LimitExceeded("Per-run provider request budget exhausted")
    if reported.get("status") == "unanswered":
        _record_launcher_evidence(reported, context, model, thinking_level)
        reason = str(reported.get("reason") or "submission unanswered")
        detail = reported.get("detail")
        message = f"{reason}: {detail}" if isinstance(detail, str) and detail else reason
        raise ModelFailure("pi-durable", kind="unanswered", message=message)
    if reported.get("status") != "done":
        raise ProtocolError("Durable launcher returned an unknown settlement status")
    if type(reported.get("finish_called")) is not bool:
        raise ProtocolError("Durable launcher returned an invalid finish flag")
    require_pi_admission(context)
    if not reported.get("finish_called") and context.finished is None:
        # Only a positive normal `done` settlement reaches this branch.
        # `unanswered` remains ModelFailure above; malformed/inconsistent
        # finish reports still fail as protocol errors below.
        _record_launcher_evidence(reported, context, model, thinking_level)
        return
    if not reported.get("finish_called") or context.finished is None:
        raise ProtocolError("Durable finish report disagrees with host seal")
    _record_launcher_evidence(reported, context, model, thinking_level)
