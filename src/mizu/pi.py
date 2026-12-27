"""Managed Pi SDK driver, using the shared bounded duplex channel."""
from __future__ import annotations
import contextlib
import json
import re
import time
from pathlib import Path

from . import platform as _platform
from .bridge import Bridge
from .config import Config, Role, role_policy_parts
from .drivers import require_pi_admission
from .engine_channel import Channel
from .engine_config import effective, connected_servers, session_record, save_session, session_token_total, MAX_SESSION_TOKENS
from .errors import RequestYieldExceeded
from .errors import ConfigError, DeadlineWrapUp, ProtocolError, ModelFailure
from .fs import atomic_write, canonical, digest, mkdir, write_json
from .pi_reselection import Reselection
from .process import environment
from .protocol import tool_definitions
from .startup import RUNTIME_ENDPOINT, record_startup, startup_bound

ROOT = Path(__file__).resolve().parents[2]


# Fixed prefix; mutable authority belongs in independently replaceable sections.
BASE_SYSTEM_PROMPT = "You are an AI assistant running in Mizu."


def authority_sections(role: Role, goal: str) -> dict[str, str]:
    """Host authority for ordinary Pi, with synthetic names, never source paths.

    Policy sources use the shared UTF-8/per-file/aggregate bounds and fail
    closed. The charter is the exact caller-pinned Context.goal, not a file
    discovered in the workspace. Read per dispatch; no partial fallback.
    """
    return {**{f"mizu_authority_policy_{i}": text
               for i, text in enumerate(role_policy_parts(role))},
            "mizu_authority_charter": goal}


#: Value of the engine's working-directory system section. Commands run in the
#: sandbox where this is the workspace mount; the controller directory that
#: really is the engine's cwd is per-run host state the model never uses, and
#: its path would put the run id ahead of every standing instruction.
PROMPT_CWD = "/workspace"


def cache_key(project: str, role: str, profile: str, model: dict) -> str:
    """Provider prompt-cache routing key, stable per (project, role, profile, model).

    Schema: 32 lowercase hex characters (a digest, so no names leave the
    host and the value is a valid Pi session id). Bounds: fixed length. Trust:
    local identifiers only. Units of one role share a standing prefix, so
    they share the key; the provider still matches by prefix content, so a
    changed policy or tool list only misses its own cache. Failure: none.
    """
    return digest(canonical({"project": project, "role": role, "profile": profile,
                             "provider": model["provider"], "model": model["model"]}))[:32]


def request_prefix(effective_config: dict, tools: list) -> str:
    """Model-visible prefix up to the unit prompt, in the engine's request order.

    Order: tool definitions, then the system prompt (preamble, working
    directory, host authority sections: role policy parts and charter). Every
    element is configuration or policy bytes, never per-unit data; the unit
    prompt (run id, clock, inventories) follows it as the first user message.
    """
    sections = "".join(f"\n<{name}>\n{text}\n</{name}>" for name, text in effective_config["authority_sections"])
    return (json.dumps(tools, sort_keys=True, ensure_ascii=False) + "\n" + effective_config["systemPrompt"]
            + f"\n<cwd>\n{effective_config['promptCwd']}\n</cwd>" + sections)


def authority_projection(sections: dict[str, str]) -> str:
    """Auditable host-owned prompt projection (Pi adds its own SDK sections)."""
    return BASE_SYSTEM_PROMPT + "\n\n" + "\n\n".join(
        f"<{name}>\n{text}\n</{name}>" for name, text in sections.items())


#: SDK events after which a queued steer can reach the next model turn.
CHECK_STEER_BOUNDARIES = frozenset(('agent_start', 'turn_start', 'message_start',
                                    'message_end', 'tool_execution_start',
                                    'tool_execution_end', 'turn_end'))


class CheckSteer:
    """Present newly terminal check results inside one running Pi unit.

    The SDK queues ``steer`` until the current turn finishes its tool calls,
    before the next model request. Only the Pi channel offers this transport;
    this class never sleeps, polls from the model side, marks a wake delivered
    or acknowledges a result. The opening prompt's terminal IDs are seeded as
    seen, and every steered ID is recorded as seen before its next event.
    """

    def __init__(self, context, channel, presented=()):
        self.context, self.channel = context, channel
        self.presented = set(presented)
        self.sent = {}
        self.active = False
        from . import check_jobs
        self.cursor = check_jobs.CheckSteerCursor(
            floor=getattr(context, 'check_steer_seq', 0),
            generation=getattr(context, 'check_steer_generation', ''))

    def observe(self, event):
        kind = event.get('type')
        if not isinstance(kind, str):
            return
        if kind == 'agent_start':
            self.active = True
        elif kind in ('agent_end', 'agent_settled'):
            # A steer queued after settlement could leak into a resumed
            # session instead of this unit, so stop at the run boundary.
            self.active = False
        if (not self.active or kind not in CHECK_STEER_BOUNDARIES
                or 'check_job' not in self.context.role.capabilities):
            return
        from . import check_jobs
        if kind == 'message_end' and self.sent:
            message = event.get('message') or {}
            if isinstance(message, dict) and message.get('role') == 'user':
                content = message.get('content')
                if isinstance(content, list) and len(content) == 1 and isinstance(content[0], dict):
                    content = content[0].get('text')
                if isinstance(content, str) and content in self.sent:
                    # The channel reader and tool bridge share run state.
                    with self.context.mutex:
                        check_jobs.credit_steer(self.context, self.sent.pop(content), content)
        for job in check_jobs.steer_pending(self.context.project, self.context.role.name,
                                            self.presented, cursor=self.cursor):
            if job['id'] in self.presented:
                continue
            self.presented.add(job['id'])
            text = check_jobs.steer_message(self.context.project, job)
            self.channel.send({'id': 'steer-' + job['id'][:32], 'type': 'steer',
                               'message': text})
            self.sent[text] = job['id']
            if len(self.sent) > check_jobs.MAX_CHECK_STEER_NOTIFICATIONS:
                self.sent.pop(next(iter(self.sent)))
            # Retain the exact host-generated notice only after the real
            # handoff boundary (the channel send returned). Best-effort and
            # capability-gated; without ``input_history`` nothing is kept.
            # The stored body is the host text, never adapter-supplied text,
            # with source/job provenance and no receipt claim.
            try:
                from . import input_history
                input_history.capture_check_steer(self.context, text, job['id'], source='pi')
            except Exception:
                pass


class PiDriver:
    requires_sandbox = True

    def __init__(self, config: Config):
        self.config = config

    def argv(self, role: Role, run_dir: Path, profile: str, goal_digest: str,
             *, policy_text: str | None = None) -> list[str]:
        return [*self.config.command("pi"), str(ROOT / "adapters/pi/launcher.mjs"), str(run_dir / "pi-effective.json")]

    def execute(self, context, prompt: str, *, profile: str | None = None) -> dict:
        context.begin_driver('pi', 'model_request')
        profile = profile or context.role.profile
        settings = effective(self.config, context.role, profile)
        path, saved = session_record(context, profile, settings)
        reselection = Reselection(context)
        model = self.config.model(profile)
        sections = authority_sections(context.role, context.goal)
        atomic_write(context.run_dir / "system.md", authority_projection(sections).encode("utf-8"))
        cwd = context.run_dir / "controller"
        mkdir(cwd)
        agent_dir = self.config.agent_dir("pi")
        mkdir(agent_dir)
        effective_config = {**settings, "mcp_servers": connected_servers(context, settings),
                            "agentDir": str(agent_dir), "cwd": str(cwd), "promptCwd": PROMPT_CWD,
                            "sessionDir": str(path.parent), "resume": saved["id"] if saved else None,
                            "systemPrompt": BASE_SYSTEM_PROMPT,
                            "cacheKey": cache_key(context.project.name, context.role.name, profile, model),
                            "authority_sections": list(sections.items()),
                            **({"reselection": True} if reselection.enabled else {})}
        write_json(context.run_dir / "pi-effective.json", effective_config)
        session_file = None
        observed = []
        started = time.monotonic()
        context.model_evidence = {"profile": profile, **model, "engine": "pi", "requests": 0,
                                  "request_unit": "model_request", "usage": [], "usage_known": False,
                                  "usage_observations": []}
        tools = tool_definitions(context.role.capabilities, role=context.role, config=self.config)
        with Bridge(reselection.handle, tools,
                    timeout=self.config.limits.model_request_seconds,
                    on_close=context.cancel_operations) as bridge, contextlib.ExitStack() as cleanup:
            if "input_history" in context.role.capabilities:
                from . import input_history
                input_history.capture_context(context, request_prefix(effective_config, tools),
                                             part="request_prefix", provenance={"engine": "pi"})
            env = environment(extra={"MIZU_BRIDGE_CONFIG": str(bridge.config_file)})
            env.update(credentials(self.config.file.parent / "credentials.env"))
            bound = startup_bound(self.config, 'pi')
            spawned = time.monotonic()
            channel = Channel(context, self.argv(context.role, context.run_dir, profile, context.goal_digest), env, cwd, "pi")
            cleanup.callback(channel.close)
            steer = CheckSteer(context, channel, getattr(context, 'check_steer_seen', ()))
            try:
                # The runtime handshake uses this host's per-engine bound;
                # the timer starts before child launch and ends at its first
                # state response. Probe process-exit samples use a different
                # endpoint, and the shared record keeps the larger interval.
                # SDK emits its startup events after binding all extension handlers.
                channel.send({"id": "state", "type": "get_state"})
                while True:
                    event = channel.receive(until=spawned+bound, bound=bound)
                    if event.get("id") != "state":
                        continue
                    # Runtime startup is measured through this first state
                    # response, including refusals. Probe paths measure
                    # through process exit; the shared record keeps the
                    # larger interval.
                    record_startup(self.config, 'pi', time.monotonic() - spawned, RUNTIME_ENDPOINT)
                    if not event.get("success") or not context.hello.is_set():
                        raise ProtocolError("Pi managed SDK handshake failed")
                    actual = event.get("data", {}).get("model") or {}
                    if actual.get("id") != model["model"] or actual.get("provider") != model["provider"]:
                        raise ProtocolError("Pi selected a different model/provider")
                    session_file = event.get("data", {}).get("sessionFile")
                    if reselection.enabled:
                        reselection.bind_session(path, session_file, saved)
                    break
                channel.send({"id": "work", "type": "prompt", "message": prompt})
                while True:
                    event = channel.receive()
                    steer.observe(event)
                    kind = event.get("type")
                    if kind == "response" and event.get("id") == "work":
                        if not event.get("success") or event.get("data", {}).get("disposition") == "handled":
                            raise ProtocolError("Pi prompt did not start an agent run")
                    elif kind == "message_end":
                        message = event.get("message", {})
                        if message.get("role") == "assistant":
                            if message.get("stopReason") == "error":
                                if getattr(context, "request_bound_exhausted", False):
                                    raise RequestYieldExceeded("Request wrap-up allowance exhausted")
                                if (getattr(context, "request_admission_refused", False)
                                        and context.bound_hit == "requests" and not context.wrap_up_attempted
                                        and not context.request_deadlines):
                                    raise DeadlineWrapUp(context._bound_message())
                                # A drain that refused the request is the
                                # drain bound, not a provider failure: the unit
                                # gets its wrap-up and records its finish, like
                                # the durable engine. A request deadline ends
                                # the request as "aborted" and takes the other
                                # branch, so it is never reported as a drain.
                                if (getattr(context, "drain_admission_refused", False)
                                        and context.bound_hit == "drain" and not context.wrap_up_attempted):
                                    if getattr(context, "delegated_child", False):
                                        # A delegated child has no session to
                                        # wrap up: it stops here and reports
                                        # the interruption to its caller.
                                        context.drain_refusal(context._bound_message())
                                    raise DeadlineWrapUp(context._bound_message())
                                raise ModelFailure("pi", kind="error", message=message.get("errorMessage", "error"))
                            if message.get("stopReason") == "aborted":
                                raise ProtocolError("Pi request aborted")
                            context.request_failure_pending = False
                            observed.append({key: message.get(key) for key in ("provider", "api", "model", "thinkingLevel")})
                    elif kind == "agent_settled":
                        if event.get("aborted") or (isinstance(event.get("data"), dict) and event["data"].get("aborted")):
                            raise ProtocolError("Pi run aborted before settlement")
                        context.request_failure_pending = False
                        require_pi_admission(context)
                        # The session record is persistent only when settings
                        # select that policy; otherwise session_record() places
                        # it under this run, where a missing-finish continuation
                        # can resume within its bounded allowance.
                        save_session(path, session_file, {"tokens": _cumulative_tokens(saved, context)})
                        # A normal settled response without a seal is returned
                        # to Engine._execute for the bounded missing-finish policy.
                        break
            except DeadlineWrapUp:
                # The Pi runtime admits individual provider requests behind a
                # bridge, so the host can cross the drain boundary from either
                # that admission or transport polling. Preserve the active
                # conversation before Engine starts its reduced-grant turn.
                if (context.bound_hit in ("drain", "requests") and not context.wrap_up_attempted
                        and isinstance(session_file, str) and session_file):
                    save_session(path, session_file, {"tokens": _cumulative_tokens(saved, context)})
                raise
            finally:
                if reselection.pending is not None or reselection.failed:
                    context.admission_error = 'Pi model authorization is uncertain'
                context.request_failure_pending = False
                context.model_evidence.update(requests=len(context.request_sequences), usage=list(context.runtime_usage.values()),
                                              usage_known=0 < len(context.runtime_usage) == len(context.request_sequences),
                                              observed_models=observed+list(context.runtime_models.values()),
                                              usage_observations=[{"usage": value, "provider": context.runtime_models.get(seq, {}).get("provider"),
                                                                   "model": context.runtime_models.get(seq, {}).get("model")}
                                                                  for seq, value in context.runtime_usage.items()])
                with contextlib.suppress(Exception):
                    channel.send({"type": "abort"})
        if getattr(context, 'recovery_probe', False):
            context.model_evidence['settled'] = True
        return {**context.model_evidence, "seconds": round(time.monotonic()-started, 3)}


def credentials(path: Path) -> dict[str, str]:
    """Literal KEY=value, optional matching quotes. Never source/eval a shell file."""
    if not path.exists():
        return {}
    if not _platform.credentials_owner_ok(path):
        raise ConfigError("credentials.env must be owned by the current user, mode 0600, and not a symlink")
    result = {}
    for index, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise ConfigError(f"Invalid credentials.env line {index}")
        name, value = line.split("=", 1)
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", name):
            raise ConfigError(f"Invalid environment variable on line {index}")
        if name in ("PATH", "HOME", "NODE_OPTIONS", "LD_PRELOAD", "LD_LIBRARY_PATH", "MIZU_BRIDGE_CONFIG") or name.startswith("PI_"):
            raise ConfigError(f"Reserved environment variable: {name}")
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        result[name] = value
    return result


def _cumulative_tokens(saved, context):
    """Cumulative Pi session tokens: saved total plus this run's usage.

    Schema: reads the bounded saved record plus ``context.runtime_usage``
    normalized with the Pi key map. Bounds: capped at 2**63-1. Trust:
    local evidence only. Failure: unknown shapes add nothing, so rotation
    stays age-driven when the provider reports no recognized counters.
    """
    from .usage import normalize
    run_total = 0
    try:
        items = list(context.runtime_usage.values())
    except AttributeError:
        items = []
    for value in items[:4096]:
        try:
            part = normalize(value if isinstance(value, dict) else {}, "pi")
        except Exception:
            continue
        if part.get("unknown_shape"):
            continue
        for field in ("input_tokens", "output_tokens", "cache_read_tokens",
                      "cache_write_tokens", "other_tokens"):
            piece = part.get(field, 0)
            if type(piece) is int and piece > 0:
                run_total = min(run_total + piece, MAX_SESSION_TOKENS)
    try:
        previous = session_token_total(saved)
    except Exception:
        previous = 0
    return min(previous + run_total, MAX_SESSION_TOKENS)
