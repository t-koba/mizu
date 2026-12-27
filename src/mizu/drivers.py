"""Shared routing, bounded evidence and admissions.

Pi reserves logical model requests; Codex turns and Claude queries reserve
one work unit. None of these counts represents HTTP requests or money.
"""
from __future__ import annotations

import json
from dataclasses import dataclass

from .budget import Budget
from .config import role_requests_per_run
from .errors import (ConfigError, DeadlineWrapUp, DrainYieldExceeded, InfraExceeded,
                     LimitExceeded, ProtocolError, RequestYieldExceeded, RunDeadlineExceeded)
from .fs import write_json, canonical, now

#: Driver stderr tail retained per run (bounded failure evidence).
DIAGNOSTICS_TAIL_BYTES = 256 * 1024
#: Default aggregate engine event-stream retention per invocation (evidence,
#: not a bill). Operator-overridable via `[limits] event_stream_bytes`; the
#: policy default always equals this mechanism default.
EVENT_STREAM_BYTES = 4 * 1024 * 1024
#: Fixed transport safety: one engine JSONL record beyond this is refused
#: outright (fail closed), so a lineless flood cannot exhaust memory while
#: aggregate retention stays a separate operator policy. Not a knob.
EVENT_RECORD_BYTES = 1024 * 1024
#: Failure-evidence tail attached to driver errors.
ERROR_TAIL_CHARS = 4000


@dataclass(frozen=True)
class DriverCheckpoint:
    """Host-local completion token, never model-supplied or durable authority."""
    engine: str
    unit: str
    execution_attempt: int
    requests: int


def _invocation_record_store(context, kind):
    stores = getattr(context, "_invocation_evidence", None)
    if not isinstance(stores, dict):
        stores = {}
        context._invocation_evidence = stores
    counters = getattr(context, "_invocation_evidence_next", None)
    if not isinstance(counters, dict):
        counters = {}
        context._invocation_evidence_next = counters
    records = stores.get(kind)
    if not isinstance(records, dict):
        records = {}
        stores[kind] = records
    return records, counters


def _invocation_admitted(context) -> bool:
    attempt = getattr(context, "execution_attempt", None)
    return any(isinstance(sequence, tuple) and len(sequence) == 2
               and sequence[0] == attempt and sequence[1] == 0
               for sequence in getattr(context, "request_sequences", ()))


def refresh_invocation_evidence(context, kind) -> None:
    """Refresh one context's combined Codex/Claude invocation evidence.

    Each physical dispatch contributes one disjoint delta from the saved
    cumulative session baseline. Records are append-only by dispatch token;
    a pending or admitted dispatch without provider usage makes the combined
    usage unknown without discarding earlier reported counts. Trust and
    bounds are those of the driver-supplied local evidence.
    """
    stores = getattr(context, "_invocation_evidence", None)
    records_by_token = stores.get(kind, {}) if isinstance(stores, dict) else {}
    records = [records_by_token[token] for token in sorted(records_by_token)]
    evidence = getattr(context, "model_evidence", None)
    if not isinstance(evidence, dict):
        return
    evidence.update(
        requests=len(getattr(context, "request_sequences", ())),
        usage=[item for record in records for item in record.get("usage", [])],
        usage_known=bool(records) and all(record.get("usage_known", False) for record in records),
        usage_observations=[item for record in records for item in record.get("observations", [])])
    if any(record.get("observed_models") is not None for record in records):
        evidence["observed_models"] = [
            item for record in records if record.get("observed_models") is not None
            for item in record["observed_models"]]
    scopes = [record["cost_scope"] for record in records if record.get("cost_scope")]
    if scopes:
        relevant = [record for record in records if record.get("admitted") or record.get("usage")]
        evidence["cost_scope"] = scopes[0]
        evidence["cost_estimate_usd"] = (
            sum(record["cost_estimate_usd"] for record in relevant)
            if relevant and all(record.get("cost_estimate_usd") is not None for record in relevant)
            else None)


def begin_invocation_evidence(context, kind) -> int:
    """Start one dispatch record and preserve only prior dispatches as known."""
    records, counters = _invocation_record_store(context, kind)
    token = counters.get(kind, 0)
    counters[kind] = token + 1
    records[token] = {"usage": [], "usage_known": False, "observations": [],
                      "observed_models": None, "cost_estimate_usd": None,
                      "cost_scope": None, "admitted": False, "pending": True}
    refresh_invocation_evidence(context, kind)
    return token


def record_invocation_evidence(context, kind, token, *, usage, usage_known, observations,
                               observed_models=None, cost_estimate_usd=None, cost_scope=None) -> None:
    """Replace the pending dispatch record with its reported delta, if any."""
    records, _counters = _invocation_record_store(context, kind)
    admitted = _invocation_admitted(context)
    if not admitted and not usage:
        refresh_invocation_evidence(context, kind)
        return
    records[token] = {"usage": list(usage), "usage_known": bool(usage_known),
                      "observations": list(observations),
                      "observed_models": None if observed_models is None else list(observed_models),
                      "cost_estimate_usd": cost_estimate_usd, "cost_scope": cost_scope,
                      "admitted": admitted, "pending": False}
    refresh_invocation_evidence(context, kind)


def finish_invocation_evidence(context, kind, token) -> None:
    """Settle a pending dispatch: admitted-but-unreported stays unknown."""
    records, _counters = _invocation_record_store(context, kind)
    record = records.get(token)
    if record is not None and record.get("pending"):
        if _invocation_admitted(context):
            record["admitted"] = True
            record["pending"] = False
        else:
            del records[token]
    refresh_invocation_evidence(context, kind)


def engine_of(config, profile: str) -> str:
    """Return the validated engine for a configured profile (explicit engine)."""
    return config.engine(profile)


def driver_for(config, profile: str, cache: dict):
    """Return the cached driver for a profile's engine. No model defaults."""
    # Lazy: codex/claude import this registry, so a top-level import would cycle.
    engine = engine_of(config, profile)
    if engine not in cache:
        if engine == "pi":
            from .pi import PiDriver
            cache[engine] = PiDriver(config)
        elif engine == "pi-durable":
            from .pi_durable import PiDurableDriver
            cache[engine] = PiDurableDriver(config)
        elif engine == "codex":
            from .codex import CodexDriver
            cache[engine] = CodexDriver(config)
        elif engine == "claude":
            from .claude import ClaudeDriver
            cache[engine] = ClaudeDriver(config)
        else:
            raise ConfigError(f"Unknown inference engine: {engine}")
    return cache[engine]


def require_pi_admission(context):
    """Shared spend cannot attest to a request in this Pi dispatch."""
    with context.mutex:
        if not any(attempt == context.execution_attempt and sequence > 0
                   for attempt, sequence in context.request_sequences):
            raise ProtocolError("No runtime request admission observed for this dispatch")


def admit_invocation(context, *, unit: str) -> dict:
    """Admit one non-Pi driver invocation against the shared daily budget.

    Idempotent per run directory: a retry records the same admission without
    double-charging (see Budget.take). Enforces the role-effective
    `requests_per_run` (per-role override or project default).
    """
    # Match bridge admission's lock order; identities stay Context-local,
    # while daily admission and aggregate spend debit form one transaction.
    with context.mutex, context._spend.lock:
        return _admit_invocation(context, unit=unit)


def _admit_invocation(context, *, unit: str) -> dict:
    if context.finished is not None:
        raise ProtocolError("No inference after the work unit is sealed")
    context.check_deadlines()
    if context.checkpoint_seal_only:
        if (not context._checkpoint_driver_started or not context.hello.is_set()
                or context._checkpoint_invocation_attempted
                or unit != context._checkpoint_unit or context.role.engine_tools):
            raise ProtocolError("No inference in the checkpoint seal phase")
        # Even a failed budget admission consumes this phase; never retry it.
        context._checkpoint_invocation_attempted = True
    context.driver_checkpoint = None
    if getattr(context, "invocation_admitted_attempt", None) == context.execution_attempt:
        return {"admitted": True}
    if getattr(context, 'recovery_probe', False):
        context.revalidate_admission()
    context.check_deadlines()
    context.enter_deadline_wrap_up()
    context.enter_drain_wrap_up()
    if context.bound_hit == "drain" and not context.wrap_up_attempted:
        context.drain_refusal(context._bound_message())
    over = context.bound_hit in ("deadline", "drain") or context.request_count >= role_requests_per_run(context.config, context.spend_role or context.role)
    if over and getattr(context, 'recovery_probe', False):
        context.bound_hit = 'requests'
        context.admission_error = 'request_ceiling'
        raise LimitExceeded('Recovery request ceiling reached')
    if (over and context.bound_hit == 'deadline' and not context.wrap_up_attempted):
        # The reservation is for Engine's reduced-grant follow-up, not a new
        # request admitted by the normal invocation at the cutoff.
        raise DeadlineWrapUp(context._bound_message())
    if (over and not context.checkpoint_seal_only
            and context.bound_hit in (None, 'requests') and not context.wrap_up_attempted):
        # Parity with Context._handle('_budget'): the ordinary request cap
        # yields before daily admission or reserve debit, so Engine's
        # reduced-grant follow-up owns the reserve. The host-armed
        # checkpoint seal is already a one-shot follow-up and keeps its
        # direct reserve spend.
        context.bound_hit = 'requests'
        raise DeadlineWrapUp(context._bound_message())
    if over:
        requests_used, requests_limit = context._wrap_up_request_used_limit()
        if requests_used >= requests_limit:
            if context.bound_hit == "drain":
                raise DrainYieldExceeded("Drain wrap-up request allowance exhausted")
            if context.bound_hit == "deadline":
                raise RunDeadlineExceeded("Deadline wrap-up request allowance exhausted")
            raise RequestYieldExceeded("Per-run provider request budget exhausted")
    project_name = getattr(getattr(context, "project", None), "name", "")
    try:
        Budget(context.config.data / "budget", context.config.limits.daily_requests,
               context.config.limits.retention_days,
               context.config.limits.shared_daily_requests, context.config.timezone,
               day_file_bytes=context.config.limits.budget_day_file_bytes).take(
                   f"{context.run_dir.name}:{context.execution_attempt}:invocation", project=project_name)
    except InfraExceeded:
        if hasattr(context,'model_evidence'):
            context.model_evidence['admission_status']='rejected'
        try:
            context.admission_wait = True
        except Exception:
            pass
        raise
    except LimitExceeded:
        if hasattr(context,'model_evidence'):
            context.model_evidence['admission_status']='rejected'
        raise
    except Exception:
        if hasattr(context,'model_evidence'):
            context.model_evidence.update(requests_known=False,admission_status='unconfirmed')
        raise
    if over:
        # Debit the shared allowance only after daily admission succeeds.
        context.bound_hit = context.bound_hit or "requests"
        if getattr(context, "delegated_child", False):
            context.delegated_wrap_up_requests = getattr(context, "delegated_wrap_up_requests", 0) + 1
        else:
            context.wrap_up_requests = getattr(context, "wrap_up_requests", 0) + 1
    context.request_count += 1
    context.request_sequences.add((context.execution_attempt, 0))
    context.start_request(0)  # One enclosing Claude query / Codex turn.
    context.invocation_admitted_attempt = context.execution_attempt
    if getattr(context, 'recovery_probe', False):
        context.recovery_progress()
    count = len(context.request_sequences)
    if hasattr(context, "model_evidence"):
        context.model_evidence.update(requests=count, requests_known=True, admission_status="accepted")
    write_json(context.run_dir / "admission.json", {"run": context.run_dir.name,
               "requests": count, "request_unit": unit, "admitted_at": now()})
    return {"admitted": True}


def parse_event(line):
    """Finite UTF-8 JSON event; malformed values never enter saved evidence."""
    value=json.loads(line,parse_constant=lambda v:(_ for _ in ()).throw(ValueError('Non-finite event')))
    canonical(value)
    return value
