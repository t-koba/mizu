"""Development finish guidance and declaration checks before sealing."""
from __future__ import annotations

from mizu.config import Config, Limits, MAX_WAIT_SECONDS, Role, outcome_effects
from mizu.errors import Denied
from . import reviews
from .progress import (bare_wait_policy, carries_handoff, manages_work, parking_role,
                       validate_next_step)
from .work_history import HISTORY_QUEUE


#: Mechanism facts advertised for each scheduler effect, in fixed order. Which
#: outcomes are positive comes from ``config.outcome_effects``; this table only
#: names the effect and states what the scheduler does with it.
_FINISH_EFFECTS = (
    ("progress", "counts as progress for dispatch"),
    ("no_progress", "is subject to same-input continuation and recovery"),
    ("continuation", "admits another unit through handoff or allowance"),
    ("idle", "is eligible for the idle-with-open-work diagnostic"),
    ("waiting", "parks this unit"),
    ("terminal", "closes the objective"),
)
#: Fixed upper bound for the derived contract, independent of configuration.
MAX_FINISH_EFFECT_CONTRACT_CHARS = 2048


def _wait_seconds_limit(config, name: str) -> int:
    """Resolve one bounded configured wait setting for the derived contract."""
    fallback = getattr(Limits(), name)
    try:
        value = getattr(config.limits, name)
    except (AttributeError, TypeError):
        return fallback
    return value if type(value) is int and 1 <= value <= MAX_WAIT_SECONDS else fallback


def deadline_fact(config, role, *, field: bool) -> str:
    default = _wait_seconds_limit(config, "default_wait_seconds")
    maximum = _wait_seconds_limit(config, "maximum_wait_seconds")
    prefix = "Sets" if field else "wait_seconds sets"
    text = f"{prefix} a wake deadline of at most {maximum} seconds when explicitly supplied. "
    if role is None or "check_job" in role.capabilities:
        text += f"A check wait defaults to {default} seconds. "
    if role is None or manages_work(parking_role(config, role)):
        text += f"A finish-only wait without acknowledgements or a check is capped at {default} seconds. "
    return text + "A bare wait parks for a wake and never parks on a default delay."


def effect_contract(outcomes: tuple[str, ...], config: Config | None = None,
                    role: Role | None = None) -> str:
    """State the resolved scheduler effects of the available finish outcomes."""
    effects = outcome_effects(config, role)
    writer = role is None or getattr(role, "workspace", None) == "write"
    positive = {name: getattr(effects, name) for name, _ in _FINISH_EFFECTS}
    parts = ["Finish effects: " + "; ".join(
        f"{outcome}=[{', '.join(name for name, _ in _FINISH_EFFECTS if outcome in positive[name])}]"
        for outcome in outcomes) + "."]
    used = {name for name, names in positive.items()
            if any(outcome in names for outcome in outcomes)}
    if used:
        parts.append("; ".join(f"{name}: {meaning}" for name, meaning in _FINISH_EFFECTS
                               if name in used) + ".")
    terminal = [outcome for outcome in outcomes if outcome in effects.terminal]
    if terminal:
        names = ", ".join(terminal)
        parts.append(f"{names} close{'s' if len(terminal) == 1 else ''} this objective: a continuation, changed goal, operator wake, "
                     "observer ready-work change, check result or receipt-pinned wait, or pending queue "
                     "message can still admit another unit; otherwise it ignores ordinary routed "
                     "events, general checks, wait deadlines and progress.")
        if writer:
            parts.append(f"Writable units accept {names} only after configured verification passes.")
    if "waiting" in used:
        parts.append("Waiting outcomes park until a wake from messages, check results, a deadline, or an operator wake.")
        parts.append(deadline_fact(config, role, field=False))
        if "check_job" in (getattr(role, "capabilities", ()) or ()):
            parts.append("wait_for_check selects your check subscription, including one from an earlier unit.")
    if "continuation" in used:
        parts.append("next_step carries the continuation handoff."
                     if carries_handoff(role, outcomes, effects)
                     else "next_step is recorded but applies no handoff here.")
    if writer and "continuation" in used:
        parts.append("An immediate writer handoff requires a configured continuation "
                     "outcome and a structurally valid next_step; progress signals and "
                     "repeating the same step do not gate it. Automatic self-continuations "
                     "are paced by the declared daemon-spacing bound.")
    return " ".join(parts)[:MAX_FINISH_EFFECT_CONTRACT_CHARS]


FINISH_WAIT_TEXT = (
    "CI/proposal waits: success records receipts only for selected tokens; bounds and check waits suppress "
    "receipts. Acknowledgement checks frozen record digests, not later item changes, and never transitions "
    "items. New deliveries recheck blocked revision, holder and publication evidence or exact merge. "
    "Validated CI snapshot_relation is exact or strict_descendant (names observed_snapshot).\n\n")


def _parking_contract(config, role, can_wait) -> str:
    receipts = FINISH_WAIT_TEXT if config is None or HISTORY_QUEUE in config.queues else ""
    policy = bare_wait_policy(parking_role(config, role)) if can_wait else None
    if policy is None:
        return receipts
    policy_fact = (
        "permits a wait with no explicit check or deadline whether the complete ready inventory "
        "is empty or contains items" if policy == "allow" else
        "refuses a wait with no explicit check or deadline, even with an empty ready inventory")
    return (f"Bare writer wait policy: bare_wait={policy} {policy_fact}. A complete ready "
            "inventory is still required; unknown or incomplete inventory, an approved "
            "publication awaiting harvest, or incomplete terminal evidence for dispatched CI "
            "also refuses bare waiting regardless of policy. These safeguards do not themselves "
            "authorize waiting.\n\n" + receipts)


def contract(config, role, can_wait):
    review, fields = reviews.finish_contract(config, role, can_wait=can_wait)
    return _parking_contract(config, role, can_wait) + review, fields


def handoff_refusal(context, reason):
    role = context.role
    return (f"Next-step handoff unavailable: {reason}. "
            + effect_contract(role.finish_outcomes, context.config, role))


def validate_declaration(context, args, effects):
    # A host-imposed bound can change effects, not the declared outcome.
    if "next_step" in args:
        validate_next_step(args["next_step"])
    elif carries_handoff(context.role, (args["outcome"],), effects):
        raise Denied(handoff_refusal(context, "no next_step was given"))
    if context.config.deployment.finish_requires_state(context.role) and not args["state"].strip():
        raise Denied("Writable roles must provide the updated short state")
    return reviews.finish(context, args)
