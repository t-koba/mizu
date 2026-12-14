"""Writer finish observations, progress facts and idle diagnostic.

Owns every work-specific finish observation: the ready-work existence fact,
the ready-set event signature, the bounded finish inventory and the parked
held-fact count. The host keeps only generic progress signals
(``tool``/``code``/``state``/``message``/``input``) and record integrity
(``validate_progress``); this policy composes through those host primitives
and supplies the work facts. Wire schemas 1-9 and exact historical replay
are preserved, including sentinel distinctions, parked facts, and the
observer opening signature versus the writer finish observation.
"""
from __future__ import annotations

import datetime as dt

from mizu import held_fact_events
from mizu.config import outcome_effects
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import DIGEST, canonical, digest
from mizu.snapshot import (
    MAX_READY_INVENTORY_BYTES,
    PROGRESS_SIGNALS,
    validate_progress,
)
from mizu.work_items import MAX_OPEN_PAGE_ROWS


#: Sentinel for finish callers that carry no ready-work or finish-fact
#: observation. Omission keeps legacy shapes; run completion supplies the
#: bounded finish facts explicitly.
UNSET: object = object()


#: Progress records keep their ``obligations_digest`` field: the digest of an
#: empty identity list, constant since records stopped carrying obligations.
_NO_OBLIGATIONS_DIGEST = digest(canonical([]))


def _progress_input_unchanged(previous: dict, signals: dict,
                              ready_work, ready_work_signature) -> bool:
    """Whether a finish observes the same bounded input facts as ``previous``.

    Outcome is deliberately absent: a wait or blocked finish carries the same
    input evidence as a continuation, so only changed observations start a new
    streak. Fields omitted by legacy callers cannot prove a change and are
    ignored.
    """
    if previous.get("obligations_digest") != _NO_OBLIGATIONS_DIGEST:
        return False
    if any(previous["signals"].get(name) != bool(signals.get(name, False))
           for name in PROGRESS_SIGNALS):
        return False
    if ("ready_work" in previous and ready_work is not UNSET
            and previous["ready_work"] != ready_work):
        return False
    if ("ready_work_signature" in previous and ready_work_signature is not UNSET
            and previous["ready_work_signature"] != ready_work_signature):
        return False
    return True


def progress_record(snapshot: dict, role_name: str, selected: tuple[str, ...],
                    signals: dict[str, bool], outcome: str, *,
                    ready_work: bool | None | object = UNSET,
                    ready_work_signature: str | None | object = UNSET,
                    ready_inventory: dict | object = UNSET,
                    parked_with_undelivered_facts: int | None | object = UNSET) -> dict:
    """Build compact unit evidence and its bounded consecutive no-progress count.

    Every finish outcome with no selected progress signal and unchanged input
    advances the streak; progress or a genuine input change restarts it. The
    outcome never decides whether input changed.

    Current sealed writer records (schema 8) derive ``ready_work`` from the bounded full role-scoped finish
    inventory: True for nonempty, False for empty, and None for unknown.
    Schema 8 stores that inventory and the pending held-fact count on a
    schema-2–5 base. Legacy schema 2 stores the existence observation without
    the inventory. That observation came from a one-row probe or, if the probe
    was unreadable, a validated nonempty parking inventory. Schema 1 has no
    observation. Schema 3 adds ``ready_work_signature`` for the ready-set event
    baseline. It normally reflects the unit input; a complete empty finish-time
    page may reanchor it so the unit's own dispositions do not trigger a redundant
    wake. Schemas 4–5 historically carried exact wait-resolution delivery
    receipts; new finish records use the ordinary ready signature without
    delivery fields. Schemas 6–7 remain readable; new finish records do not
    carry wait-conversion diagnostics.
    """
    obligations_digest = _NO_OBLIGATIONS_DIGEST
    has_progress = any(signals.get(name, False) for name in selected)
    previous = snapshot.get("progress")
    previous_count = 0
    if isinstance(previous, dict):
        try:
            validate_progress(previous)
            if (previous["role"] == role_name and set(previous["selected"]) == set(selected)
                    and _progress_input_unchanged(
                        previous, signals, ready_work, ready_work_signature)):
                previous_count = previous["no_progress_count"]
        except Denied:
            # Snapshot loading validates persisted records; direct callers with
            # malformed records rebase rather than trusting their counter.
            previous_count = 0
    # 101 is one above the largest allowed continuation policy and is
    # sufficient to preserve the parked disposition without unbounded growth.
    count = 0 if has_progress else min(101, previous_count + 1)
    has_finish_facts = (ready_inventory is not UNSET
                        or parked_with_undelivered_facts is not UNSET)
    if ((ready_work_signature is not UNSET or has_finish_facts)
            and ready_work is UNSET):
        ready_work = None
    record = {"schema": 1, "signals": {name: bool(signals.get(name, False))
                                        for name in PROGRESS_SIGNALS},
              "selected": list(selected), "role": role_name,
              "has_progress": has_progress, "no_progress_count": count,
              "obligations_digest": obligations_digest,
              "recorded_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds")}
    if ready_work is not UNSET:
        if ready_work is not None and type(ready_work) is not bool:
            raise Denied("Invalid ready-work observation")
        record.update(schema=2, ready_work=ready_work)
    if ready_work_signature is not UNSET:
        record.update(schema=3, ready_work_signature=ready_work_signature)
    if has_finish_facts:
        record.update(
            schema=8,
            ready_inventory=(dict(ready_inventory) if ready_inventory is not UNSET
                             else {"status": "unknown"}),
            parked_with_undelivered_facts=(parked_with_undelivered_facts
                                           if parked_with_undelivered_facts is not UNSET
                                           else 0))
    return validate_progress(record)


def finish_facts(context) -> dict:
    """Observers retain the opening baseline; writers prefer even an unknown seal."""
    signature = getattr(context, "ready_work_signature", None)
    if context.role.workspace != "write":
        return dict(ready_work=None, ready_work_signature=signature)
    ready = getattr(context, "finish_ready_work", None)
    if not getattr(context, "_finish_ready_recorded", False):
        # Only a writer without a full seal observation needs the legacy probe.
        try:
            ready = bool(context.project.work_items.page_ready(
                limit=1, role_name=context.role.name)["items"])
        except (Denied, OSError):
            pass
    return dict(ready_work=ready, ready_work_signature=signature,
                ready_inventory=getattr(context, "finish_ready_inventory", UNSET),
                parked_with_undelivered_facts=getattr(context, "parked_with_undelivered_facts", UNSET))


def record_held_facts(context, role, roles):
    """Start with unknown inventory and count facts pending for this author."""
    context.finish_ready_work = None
    context.finish_ready_inventory = {"status": "unknown"}
    context._finish_ready_recorded = True
    context.parked_with_undelivered_facts = 0
    subscribed_held = (bool(getattr(role, "held_fact_wake", True))
                       and "held_fact" in (getattr(role, "event_wakes", ()) or ()))
    context.parked_with_undelivered_facts = held_fact_events.pending_count(
        context.project, context.role.name, roles=tuple(roles), subscribed=subscribed_held)


def record_ready_inventory(context):
    """Only a complete bounded page can replace the unknown observation."""
    try:
        page = context.project.work_items.page_ready(
            role_name=context.role.name, limit=MAX_OPEN_PAGE_ROWS)
        if (not isinstance(page, dict) or type(page.get("total")) is not int
                or not 0 <= page["total"] <= MAX_OPEN_PAGE_ROWS
                or page.get("coverage_complete") is not True
                or type(page.get("truncated")) is not bool or page["truncated"]
                or type(page.get("overflow_count")) is not int
                or page["overflow_count"] != 0
                or not isinstance(page.get("items"), list)
                or len(page["items"]) != page["total"]
                or any(not isinstance(row, dict) for row in page["items"])
                or len(canonical(page["items"])) > MAX_READY_INVENTORY_BYTES
                or not isinstance(page.get("signature"), str)
                or DIGEST.fullmatch(page["signature"]) is None
                or type(page.get("unknown_blocked")) is not int
                or not 0 <= page["unknown_blocked"] <= MAX_OPEN_PAGE_ROWS):
            raise Denied("Ready inventory is incomplete, unknown, or exceeds the bounded page")
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
            AttributeError, RecursionError):
        return
    context.finish_ready_work = bool(page["total"])
    context.finish_ready_inventory = {
        "status": "observed", "total": page["total"], "items": page["items"],
        "signature": page["signature"],
        "coverage_complete": page["coverage_complete"],
        "unknown_blocked": page["unknown_blocked"]}
    if not page["total"]:
        # Anchor the next event probe to the validated finish-time empty
        # set, not the opening set whose removals were handled by this run.
        context.ready_work_signature = page["signature"]


def idle_with_open_work(snapshot: dict, config=None, role_name: str | None = None) -> dict:
    """Project the recorded idle-with-open-work diagnostic from durable facts.

    The published snapshot carries the outcome and progress record. Current
    writer records (schema 8) derive ``ready_work`` from the bounded full
    role-scoped finish inventory: True for nonempty, False for empty, and None
    for unknown. Legacy schemas 2 and 3 also carry the existence observation,
    historically from a one-row probe or a validated nonempty parking inventory
    if the probe was unreadable. No live ledger read happens here, so later work
    creation, drops, or due transitions cannot retroactively mark the old run
    idle. The diagnostic includes no work-item ids, titles or descriptions.

    Malformed or missing facts fail closed with a naming reason. Schema-1
    progress is readable but predates the observation. Only the configured
    ``idle`` effect (built-in fallback ``wait``/``continue``) can mark idle;
    ``done`` is never positive. This is diagnostic only and cannot affect
    FIFO ordering, locks, transitions, recovery or publication.
    """
    snapshot_id = snapshot.get("id") if isinstance(snapshot, dict) else None
    outcome = snapshot.get("outcome") if isinstance(snapshot, dict) else None
    progress = snapshot.get("progress") if isinstance(snapshot, dict) else None
    if not isinstance(snapshot_id, str):
        snapshot_id = None
    if not isinstance(outcome, str):
        outcome = None

    def result(reason, role=None, has_progress=None, ready_work=None):
        return {"active": reason == "no_progress_with_ready_work", "reason": reason,
                "snapshot": snapshot_id, "outcome": outcome,
                "role": role, "has_progress": has_progress,
                "ready_work": ready_work}

    if progress is None:
        return result("legacy_no_progress_record")
    if not isinstance(progress, dict):
        return result("invalid_progress_record")
    try:
        validate_progress(progress)
    except Denied:
        role = progress.get("role")
        return result("invalid_progress_record", role if isinstance(role, str) else None)

    role, has_progress = progress["role"], progress["has_progress"]
    if progress["schema"] == 1:
        return result("legacy_no_progress_record", role, has_progress)
    ready_work = progress["ready_work"]
    roles = getattr(config, "roles", None)
    role_config = roles.get(role_name or role) if isinstance(roles, dict) else None
    if outcome not in outcome_effects(config, role_config).idle:
        return result("outcome_not_applicable", role, has_progress, ready_work)
    if has_progress:
        return result("has_progress", role, has_progress, ready_work)
    if ready_work is None:
        return result("unreadable_work_state", role, has_progress, None)
    if not ready_work:
        return result("no_ready_work", role, has_progress, False)
    return result("no_progress_with_ready_work", role, has_progress, True)
