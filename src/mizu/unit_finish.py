"""Own unit-finish validation, acknowledgement selection, writer-parking evidence and progress records."""
from __future__ import annotations

import datetime as dt
import re

from . import (check_jobs, ci_waits, failure_events, held_fact_events,
               proposal_waits, reviews, work_item_events)
from .config import FINISH_OUTCOMES, outcome_effects, role_progress_signals
from .errors import Busy, Denied, LimitExceeded
from .fs import DIGEST, canonical, digest, now, write_json
from .protocol import _writer_continuation_contract
from .snapshot import (MAX_READY_INVENTORY_BYTES, PROGRESS_SIGNALS,
                       validate_next_step, validate_progress)
from .work_items import MAX_OPEN_PAGE_ROWS


#: Progress records keep their ``obligations_digest`` field: the digest of an
#: empty identity list, constant since records stopped carrying obligations.
_NO_OBLIGATIONS_DIGEST = digest(canonical([]))


#: Sentinel for _progress_record callers that carry no ready-work or finish-fact
#: observation. Omission keeps legacy shapes; run completion supplies the
#: bounded finish facts explicitly.
_READY_WORK_UNSET: object = object()


#: Minimum handle characters for an ack_events prefix. Full tokens are 64
#: lowercase hex; any unique prefix of at least this length resolves within
#: the unit's delivered manifest. Uniqueness is per-unit: a handle must match
#: exactly one delivered token in this unit, never a global token.
ACK_HANDLE_MIN_CHARS = 4
#: Maximum entries and characters mirror the finish schema bounds.
ACK_HANDLE_MAX_CHARS = 64
ACK_EVENTS_MAX_ENTRIES = 512
_HANDLE_RE = re.compile(r"[0-9a-f]{4,64}\Z")


def _resolve_ack_handles(handles: list, delivered) -> list[str]:
    """Resolve exact tokens or unique per-unit prefixes to full tokens.

    Uniqueness is scoped to ``delivered``: the set of full ack_tokens handed
    to this role in this unit. A handle matching zero delivered tokens is
    unknown (stale, foreign-role, or foreign-unit); matching more than one
    is ambiguous and refused without guessing. Returns the full tokens in
    input order; raises Denied without side effects.
    """
    if not isinstance(handles, list):
        raise Denied(
            "ack_events must select unique event tokens delivered to this role in this unit: expected a list of handles")
    if len(handles) > ACK_EVENTS_MAX_ENTRIES:
        raise Denied(
            "ack_events must select at most 512 unique event tokens delivered to this role in this unit")
    delivered_set = set(delivered)
    resolved: list[str] = []
    for index, handle in enumerate(handles):
        if not isinstance(handle, str):
            raise Denied(
                "ack_events must select unique event tokens delivered to this role in this unit: "
                f"entry at index {index} must be a string handle")
        if len(handle) > ACK_HANDLE_MAX_CHARS:
            raise Denied(
                "ack_events must select unique event tokens delivered to this role in this unit: "
                f"handle {handle!r} exceeds 64 characters")
        if len(handle) < ACK_HANDLE_MIN_CHARS:
            raise Denied(
                "ack_events must select unique event tokens delivered to this role in this unit: "
                f"handle {handle!r} is too short; provide at least 4 characters")
        if _HANDLE_RE.fullmatch(handle) is None:
            raise Denied(
                "ack_events must select unique event tokens delivered to this role in this unit: "
                f"handle {handle!r} is not a lowercase hex prefix of 4-64 characters")
        matches = [token for token in delivered_set if token.startswith(handle)]
        if not matches:
            raise Denied(
                "ack_events must select unique event tokens delivered to this role in this unit: "
                f"handle {handle!r} matches 0 delivered tokens")
        if len(matches) > 1:
            raise Denied(
                "ack_events must select unique event tokens delivered to this role in this unit: "
                f"handle {handle!r} matches {len(matches)} delivered tokens; provide a longer unique prefix")
        resolved.append(matches[0])
    if len(set(resolved)) != len(resolved):
        seen: dict[str, str] = {}
        for handle, full in zip(handles, resolved):
            if full in seen:
                raise Denied(
                    f"ack_events handles {seen[full]!r} and {handle!r} resolve to the same delivered token; "
                    "ack_events must select unique event tokens delivered to this role in this unit")
            seen[full] = handle
        raise Denied(
            "ack_events must select unique event tokens delivered to this role in this unit: "
            "duplicate selection resolves to the same delivered token")
    return resolved



def _progress_input_unchanged(previous: dict, signals: dict,
                              ready_work, ready_work_signature, wait_resolution_tokens,
                              wait_resolution_high_water, deadline_wait_delivery) -> bool:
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
    if ("ready_work" in previous and ready_work is not _READY_WORK_UNSET
            and previous["ready_work"] != ready_work):
        return False
    if ("ready_work_signature" in previous and ready_work_signature is not _READY_WORK_UNSET
            and previous["ready_work_signature"] != ready_work_signature):
        return False
    if ("wait_resolution_tokens" in previous and wait_resolution_tokens is not _READY_WORK_UNSET
            and previous["wait_resolution_tokens"] != list(wait_resolution_tokens)):
        return False
    if ("wait_resolution_high_water" in previous
            and wait_resolution_high_water is not _READY_WORK_UNSET
            and previous["wait_resolution_high_water"] != dict(wait_resolution_high_water)):
        return False
    if (deadline_wait_delivery is not _READY_WORK_UNSET
            and previous.get("deadline_wait_delivery") != deadline_wait_delivery):
        return False
    return True


def _progress_record(snapshot: dict, role_name: str, selected: tuple[str, ...],
                    signals: dict[str, bool], outcome: str, *,
                    ready_work: bool | None | object = _READY_WORK_UNSET,
                    ready_work_signature: str | None | object = _READY_WORK_UNSET,
                    wait_resolution_tokens: list[str] | object = _READY_WORK_UNSET,
                    wait_resolution_high_water: dict | object = _READY_WORK_UNSET,
                    deadline_wait_delivery: dict | object = _READY_WORK_UNSET,
                    ready_inventory: dict | object = _READY_WORK_UNSET,
                    parked_with_undelivered_facts: int | None | object = _READY_WORK_UNSET) -> dict:
    """Build compact unit evidence and its bounded consecutive no-progress count.

    Every finish outcome with no selected progress signal and unchanged input
    advances the streak; progress or a genuine input change restarts it. The
    outcome never decides whether input changed.

    Current sealed writer records (schema 8, or 9 with deadline delivery
    receipts) derive ``ready_work`` from the bounded full role-scoped finish
    inventory: True for nonempty, False for empty, and None for unknown.
    Schema 8 stores that inventory and the pending held-fact count on a
    schema-2–5 base. Legacy schema 2 stores the existence observation without
    the inventory. That observation came from a one-row probe or, if the probe
    was unreadable, a validated nonempty parking inventory. Schema 1 has no
    observation. Schema 3 adds ``ready_work_signature`` for the ready-set event
    baseline. It normally reflects the unit input; a complete empty finish-time
    page may reanchor it so the unit's own dispositions do not trigger a redundant
    wake. Schemas 4–5 add exact wait-resolution delivery receipts. Schemas 6–7
    remain readable; new finish records do not carry wait-conversion diagnostics.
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
                        previous, signals, ready_work, ready_work_signature,
                        wait_resolution_tokens, wait_resolution_high_water, deadline_wait_delivery)):
                previous_count = previous["no_progress_count"]
            if (deadline_wait_delivery is _READY_WORK_UNSET and ready_work_signature is not _READY_WORK_UNSET
                    and previous["role"] == role_name and "deadline_wait_delivery" in previous):
                # An opening without the ready-work section delivers no new receipts.
                deadline_wait_delivery = previous["deadline_wait_delivery"]
        except Denied:
            # Snapshot loading validates persisted records; direct callers with
            # malformed records rebase rather than trusting their counter.
            previous_count = 0
    # 101 is one above the largest allowed continuation policy and is
    # sufficient to preserve the parked disposition without unbounded growth.
    count = 0 if has_progress else min(101, previous_count + 1)
    if (wait_resolution_high_water is not _READY_WORK_UNSET
            and wait_resolution_tokens is _READY_WORK_UNSET):
        raise Denied("Wait-resolution high water requires exact delivery tokens")
    if (wait_resolution_tokens is not _READY_WORK_UNSET
            and ready_work_signature is _READY_WORK_UNSET):
        raise Denied("Wait-resolution delivery requires a ready-work observation")
    if deadline_wait_delivery is not _READY_WORK_UNSET and ready_work_signature is _READY_WORK_UNSET:
        raise Denied("Deadline delivery requires a ready-work observation")
    has_finish_facts = (deadline_wait_delivery is not _READY_WORK_UNSET
                        or ready_inventory is not _READY_WORK_UNSET
                        or parked_with_undelivered_facts is not _READY_WORK_UNSET)
    if ((ready_work_signature is not _READY_WORK_UNSET or has_finish_facts)
            and ready_work is _READY_WORK_UNSET):
        ready_work = None
    if ready_work is _READY_WORK_UNSET:
        record = {"schema": 1, "signals": {name: bool(signals.get(name, False))
                                            for name in PROGRESS_SIGNALS},
                  "selected": list(selected), "role": role_name,
                  "has_progress": has_progress, "no_progress_count": count,
                  "obligations_digest": obligations_digest,
                  "recorded_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds")}
        return validate_progress(record)
    if ready_work is not None and type(ready_work) is not bool:
        raise Denied("Invalid ready-work observation")
    record = {"schema": 2, "signals": {name: bool(signals.get(name, False))
                                        for name in PROGRESS_SIGNALS},
              "selected": list(selected), "role": role_name,
              "has_progress": has_progress, "no_progress_count": count,
              "obligations_digest": obligations_digest,
              "recorded_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds"),
              "ready_work": ready_work}
    if ready_work_signature is not _READY_WORK_UNSET:
        record.update(schema=3, ready_work_signature=ready_work_signature)
    if wait_resolution_tokens is not _READY_WORK_UNSET:
        record.update(schema=4, wait_resolution_tokens=wait_resolution_tokens)
    if wait_resolution_high_water is not _READY_WORK_UNSET:
        record.update(schema=5, wait_resolution_high_water=wait_resolution_high_water)
    if has_finish_facts:
        record.update(
            schema=8,
            ready_inventory=(dict(ready_inventory) if ready_inventory is not _READY_WORK_UNSET
                             else {"status": "unknown"}),
            parked_with_undelivered_facts=(parked_with_undelivered_facts
                                           if parked_with_undelivered_facts is not _READY_WORK_UNSET
                                           else 0))
    if deadline_wait_delivery is not _READY_WORK_UNSET:
        record.update(schema=9, deadline_wait_delivery=deadline_wait_delivery)
    return validate_progress(record)


def _writer_handoff(project, snapshot, role_name):
    """Resolve a typed writer handoff without judging its progress.

    Returns ``(step, None)`` for a configured outcome and valid next step, or
    ``(None, reason)`` for malformed/unbound structure. Repeated steps and
    progress signals do not gate readiness; the daemon enforces its declared
    spacing between runs. Reads at most one parent and changes no authority.
    """
    roles = getattr(project.config, "roles", None)
    role_config = roles.get(role_name) if isinstance(roles, dict) else None
    if role_config is None or getattr(role_config, "workspace", None) != "write":
        return None, "role is not writable"
    effects = outcome_effects(project.config, role_config)
    if snapshot.get("outcome") not in effects.continuation:
        return None, (f"outcome {snapshot.get('outcome')!r} is not in the configured "
                      f"continuation outcomes {effects.continuation}")
    step_value = snapshot.get("next_step")
    if step_value is None:
        return None, "no next_step was given"
    try:
        step = validate_next_step(step_value)
    except (Denied, OSError, ValueError):
        return None, "next_step is malformed"
    parent_id = snapshot.get("parent")
    if not parent_id or parent_id == snapshot.get("id"):
        return None, "published parent snapshot is missing"
    try:
        project.snapshots.get(parent_id)
    except (Denied, OSError, ValueError):
        return None, "published parent snapshot is missing"
    return step, None


def _writer_next_task(project, snapshot, role_name) -> str | None:
    """Resolve one durable writer handoff from the exact published parent pair."""
    return _writer_handoff(project, snapshot, role_name)[0]


def _resolved_wait_row(row) -> bool:
    """Whether one ready row carries an externally resolved wait."""
    if not isinstance(row, dict) or row.get("wait_satisfied") is True:
        return True
    liveness = row.get("wait_liveness") if isinstance(row, dict) else None
    return (isinstance(liveness, dict)
            and liveness.get("state") in ("due", "terminal"))


class ContextFinishMixin:
    def _handoff_refusal(self, reason: str) -> str:
        """Name the invalid handoff and the resolved finish-effect contract."""
        config = self.project.config
        roles = getattr(config, "roles", None)
        role = roles.get(self.role.name) if isinstance(roles, dict) else None
        role = role or self.role
        outcomes = tuple(name for name in FINISH_OUTCOMES if name in role.finish_outcomes)
        return (f"Next-step handoff unavailable: {reason}. "
                + _writer_continuation_contract(outcomes, config, role))

    def _finish_progress(self, captured, finished, *, ready_work=None):
        if getattr(self, "_finish_ready_recorded", False):
            # The finish path took the full role-scoped page: use its fact,
            # including an unknown result, instead of a later one-row probe.
            ready_work = self.finish_ready_work
        elif ready_work is None:
            ready_work = getattr(self, "finish_ready_work", None)
        return _progress_record(
            self.snapshot, self.role.name, tuple(role_progress_signals(self.config, self.role)),
            {"tool": self.progress_tool,
             "code": captured["code_digest"] != self.snapshot["code_digest"],
             "state": finished["state"] != self.snapshot["state"],
             "message": self.progress_message,
             "input": self.progress_input}, finished["outcome"],
            ready_work=ready_work,
            ready_work_signature=getattr(self, "ready_work_signature", None),
            wait_resolution_tokens=getattr(self, "wait_resolution_tokens", _READY_WORK_UNSET),
            wait_resolution_high_water=getattr(self, "wait_resolution_high_water", _READY_WORK_UNSET),
            deadline_wait_delivery=getattr(self, "deadline_wait_delivery", _READY_WORK_UNSET),
            ready_inventory=getattr(self, "finish_ready_inventory", _READY_WORK_UNSET),
            parked_with_undelivered_facts=getattr(self, "parked_with_undelivered_facts", _READY_WORK_UNSET))

    def _record_writer_finish_facts(self, finished):
        """Record bounded finish facts; refuse only a broken handoff.

        Ready work and an unchanged progress record are observations, not
        verdicts. The role-scoped page is still read at its bounded maximum:
        a complete page records the ready inventory, while any evidence gap
        records an unknown inventory instead of refusing the finish. New held
        facts pending for this author are counted from that author's bounded
        fact and acknowledgement files. A configured continuation still needs
        a structurally valid handoff; progress is recorded separately and does
        not gate it. The daemon applies its declared spacing between runs.
        """
        self.finish_ready_work = None
        self.finish_ready_inventory = {"status": "unknown"}
        self._finish_ready_recorded = True
        self.parked_with_undelivered_facts = 0
        roles = getattr(self.config, "roles", {})
        role = roles.get(self.role.name) if isinstance(roles, dict) else None
        role = role or self.role
        subscribed_held = (bool(getattr(role, "held_fact_wake", True))
                           and "held_fact" in (getattr(role, "event_wakes", ()) or ()))
        self.parked_with_undelivered_facts = held_fact_events.pending_count(
            self.project, self.role.name, roles=tuple(roles), subscribed=subscribed_held)

        effects = outcome_effects(self.config, role)
        if (finished["outcome"] in effects.continuation
                and not (finished["outcome"] == "bounded" and self.bound_hit is not None)):
            reason = None
            try:
                self.project.snapshots.get(self.snapshot["id"])
            except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError,
                    KeyError, AttributeError, RecursionError):
                reason = "published parent snapshot is missing or malformed"
            step = finished.get("next_step")
            if reason is None and step is None:
                reason = "no next_step was given"
            elif reason is None:
                try:
                    validate_next_step(step)
                except (Denied, OSError, ValueError, TypeError):
                    reason = "next_step is malformed"
            if reason is not None:
                raise Denied(self._handoff_refusal(reason))

        try:
            page = self.project.work_items.page_ready(
                role_name=self.role.name, limit=MAX_OPEN_PAGE_ROWS)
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
        self.finish_ready_work = bool(page["total"])
        self.finish_ready_inventory = {
            "status": "observed", "total": page["total"], "items": page["items"],
            "signature": page["signature"],
            "coverage_complete": page["coverage_complete"],
            "unknown_blocked": page["unknown_blocked"]}
        # A resolved wait is an independent wake: its liveness is new
        # evidence even when ready membership is unchanged.
        if page["total"] and any(_resolved_wait_row(row) for row in page["items"]):
            self.ready_work_signature = None
        elif not page["total"]:
            # Anchor the next event probe to the validated finish-time empty
            # set, not the opening set whose removals were handled by this run.
            self.ready_work_signature = page["signature"]

    def _op_finish(self, args: dict) -> dict:
        if args["outcome"] not in self.role.finish_outcomes:
            raise Denied(f"Role {self.role.name} does not allow finish outcome {args['outcome']!r}")
        if not args["summary"].strip():
            raise Denied("A nonempty work summary is required")
        if ("next_step" in args
                or (self.role.workspace == "write" and args["outcome"] == "continue")):
            validate_next_step(args.get("next_step"))
        review = reviews.finish(self, args["review_verdict"]) if "review_verdict" in args else None
        raw_handles = args.get("ack_events", [])
        terminal = {event["ack_token"]: event for event in self.work_item_events}
        routed_failures = {event["ack_token"]: event
                           for event in getattr(self, "failure_events", ())}
        held_facts = {event["ack_token"]: event
                      for event in getattr(self, "held_fact_events", ())}
        ci_tokens = {entry.ack_token for entry in self.ci_wait_manifest}
        proposal_tokens = {entry.ack_token for entry in self.proposal_wait_manifest}
        delivered = (terminal.keys() | routed_failures.keys() | held_facts.keys()
                     | ci_tokens | proposal_tokens | self.message_acks.delivered)
        # Resolve exact tokens or unique per-unit prefixes before any
        # settlement: ambiguous or unknown handles fail atomically with no
        # acknowledgement. Resolved full tokens rewrite the args so upstream
        # settlement keeps exact tokens.
        tokens = _resolve_ack_handles(raw_handles, delivered)
        if "ack_events" in args:
            args = {**args, "ack_events": list(tokens)}
        selected_ci = [token for token in tokens if token in ci_tokens]
        if selected_ci:
            ci_waits.validate_selection(self, selected_ci)
        selected_proposal = [token for token in tokens if token in proposal_tokens]
        if selected_proposal:
            proposal_waits.validate_selection(self, selected_proposal)
        for token in tokens:
            if token in terminal:
                work_item_events.acknowledgement_payload(
                    self.project.work_items, self.role.name, terminal[token])
            elif token in routed_failures:
                failure_events.acknowledgement_payload(
                    self.role.name, routed_failures[token])
            elif token in held_facts:
                held_fact_events.acknowledgement_payload(
                    self.role.name, held_facts[token])
        if args.get('wait_for_check'):
            if 'check_job' not in self.role.capabilities or args['outcome'] != 'wait':
                raise Denied('Check wait requires check_job and outcome=wait')
            job = check_jobs.read(self.project, args['wait_for_check'])
            if self.role.name != job['role']:
                raise Denied('Check wait belongs to another role')
        releases = args.get('release_checks', [])
        if releases:
            if 'check_job' not in self.role.capabilities:
                raise Denied('Releasing checks requires check_job')
            if args.get('wait_for_check') in releases:
                raise Denied('Cannot wait for a released check')
            for job_id in releases:
                if check_jobs.read(self.project, job_id)['role'] != self.role.name:
                    raise Denied('Check release belongs to another role')
        from .routing import check_recommendation
        profile, reason = check_recommendation(args.get("next_profile"), args.get("next_reason"))
        if profile is not None and profile not in self.config.profiles:
            raise Denied("next_profile names no configured profile")
        args = {k: v for k, v in args.items() if k not in ("next_profile", "next_reason")}
        if profile is not None:
            args["next_profile"] = profile
        if reason is not None:
            args["next_reason"] = reason
        if self.role.workspace == "write":
            if not args.get("state", "").strip():
                raise Denied("Writable roles must provide the updated short state")
            if args["outcome"] == "done" and not (self.verification and self.verification["passed"]):
                raise Denied("Completion requires passing the configured acceptance commands")
            # The final snapshot must be representable. Check it here, while
            # the writer can still remove or ignore the offending file: a
            # capture limit that only surfaced at publication ended the unit
            # without naming the cause.
            try:
                self.project.snapshots.check_bounds(self.workspace)
            except LimitExceeded as exc:
                self.capture_limit = str(exc)[:512]
                raise Denied(self.capture_limit) from exc
            # The workspace is representable again: a recorded cause no longer
            # applies to this role.
            self.capture_limit = None
            self.capture_resolved = True
        wait = min(args.get("wait_seconds", self.config.limits.default_wait_seconds),
                   self.config.limits.maximum_wait_seconds)
        if self.bound_hit is not None:
            # A seal after any harness per-run bound is a bounded end, never
            # a fresh verdict: the unit saved what it could and runs again.
            args = {**args, "outcome": "bounded"}
        if self.role.workspace == "write":
            self._record_writer_finish_facts(args)
            if args["outcome"] == "wait":
                args["wait_liveness"] = self._writer_wait_liveness(releases=releases)
        self.close_exec()
        # State is optional for readers; persist its protocol default so run
        # lifecycle records and immutable review snapshots agree.
        finished = {"state": "", **args, "wait_seconds": wait, "recorded_at": now(),
                    **({"bound": self.bound_hit} if self.bound_hit is not None else {})}
        if review is not None and finished["outcome"] != "bounded":
            finished["review"] = review
        write_json(self.run_dir / "finish-intent.json", finished)
        self.finished = finished
        return {"sealed": True}
