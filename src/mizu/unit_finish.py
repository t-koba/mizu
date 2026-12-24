"""Own unit-finish validation, acknowledgement selection and writer handoff."""
from __future__ import annotations

from . import (check_jobs, failure_events, held_fact_events,
               reviews)
from mizu_development import ci_waits
from mizu_development import proposal_waits
from .config import BOUND_OUTCOME, outcome_effects, recorded_finish_effects
from .errors import Busy, Denied, LimitExceeded
from .fs import now, write_json
from .protocol import _writer_continuation_contract
from .shared_records import ack_handle
from mizu_development.progress import validate_next_step


def _resolve_ack_handles(context, selections, delivered) -> list[str]:
    """Resolve against this delivery only, before any intent or settlement."""
    requirement = "ack_events must select unique event tokens delivered to this role in this unit"
    if not isinstance(selections, list) or len(selections) > 512:
        raise Denied(f"{requirement}: expected a list of at most 512 entries")
    aliases = {}
    if any(isinstance(value, str) and len(value) == 16 for value in selections):
        for token in delivered:
            handle = ack_handle(context, token)
            aliases[handle] = None if handle in aliases else token
    resolved = []
    unknown, ambiguous, duplicates = [], [], set()
    first = {}
    for index, value in enumerate(selections):
        if not isinstance(value, str) or len(value) not in (16, 64):
            unknown.append(index)
            continue
        if value in delivered:
            token = value
        elif value not in aliases:
            unknown.append(index)
            continue
        elif (token := aliases[value]) is None:
            ambiguous.append(index)
            continue
        if token in first:
            duplicates.update((first[token], index))
        else:
            first[token] = index
        resolved.append(token)
    issues = [f"{kind} {indices}" for kind, indices in (
        ("unknown", unknown), ("ambiguous (use full tokens)", ambiguous),
        ("duplicate", sorted(duplicates))) if indices]
    if issues:
        raise Denied(f"{requirement}; zero-based indices: " + "; ".join(issues))
    return resolved


def _writer_handoff(project, snapshot, role_name) -> str | None:
    """Resolve a typed writer handoff without judging its progress.

    Returns the pinned continuation step for valid structure, or None for
    malformed/unbound structure. Repeated steps and progress signals do not
    gate readiness; the daemon enforces its declared spacing between runs.
    Reads at most one parent and changes no authority.
    """
    roles = getattr(project.config, "roles", None)
    role_config = roles.get(role_name) if isinstance(roles, dict) else None
    if role_config is None or getattr(role_config, "workspace", None) != "write":
        return None
    try:
        if not recorded_finish_effects(snapshot)["continuation"]:
            return None
    except Denied:
        return None
    step_value = snapshot.get("next_step")
    if step_value is None:
        return None
    try:
        step = validate_next_step(step_value)
    except (Denied, OSError, ValueError):
        return None
    parent_id = snapshot.get("parent")
    if not parent_id or parent_id == snapshot.get("id"):
        return None
    try:
        project.snapshots.get(parent_id)
    except (Denied, OSError, ValueError):
        return None
    return step


def _writer_next_task(project, snapshot, role_name) -> str | None:
    """Resolve one durable writer handoff from the exact published parent pair."""
    return _writer_handoff(project, snapshot, role_name)


def _bare_wait_work_denial(context):
    """Apply bare-wait policy only to a complete canonical ready inventory."""
    if "work_items_transition" not in context.role.capabilities:
        return None
    inventory = getattr(context, "finish_ready_inventory", None)
    if (not isinstance(inventory, dict) or inventory.get("status") != "observed"
            or inventory.get("coverage_complete") is not True):
        return ("Bare writer wait refused because role-ready work inventory is unknown or "
                "incomplete; continue or resolve the work-item read before parking")
    total, items = inventory.get("total"), inventory.get("items")
    if (type(total) is not int or not isinstance(items, list) or len(items) != total
            or any(not isinstance(item, dict) or not isinstance(item.get("id"), str)
                   or item.get("holder") not in (None, context.role.name) for item in items)):
        return "Bare writer wait refused because role-ready work inventory is malformed"
    if not total or context.role.ready_work_bare_wait == "allow":
        return None
    role_name = context.role.name
    held = sum(item.get("holder") == role_name for item in items)
    unheld = total - held
    first = ", ".join(item["id"] for item in items[:3])
    suffix = f" (+{total - 3} more)" if total > 3 else ""
    return (f"Bare writer wait refused by ready_work_bare_wait=refuse with {held} held "
            f"and {unheld} unheld ready "
            f"item(s) [{first}{suffix}]: finish with continue, or first block/defer each "
            "ready item (held: move to blocked with a concrete wait, or to done/dropped)")


def _bare_wait_refusal(subject):
    return (f"Bare writer wait refused with {subject}: use a timed wait while external "
            "evidence is pending or continue working")


def _bare_wait_external_denial(context):
    """Require retained terminal evidence for each exact dispatched batch."""
    try:
        if "work_items_transition" not in context.role.capabilities:
            return None
        role_name = context.role.name
        cause = reviews.publication_state(context).get("cause")
        if cause == "approved_queued":
            return ("Bare writer wait refused with an approved_queued publication: "
                    "publication_ci does not wake on receipt. Finish with a timed wait")
        if cause != "published":
            return None
        code_digest = (context.snapshot or {}).get("code_digest")
        if not isinstance(code_digest, str) or not code_digest:
            return _bare_wait_refusal("published CI receipt identity is unavailable")
        from .publication import Publication
        page = Publication.list_receipts(
            context.project.root, code_digest=code_digest, limit=1,
            policy=getattr(context.config, "publication_evidence", None))
        pubs = (page or {}).get("publications") or []
        if not pubs:
            return _bare_wait_refusal("published CI receipt could not be revalidated")
        receipt = pubs[0]
        publication_id = receipt.get("publication_id")
        published_sha = receipt.get("published_sha")
        if (not isinstance(role_name, str) or not role_name
                or not isinstance(publication_id, str) or not publication_id
                or not isinstance(published_sha, str) or not published_sha):
            return _bare_wait_refusal("published CI receipt identity is malformed")
        from mizu_development.ci_requests import CiRequests
        requests = CiRequests(context.project.root, getattr(context.config, "ci_requests", None))
        batches = requests.exact_batches(publication_id, published_sha)
        if batches is None:
            return _bare_wait_refusal("published CI has unknown or incomplete exact request coverage")
        for batch in batches:
            if batch["state"] == "not_dispatched":
                continue
            if ci_waits.terminal_request_batch(batch):
                continue
            return _bare_wait_refusal(
                "published CI lacks complete terminal evidence for every dispatched run")
        return None
    except Exception:
        return _bare_wait_refusal(
            "complete published CI request evidence is unestablished")


class ContextFinishMixin:
    def _handoff_refusal(self, reason: str) -> str:
        """Name the invalid handoff and the resolved finish-effect contract."""
        config = self.project.config
        roles = getattr(config, "roles", None)
        role = roles.get(self.role.name) if isinstance(roles, dict) else None
        role = role or self.role
        outcomes = tuple(role.finish_outcomes)
        return (f"Next-step handoff unavailable: {reason}. "
                + _writer_continuation_contract(outcomes, config, role))

    def _finish_only(self) -> bool:
        """Whether this unit made no tool call other than finish."""
        from .run_health import finish_only_activity
        try:
            return finish_only_activity(self.activity_summary())
        except Exception:
            return False

    def _record_writer_finish_facts(self, finished):
        """Keep read order: held facts, continuation parent, then ready page."""
        from mizu_development import finish

        roles = getattr(self.config, "roles", {})
        role = roles.get(self.role.name) if isinstance(roles, dict) else None
        role = role or self.role
        finish.record_held_facts(self, role, roles)
        self._validate_writer_handoff(finished)
        finish.record_ready_inventory(self)

    def _validate_writer_handoff(self, finished):
        """Require a readable parent and typed step only for a continuation."""
        if "bound" in finished or not finished["finish_effects"]["continuation"]:
            return
        try:
            self.project.snapshots.get(self.snapshot["id"])
        except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError,
                KeyError, AttributeError, RecursionError):
            raise Denied(self._handoff_refusal("published parent snapshot is missing or malformed")) from None
        step = finished.get("next_step")
        if step is None:
            raise Denied(self._handoff_refusal("no next_step was given"))
        try:
            validate_next_step(step)
        except (Denied, OSError, ValueError, TypeError):
            raise Denied(self._handoff_refusal("next_step is malformed")) from None

    def _op_finish(self, args: dict) -> dict:
        if "finish_effects" in args:
            raise Denied("finish_effects is host-recorded at seal, not model-supplied")
        if args["outcome"] not in self.role.finish_outcomes:
            raise Denied(f"Role {self.role.name} does not allow finish outcome {args['outcome']!r}")
        if not args["summary"].strip():
            raise Denied("A nonempty work summary is required")
        effects = outcome_effects(self.config, self.role)
        seal = BOUND_OUTCOME if self.bound_hit is not None else args["outcome"]
        if ("next_step" in args
                or (self.role.workspace == "write"
                    and args["outcome"] in effects.continuation)):
            validate_next_step(args.get("next_step"))
        review = reviews.finish(self, args["review_verdict"]) if "review_verdict" in args else None
        raw_handles = args.get("ack_events", [])
        routed_failures = {event["ack_token"]: event
                           for event in getattr(self, "failure_events", ())}
        held_facts = {event["ack_token"]: event
                      for event in getattr(self, "held_fact_events", ())}
        ci_tokens = {entry.ack_token for entry in self.ci_wait_manifest}
        proposal_tokens = {entry.ack_token for entry in self.proposal_wait_manifest}
        delivered = (routed_failures.keys() | held_facts.keys()
                     | ci_tokens | proposal_tokens | self.message_acks.delivered)
        tokens = _resolve_ack_handles(self, raw_handles, delivered)
        if "ack_events" in args:
            args = {**args, "ack_events": tokens}
        selected_ci = [token for token in tokens if token in ci_tokens]
        if selected_ci:
            ci_waits.validate_selection(self, selected_ci)
        selected_proposal = [token for token in tokens if token in proposal_tokens]
        if selected_proposal:
            proposal_waits.validate_selection(self, selected_proposal)
        for token in tokens:
            if token in routed_failures:
                failure_events.acknowledgement_payload(
                    self.role.name, routed_failures[token])
            elif token in held_facts:
                held_fact_events.acknowledgement_payload(
                    self.role.name, held_facts[token])
        if args.get('wait_for_check'):
            if 'check_job' not in self.role.capabilities or args['outcome'] not in effects.waiting:
                raise Denied('Check wait requires check_job and a configured waiting outcome')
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
            if (args["outcome"] in effects.terminal or seal in effects.terminal) and not (
                    self.verification and self.verification["passed"]):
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
        explicit_wait = args.get("wait_seconds")
        if explicit_wait is not None:
            wait = min(explicit_wait, self.config.limits.maximum_wait_seconds)
            if (self.role.workspace == "write" and seal in effects.waiting
                    and not args.get("ack_events") and "wait_for_check" not in args
                    and self._finish_only()):
                # A unit that did nothing but finish established nothing new, so
                # it earns no deadline beyond the default: the persistent-session
                # reaction rules act at admission, and a multi-hour park would
                # postpone them. Waits that consume a delivered fact or name a
                # check keep their requested deadline.
                wait = min(wait, self.config.limits.default_wait_seconds)
        elif args.get("wait_for_check"):
            wait = min(self.config.limits.default_wait_seconds,
                       self.config.limits.maximum_wait_seconds)
        else:
            # No named instant: the wait parks for a wake (messages, events,
            # operator) with no deadline; never an invented default delay.
            wait = 0
        if self.bound_hit is not None:
            args = {**args, "outcome": seal, "bound": self.bound_hit}
        # Host-recorded effective effects at action: the seal outcome resolved
        # under the sealing role's current configuration. Never model-supplied.
        args = {**args, "finish_effects": effects.pin(seal)}
        if self.role.workspace == "write":
            from mizu_development import open_pages
            self._record_writer_finish_facts(args)
            if (seal in effects.waiting and "wait_seconds" not in args
                    and "wait_for_check" not in args):
                work_denial = _bare_wait_work_denial(self)
                if work_denial is not None:
                    raise Denied(work_denial)
                external = _bare_wait_external_denial(self)
                if external is not None:
                    raise Denied(external)
            if args["finish_effects"]["waiting"]:
                args["wait_liveness"] = open_pages._writer_wait_liveness(
                    self.project, self.role, releases=releases)
        self.close_exec()
        # State is optional for readers; persist its protocol default so run
        # lifecycle records and immutable review snapshots agree.
        finished = {"state": "", **args, "wait_seconds": wait, "recorded_at": now()}
        if review is not None and self.bound_hit is None:
            finished["review"] = review
        write_json(self.run_dir / "finish-intent.json", finished)
        self.finished = finished
        return {"sealed": True}
