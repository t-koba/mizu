"""Own unit-finish validation, acknowledgement selection and writer handoff."""
from __future__ import annotations

from . import (check_jobs, ci_waits, failure_events, held_fact_events,
               proposal_waits, reviews)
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


def _writer_handoff(project, snapshot, role_name):
    """Resolve a typed writer handoff without judging its progress.

    Returns ``(step, None)`` for a pinned continuation and valid next step, or
    ``(None, reason)`` for malformed/unbound structure. Repeated steps and
    progress signals do not gate readiness; the daemon enforces its declared
    spacing between runs. Reads at most one parent and changes no authority.
    """
    roles = getattr(project.config, "roles", None)
    role_config = roles.get(role_name) if isinstance(roles, dict) else None
    if role_config is None or getattr(role_config, "workspace", None) != "write":
        return None, "role is not writable"
    try:
        if not recorded_finish_effects(snapshot)["continuation"]:
            return None, "outcome has no recorded continuation effect"
    except Denied as exc:
        return None, str(exc)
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


def _held_bare_wait_items(project, role):
    """Return ``(held, unheld, candidates)`` for a bare-wait refusal.

    Returns empty ready/candidate lists when the sealing role holds no actionable
    ready work (including when it lacks the ``work_items_transition`` grant), or None when
    the work state is unreadable. Only actionable-ready counts are returned,
    so the refusal message names exactly the items that block parking.

    Grant gate (review 1263): the exact predicate shared with
    ``mizu_development.open_pages._ready_page`` -- ``"work_items_transition"
    in role.capabilities``. A writable role with only ``work_items_read``
    (for example the example ``maintainer`` role) cannot block, defer or claim
    work, so a bare wait always parks regardless of ``ready_work_bare_wait``.

    Readiness gate (review 1264, fix 1267): the canonical predicate shared with
    ready-work -- ``mizu_development.open_pages.ReadySelection.project``,
    which applies ``waits.visible_to_role`` plus ``waits.liveness``. Held
    ``doing`` rows with ``pending``/``unknown``/``receipt_bound`` waits are
    not ready and never refuse; held ``doing`` rows with no wait or a ``due``
    wait, held/unheld ``open`` rows that project as ready, and held
    ``blocked`` rows that project as ready, do refuse. A held ``blocked``
    ``code_change`` wait pending with ``self_resolvable=sole_writer_*`` for
    its sole writer is canonical ready work (the only actor who can advance
    it), so it refuses; the same wait pending without sole actionability
    (another writer exists) and a pending CI wait without holder-only
    absence stay not ready and park. REUSE: the single
    ``current_items(statuses=("open", "doing", "blocked"), holder=...,
    include_unheld=True)`` read supplies the same candidate set the canonical
    ready path evaluates (``ready_index.dynamic``/``_active_rows`` include
    blocked remaining waits; ``ReadySelection.project`` already decides
    blocked eligibility via ``waits.liveness``), so no readiness predicate is
    duplicated here: each candidate is kept only when the shared
    ``ReadySelection.project`` predicate reports it ready, then split into
    held doing/open/blocked rows and unheld open rows. Status-only membership
    would over-refuse pending/unknown waiters. ``mizu_development.open_pages``
    imports only ``mizu.errors``/``mizu.fs`` and sibling development modules,
    never ``mizu.unit_finish``, so the function-local import adds no layering
    cycle.
    An unreadable store returns None and does not block parking: the writer
    seal path tolerates unreadable work state elsewhere
    (``finish.record_ready_inventory`` keeps an unknown inventory and
    ``open_pages._writer_wait_liveness`` returns unknown), so an index failure
    stays fail-open here and is observed as unknown readiness rather than a
    refusal.
    """
    role_name = getattr(role, "name", role)
    caps = getattr(role, "capabilities", ())
    if isinstance(role, str):
        try:
            roles = getattr(getattr(project, "config", None), "roles", None)
            resolved = roles.get(role) if isinstance(roles, dict) else None
            caps = getattr(resolved, "capabilities", ()) or ()
        except (AttributeError, TypeError, KeyError):
            caps = ()
    try:
        if "work_items_transition" not in (caps or ()):
            return [], [], []
    except TypeError:
        return [], [], []
    try:
        items = project.work_items.current_items(
            statuses=("open", "doing", "blocked"), holder=role_name, include_unheld=True)
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
            AttributeError, RecursionError):
        return None
    try:
        from mizu_development.open_pages import ReadySelection
    except (ImportError, AttributeError, ValueError):
        return None
    try:
        store = project.work_items
        try:
            lookup = getattr(store, "writer_roles_lookup", None)
            writer_roles = lookup() if lookup is not None else None
        except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
                AttributeError, RecursionError):
            writer_roles = None
        try:
            hints = store._ci_unreachable_hints(role_name=role_name)
        except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
                AttributeError, RecursionError):
            hints = {}
        selection = ReadySelection(store, role_name=role_name,
                                   writer_roles=writer_roles, ci_unreachable=hints)
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
            AttributeError, RecursionError):
        return None
    try:
        held, unheld = [], []
        for item in items:
            if not isinstance(item, dict):
                continue
            try:
                if selection.project(item) is None:
                    continue
            except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
                    AttributeError, RecursionError):
                continue
            status, holder = item.get("status"), item.get("holder")
            if holder == role_name and status in ("open", "doing", "blocked"):
                held.append(item)
            elif holder is None and status == "open":
                unheld.append(item)
    except (AttributeError, TypeError, KeyError):
        return None
    return held, unheld, items


def _bare_wait_external_denial(context, items):
    """Refuse bare waits without a wake route for pending published work.

    Runs after the ready-work query; an unreadable candidate inventory still
    cannot establish a wake route. ``approved_queued`` always refuses: a
    ``publication_ci`` notice is non-terminal and cannot wake the
    holder at receipt time. After publication, only a proven no-request or
    no-dispatch CI state is inactive. A run binding is not terminal evidence;
    unresolved or unknown state requires a matching held ``ci`` wait. A
    resolved request may also park when its snapshot author has a retained
    terminal CI fact for the exact published snapshot. ``items`` is the same
    current-state read used for ready work, so the check adds no scan.
    """
    try:
        if "work_items_transition" not in context.role.capabilities:
            return None
        role_name = context.role.name
        cause = reviews.publication_state(context).get("cause")
        if cause == "approved_queued":
            return ("Bare writer wait refused by ready_work_bare_wait=refuse with an "
                    "approved_queued publication: a publication_ci wait does not wake on receipt. "
                    "Finish with a timed wait or set ready_work_bare_wait=allow for this role")
        if cause != "published":
            return None
        code_digest = (context.snapshot or {}).get("code_digest")
        if not isinstance(code_digest, str) or not code_digest:
            return None
        from .publication import Publication
        page = Publication.list_receipts(
            context.project.root, code_digest=code_digest, limit=1,
            policy=getattr(context.config, "publication_evidence", None))
        pubs = (page or {}).get("publications") or []
        if not pubs:
            return None
        receipt = pubs[0]
        publication_id = receipt.get("publication_id")
        published_sha = receipt.get("published_sha")
        if (not isinstance(role_name, str) or not role_name
                or not isinstance(publication_id, str) or not publication_id
                or not isinstance(published_sha, str) or not published_sha):
            return None
        from .ci_requests import CiRequests
        store = CiRequests(context.project.root, getattr(context.config, "ci_requests", None))
        try:
            exact = store.exact_request_state(publication_id, published_sha)
            state = exact.get("state") if isinstance(exact, dict) else None
        except Exception:
            state = None
        if state in ("not_requested", "not_dispatched"):
            return None
        snapshot_id = (context.snapshot or {}).get("id")
        if (state == "resolved" and isinstance(snapshot_id, str)
                and receipt.get("snapshot_id") == snapshot_id
                and held_fact_events.terminal_ci_for_publication(
                    context.project, role_name, snapshot_id, publication_id)):
            return None
        if isinstance(items, (list, tuple)):
            for item in items:
                if (isinstance(item, dict) and item.get("holder") == role_name
                        and item.get("status") in ("open", "doing", "blocked")):
                    wait = item.get("wait")
                    if (isinstance(wait, dict) and wait.get("kind") == "ci"
                            and wait.get("publication_id") == publication_id):
                        return None
        subject = "published CI without terminal evidence and no matching ci wait"
        return (f"Bare writer wait refused by ready_work_bare_wait=refuse with {subject}: "
                "block an item with a matching ci typed wait, finish with a timed wait, "
                "or set ready_work_bare_wait=allow for this role")
    except Exception:
        return None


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
            if (seal in effects.waiting and "wait_seconds" not in args
                    and "wait_for_check" not in args):
                policy = getattr(self.role, "ready_work_bare_wait", "refuse")
                if policy not in ("refuse", "allow"):
                    policy = "refuse"
                if policy == "allow":
                    pass
                else:
                    found = _held_bare_wait_items(self.project, self.role)
                    if found is None:
                        external = _bare_wait_external_denial(self, None)
                        if external is not None:
                            raise Denied(external)
                    else:
                        held, unheld, candidates = found
                        if held or unheld:
                            shown = [*held, *unheld]
                            first = ", ".join(item["id"] for item in shown[:3])
                            suffix = (f" (+{len(shown) - 3} more)"
                                      if len(shown) > 3 else "")
                            raise Denied(
                                f"Bare writer wait refused by ready_work_bare_wait=refuse "
                                f"with {len(held)} held and {len(unheld)} unheld ready "
                                f"item(s) [{first}{suffix}]: finish with continue, or first "
                                f"block/defer each ready item (held: move to blocked with a "
                                f"concrete wait, or to done/dropped), or set "
                                f"ready_work_bare_wait=allow for this role")
                        external = _bare_wait_external_denial(self, candidates)
                        if external is not None:
                            raise Denied(external)
        explicit_wait = args.get("wait_seconds")
        if explicit_wait is not None:
            wait = min(explicit_wait, self.config.limits.maximum_wait_seconds)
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
