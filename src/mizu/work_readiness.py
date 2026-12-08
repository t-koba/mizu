"""Bounded ready-work observation and writer external-wait liveness.

This module owns the fail-closed ready-set probes and the source inventory that
tells a parked writer whether an external wait still has live evidence.
Runtime re-exports these helpers to preserve its established call seam.
"""
from __future__ import annotations

from . import ci_waits, prompt_sections
from .ci_requests import CiRequests, MAX_EXACT_REQUEST_IDS
from .config import wait_writer_roles
from .errors import Busy, Denied, LimitExceeded
from .fs import DIGEST
from .snapshot import validate_progress


def _has_ready_work(project, role=None) -> bool:
    """Ready-work existence from a filtered bounded ledger scan; errors close."""
    if role is not None and "work_items_transition" not in role.capabilities:
        return False
    try:
        return bool(project.work_items.page_ready(
            limit=1, **({"role_name": role.name} if role is not None else {}))["items"])
    except Exception:
        return False


def delivers_deadline_waits(role) -> bool:
    """Only writers that receive the ready-work page can consume deadline wakes."""
    return (getattr(role, "workspace", None) == "write"
            and "work_items_transition" in role.capabilities
            and "ready_work" in prompt_sections.included(role))


def _ready_work_observation(project, record, role=None, *, work_items=None) -> tuple[bool, bool, bool]:
    """Return ready-set change, presence and a new underlying wait fact.

    Current store/read or malformed progress errors close all three facts.
    The full signature is an observation only. Resolution wakes require an
    exact holder-owned proof token not recorded as delivered in prior progress;
    legacy progress starts with an empty receipt set, so an extant proof is
    surfaced once and then recorded by the next successful delivery. Deadline
    wakes use independent receipts for the current revision of each due item.
    An aggregate ready-set change neither authorizes nor renews either wake.
    """
    if role is not None and "work_items_transition" not in role.capabilities:
        return False, False, False
    try:
        previous = record.get("progress")
        if previous is not None:
            validate_progress(previous)
        store = project.work_items if work_items is None else work_items
        ready_args = {"limit": 1}
        deadline_delivery = delivers_deadline_waits(role)
        resolution_delivery = (role is not None and getattr(role, "workspace", None) == "write"
                              and {"work_order", "work_items_transition"} <= set(role.capabilities))
        if role is not None:
            scoped = previous if previous is not None and previous["role"] == role.name else {}
            ready_args.update(role_name=role.name,
                              _delivered_wait_resolution_tokens=scoped.get(
                                  "wait_resolution_tokens", []))
            if resolution_delivery and "wait_resolution_high_water" in scoped:
                ready_args["_wait_resolution_high_water"] = scoped["wait_resolution_high_water"]
            if deadline_delivery:
                ready_args["_delivered_deadline_waits"] = scoped.get("deadline_wait_delivery", {})
        page = store.page_ready(**ready_args)
        signature = page.get("signature")
        total = page.get("total")
        if (not isinstance(signature, str) or not DIGEST.fullmatch(signature)
                or type(total) is not int or total < 0):
            return False, False, False
        present = total > 0
        pending = page.get("_wait_resolution_pending", False)
        if type(pending) is not bool:
            return False, False, False
        if (previous is None or previous.get("ready_work_signature") is None
                or role is not None and previous["role"] != role.name):
            changed = present
        else:
            changed = signature != previous["ready_work_signature"]
        resolution_changed = (page.get("_wait_resolution_undelivered", False)
                              if resolution_delivery else False)
        deadline_changed = page.get("_deadline_wait_undelivered") if deadline_delivery else False
        if type(resolution_changed) is not bool or type(deadline_changed) is not bool:
            return False, False, False
        return changed, present, resolution_changed or deadline_changed
    except Exception:
        return False, False, False


def _ready_work_changed(project, record, role=None, *, work_items=None) -> bool:
    """Compare full role-eligible membership to the input actually delivered."""
    return _ready_work_observation(project, record, role, work_items=work_items)[0]


def _writer_wait_liveness(project, role, *, releases=()) -> bool | None:
    """True for external liveness, False when none remains, None when unknown."""
    return _writer_wait_sources(project, role, releases=releases)


def _writer_wait_sources(project, role, *, releases=()) -> bool | None:
    """Return external liveness from checks and pending waits.

    Holder-only waits are ordinary ready work through the ready set, never an
    external source here: the blocked-item status projection already reclassifies
    them as open, so only genuinely external pending waits can report liveness.
    CI request evidence is read by exact publication/SHA through its bounded
    index, using configured limits; this probe never scans the global request
    listing, calls an adapter, or infers remote completion. Incomplete inventories
    can prove positive liveness, never absence.
    """
    try:
        unknown = False
        external = False
        if "check_job" in role.capabilities:
            from .acceptance import discover
            jobs, invalid = discover(project)
            if any(job["role"] == role.name and job["id"] not in releases
                   and job["status"] in ("queued", "running") for job in jobs.values()):
                external = True
                return True
            unknown = bool(invalid)
        store = project.work_items
        writers = wait_writer_roles(project.config, project.roles)
        status = store.open_state_readonly(
            limit=project.config.limits.work_items_prompt, writer_roles=writers)
        blocked = status.get("blocked_work") if isinstance(status, dict) else None
        if not isinstance(blocked, dict) or not isinstance(blocked.get("items"), list):
            return None
        page_complete = (blocked.get("coverage_complete") is True
                         and blocked.get("truncated") is False
                         and blocked.get("diagnostic") is None)
        unknown |= not page_complete
        request_store = None
        request_states = {}
        for row in blocked["items"]:
            if row.get("holder") != role.name:
                continue
            kind = row.get("wait_kind")
            if row.get("state") == "unknown":
                unknown = True
                continue
            if kind in ("ci", "publication_ci"):
                if row.get("state") not in ("pending", "receipt_bound"):
                    continue
                item = store.get(row["id"])
                if (item["rev"] != row["rev"] or item["status"] != "blocked"
                        or item["holder"] != role.name or item["wait"]["kind"] != kind):
                    unknown = True
                    continue
                if ci_waits.terminal_evidence(store, item) is not None:
                    continue
                wait = ci_waits._resolved(store, item["wait"])
                if wait is None:
                    unknown = True
                    continue
                request_key = (wait["publication_id"], wait["sha"])
                if request_key not in request_states:
                    if request_store is None:
                        request_store = CiRequests(project.root, project.config.ci_requests)
                    request_states[request_key] = request_store.exact_request_state(*request_key)
                request_state = request_states[request_key]
                request_ids = (request_state.get("request_ids")
                               if isinstance(request_state, dict) else None)
                valid_request_state = (
                    isinstance(request_state, dict)
                    and set(request_state) == {"state", "request_ids", "truncated"}
                    and request_state.get("state") in {
                        "not_requested", "not_dispatched", "unresolved", "resolved", "unknown"}
                    and isinstance(request_ids, list)
                    and len(request_ids) <= MAX_EXACT_REQUEST_IDS
                    and len(set(request_ids)) == len(request_ids)
                    and type(request_state.get("truncated")) is bool
                    and all(isinstance(identity, str) and len(identity) == 64
                            and all(character in "0123456789abcdef" for character in identity)
                            for identity in request_ids))
                if (valid_request_state and request_state["state"] in ("unresolved", "resolved")
                        and request_ids):
                    return True
                # No local request or a non-spend/uncertain request is not proof
                # of remote inactivity; keep liveness unknown, never false.
                unknown = True
                continue
            if row.get("state") in ("pending", "receipt_bound"):
                external = True
                return True
        live = True if external else None if unknown else False
        return live
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
        return None
