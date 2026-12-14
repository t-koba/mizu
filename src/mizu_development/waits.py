"""Authoritative work-item wait grammar, registration, validation and readiness.

Single owner for every wait kind the product evaluates. Fresh waits are
registered under the caller's locks; stored waits are validated without
rebasing evidence; readiness is read-only liveness. Inert history stays
bounded and replayable without resubscribing.
"""
from __future__ import annotations

import datetime as dt
from functools import cache

from mizu.errors import (Busy, ConfigError, Denied, LimitExceeded,
                         MissingPublicationPrerequisite, MissingPublicationReceipt)
from mizu.fs import canonical, digest, now
from mizu.smoke_refs import validate_refs
from . import published_waits, queue_reply_waits

#: All evaluated wait kinds, in tool-schema order.
KINDS = (*published_waits.TABLE, "object_resolved", "ci",
         "publication_ci", "proposal_merged", queue_reply_waits.KIND)
TOOL_HELP = published_waits.TOOL_HELP


def current_snapshot_once(store):
    """One lazy advisory observation per page or reconciliation, including failure."""
    @cache
    def current():
        try:
            return store.snapshots.get()
        except (Busy, ConfigError, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, RecursionError):
            return None

    return current


def evaluated(wait) -> bool:
    """Whether the product evaluates this stored wait's kind (and subject)."""
    if not isinstance(wait, dict) or wait.get("kind") not in KINDS:
        return False
    if wait["kind"] == queue_reply_waits.KIND:
        return queue_reply_waits.bound(wait)
    if wait["kind"] == "object_resolved":
        subject = wait.get("subject")
        return isinstance(subject, dict) and subject.get("type") == "work_item"
    return True


def visible_to_role(item, role_name) -> bool:
    """Whether a named role may see this item's readiness in a bounded page."""
    if role_name is None:
        return True
    if item["status"] == "open":
        return item.get("holder") in (None, role_name)
    return item.get("holder") == role_name or (
        item["status"] == "blocked" and item.get("holder") is None)


def split_wait(wait):
    """Keep independent smoke pins out of strict request validators."""
    if not isinstance(wait, dict):
        raise Denied("Unsupported wait; expected a structured wait")
    if "smoke_refs" not in wait:
        return wait, {}
    raw = wait.copy()
    return raw, {"smoke_refs": validate_refs(raw.pop("smoke_refs"))}


#: Bound of a stored wait the product no longer evaluates.
MAX_INERT_WAIT_BYTES = 4096


def stored(store, value, *, item=None) -> dict:
    """Validate a normalized stored wait, with smoke pins reattached.

    ``store`` is the owning WorkItems (or None for storeless seed checks).
    Kinds that need receipts, snapshots or history require a store and raise
    when it is absent. Inert history is bounded and returned unchanged.
    """
    if not evaluated(value):
        if not isinstance(value, dict):
            raise Denied("Blocked work items require a structured wait")
        kind = value.get("kind")
        if not isinstance(kind, str):
            raise Denied("Invalid stored work-item wait")
        try:
            if len(canonical(value)) > MAX_INERT_WAIT_BYTES:
                raise Denied("Stored work-item wait exceeds its bound")
        except (TypeError, ValueError, RecursionError) as exc:
            raise Denied("Invalid stored work-item wait") from exc
        return value
    wait = _normalize(store, value, stored=True, item_id=None)
    if item is not None and wait["kind"] == queue_reply_waits.KIND:
        holder = item.get("holder")
        if (item.get("status") != "blocked" or not holder or item.get("actor") != holder
                or wait["responder"] == f"role:{holder}"):
            raise Denied("Invalid blocked queue-reply holder")
    return wait


def register(store, wait, *, item_id: str, actor=None, holder=None, status=None) -> dict:
    """Register a fresh wait under the caller's locks."""
    return _normalize(store, wait, stored=False, item_id=item_id, actor=actor, holder=holder, status=status)


def _normalize(store, wait, *, stored, item_id, actor=None, holder=None, status=None):
    raw, pins = split_wait(wait)
    kind = raw.get("kind")
    if kind not in KINDS:
        raise Denied("Unsupported wait kind")
    if kind in published_waits.TABLE:
        result = (published_waits.stored(raw) if stored else published_waits.register(
            raw, settings=store.wait_settings(), snapshots=store.snapshots))
    elif kind == "object_resolved":
        from mizu import object_waits
        result = object_waits.normalize(raw)
        if not stored:
            object_waits.require_acyclic(store, item_id, result["subject"])
    elif kind == queue_reply_waits.KIND:
        if stored:
            result = queue_reply_waits.stored(raw)
        else:
            result = queue_reply_waits.register(store, raw, actor=actor, holder=holder, status=status)
    elif store is None:
        raise Denied("Invalid stored work-item wait")
    elif kind == "proposal_merged":
        from mizu import proposal_waits
        if not stored and not (store.vcs.get("poll_enabled") and store.vcs.get("poll_proposals_enabled")
                               and store.vcs.get("command")):
            raise Denied("Proposal waits require proposal polling, an adapter and a queue")
        result = proposal_waits.normalize(store, raw, stored=stored)
    else:
        from mizu import ci_waits
        if not stored and not (store.vcs.get("poll_enabled") and store.vcs.get("command")):
            raise Denied("CI waits require automatic VCS polling and an adapter")
        if kind == "publication_ci":
            result = ci_waits.normalize_publication(
                raw, snapshots=store.snapshots, stored=stored,
                branch=None if stored else store.vcs.get("ci_branch"))
        else:
            result = ci_waits.normalize(store.root, raw, stored=stored)
    return {**result, **pins}


def needs_publication_lock(wait) -> bool:
    """Whether registering this fresh wait takes the publication lock."""
    return (isinstance(wait, dict)
            and wait.get("kind") in ("publication_ci", *published_waits.TABLE))


def blocked_since(record):
    if record["rev"] == 1:  # Imported seeds may start blocked.
        return record["updated_at"] if record["status"] == "blocked" else None
    return record["blocked_since"]


def blocked_start(previous, record):
    """One wait episode ends only at an explicit open revision."""
    if record["status"] == "open":
        return None
    since = blocked_since(previous)
    if record["status"] == "blocked":
        return since or record["updated_at"]
    return since


def blocked_age(since):
    age = (None if since is None else max(0, int(
        (dt.datetime.fromisoformat(now()) - dt.datetime.fromisoformat(since)).total_seconds())))
    return {"blocked_since": since, "blocked_age_seconds": age}


def ci_wait_identity(item) -> str:
    """Bounded key binding a CI liveness hint to one exact wait episode."""
    try:
        return digest(canonical([item["id"], item["rev"], item.get("wait")]))
    except (KeyError, TypeError, ValueError, RecursionError, AttributeError):
        return ""


_UNREADABLE = (Busy, ConfigError, Denied, OSError, ValueError, TypeError, AttributeError,
               KeyError, LimitExceeded, RecursionError)


def published_witness(store, kind, baseline, snapshot, holder, writer_roles):
    try:
        return published_waits.witness(kind, baseline, snapshot, holder=holder,
                                       writer_roles=writer_roles, settings=store.wait_settings())
    except _UNREADABLE:
        return "unknown", "unreadable", None


def liveness(store, wait, snapshot, *, item=None, writer_roles=None, ci_unreachable=None):
    observed = _liveness(store, wait, snapshot, item=item, writer_roles=writer_roles,
                         ci_unreachable=ci_unreachable)
    return observed if item is None else {**observed, **blocked_age(item.get("blocked_since"))}


def _liveness(store, wait, snapshot, *, item=None, writer_roles=None, ci_unreachable=None) -> dict:
    """Read-only work replanning evidence, never completion authority."""
    holder = item.get("holder") if item is not None else None
    self_resolvable = None

    def result(state, reason):
        return {"state": state, "reason": reason,
                "wait_kind": wait.get("kind") if isinstance(wait, dict) else None,
                **({"self_resolvable": self_resolvable}
                   if writer_roles is not None or self_resolvable is not None else {})}

    def terminal_result(observed):
        envelope, computed = observed
        event = envelope["payload"]
        outcome = event["conclusion"] if event["kind"] == "ci" else event["outcome"]["outcome"]
        return {**result("terminal", "receipt_route_terminal"), "outcome": outcome,
                "evidence": {"record_digest": computed or digest(canonical(envelope))}}

    try:
        if wait is None:
            return result("absent", "no_wait")
        if not evaluated(wait):
            return result("unknown", "unsupported_wait")
        if (isinstance(wait, dict) and wait.get("kind") == "publication_ci"
                and item is not None
                and store.snapshots.manifest_absent(wait.get("snapshot_id"))):
            if (item["status"] not in ("blocked", "doing") or not item["holder"]
                    or item["wait"] != wait):
                raise Denied("Terminal readiness requires the current held waiter")
            from mizu import ci_waits
            observed = ci_waits.terminal_evidence(store, item)
            if observed is not None:
                return terminal_result(observed)
            return result("impossible", "pinned_snapshot_not_retained")
        wait = stored(store, wait, item=item)
        kind = wait["kind"]
        if kind in ("ci", "publication_ci"):
            if item is None:
                return result("receipt_bound", f"{kind}_receipt_route")
            if (item["status"] not in ("blocked", "doing") or not item["holder"]
                    or item["wait"] != wait):
                raise Denied("Terminal readiness requires the current held waiter")
            from mizu import ci_waits
            observed = ci_waits.terminal_evidence(store, item)
            if observed is None:
                unreachable = (ci_waits.unreachable(store, item) if ci_unreachable is None
                               else ci_unreachable.get(ci_wait_identity(item)))
                if unreachable is not None:
                    return result("impossible", unreachable)
                if ci_waits.holder_only(store, item):
                    self_resolvable = "sole_requester_ci"
                return result("pending", "terminal_evidence_absent")
            return terminal_result(observed)
        if kind == "proposal_merged":
            if item is None:
                return result("receipt_bound", "proposal_receipt_route")
            if (item["status"] not in ("blocked", "doing") or not item["holder"]
                    or item["wait"] != wait):
                raise Denied("Terminal readiness requires the current held waiter")
            from mizu import proposal_waits
            observed = proposal_waits.evidence(store, item)
            if observed is None:
                return result("pending", "proposal_evidence_absent")
            envelope, computed = observed
            return {**result("terminal", "receipt_route_terminal"), "outcome": envelope["payload"]["state"],
                    "evidence": {"record_digest": computed or digest(canonical(envelope))}}
        if kind == "object_resolved":
            from mizu.object_waits import work_item_state
            state, reason = work_item_state(store, wait["subject"])
            return result(state, reason)
        if kind == queue_reply_waits.KIND:
            if not holder:
                return result("unknown", "invalid_holder")
            state, reason = queue_reply_waits.witness(store, wait, holder=holder)
            return result(state, reason)
        if kind not in published_waits.TABLE:
            return result("unknown", "unsupported_wait")
        if snapshot is None:
            snapshot = store.snapshots.get()
        elif callable(snapshot):
            snapshot = snapshot()
        state, reason, self_resolvable = published_witness(
            store, kind, wait[published_waits.TABLE[kind].baseline], snapshot, holder, writer_roles)
        return result(state, reason)
    except MissingPublicationPrerequisite:
        return result("unknown", "publication_prerequisite_missing")
    except MissingPublicationReceipt:
        return result("unknown", "publication_receipt_missing")
    except _UNREADABLE:
        return result("unknown", "unreadable")
