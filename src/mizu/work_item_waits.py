"""Observable wait normalization and read-only liveness; no registration."""
from __future__ import annotations

import datetime as dt
from functools import cache

from .errors import (Busy, ConfigError, Denied, LimitExceeded,
                     MissingPublicationPrerequisite, MissingPublicationReceipt)
from .smoke_refs import validate_refs
from .fs import DIGEST, canonical, digest, now

PUBLISHED_CONTENT_KIND = "code_change"
EVALUATED_KINDS = frozenset({PUBLISHED_CONTENT_KIND, "ci", "publication_ci",
                             "object_resolved", "proposal_merged"})


def subscribed(settings, action):
    return settings.get("published_content_change", {}).get(action) is True


def published_digest(snapshot):
    value = snapshot.get("code_digest") if isinstance(snapshot, dict) else None
    if not isinstance(value, str) or not DIGEST.fullmatch(value):
        raise ValueError("No published code digest")
    return value


def current_snapshot_once(store):
    """One lazy advisory observation per page or reconciliation, including failure."""
    @cache
    def current():
        try:
            return store.snapshots.get()
        except (Busy, ConfigError, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, RecursionError):
            return None  # published_digest rejects unavailable observations

    return current


def published_content_due(wait, snapshot):
    """Compare the stored baseline with a caller-selected current or exact binding."""
    return wait["digest"] != published_digest(snapshot)


def evaluated(wait) -> bool:
    """Whether the product evaluates this stored wait's kind (and subject)."""
    if not isinstance(wait, dict) or wait.get("kind") not in EVALUATED_KINDS:
        return False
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


def _normalize_wait(wait, baseline=None) -> dict | None:
    """Normalize a raw work-item wait; capture the code baseline only on creation."""
    if wait is None:
        return None
    if not isinstance(wait, dict) or wait.get("kind") != PUBLISHED_CONTENT_KIND:
        raise Denied(f"Unsupported wait; supported kinds: {PUBLISHED_CONTENT_KIND}")
    if set(wait) - {"kind"}:
        raise Denied("A code_change wait takes no fields")
    try:
        baseline = baseline()
    except (OSError, ValueError, TypeError, AttributeError):
        raise Denied("A code_change wait needs a published snapshot baseline")
    return {"kind": PUBLISHED_CONTENT_KIND, "digest": baseline}


#: Bound of a stored wait the product no longer evaluates.
MAX_INERT_WAIT_BYTES = 4096


def _stored_wait(value) -> dict:
    """Validate normalized observable waits without rebasing code evidence."""
    if not isinstance(value, dict):
        raise Denied("Blocked work items require a structured wait")
    kind = value.get("kind")
    if not isinstance(kind, str):
        raise Denied("Invalid stored work-item wait")
    # Only a live work-item subject is authorized as an evaluated wait. A
    # retired object subject is inert stored history: keep it bounded and
    # replayable without resubscribing, while the creation path
    # still validates new work-item waits strictly.
    if kind == "object_resolved" and evaluated(value):
        from .object_waits import normalize
        return normalize(value)
    if kind == PUBLISHED_CONTENT_KIND:
        baseline = value.get("digest")
        if set(value) != {"kind", "digest"} or not isinstance(baseline, str) or not DIGEST.fullmatch(baseline):
            raise Denied("Invalid stored code-change wait")
        return value
    if not evaluated(value):
        try:
            if len(canonical(value)) > MAX_INERT_WAIT_BYTES:
                raise Denied("Stored work-item wait exceeds its bound")
        except (TypeError, ValueError, RecursionError) as exc:
            raise Denied("Invalid stored work-item wait") from exc
        return value
    normalized = normalize_wait(value)
    if value != normalized:
        raise Denied("Invalid normalized work-item wait")
    return normalized


def normalize_wait(wait, baseline=None):
    refs = wait.get("smoke_refs") if isinstance(wait, dict) else None
    raw = {k: v for k, v in wait.items() if k != "smoke_refs"} if isinstance(wait, dict) else wait
    result = _normalize_wait(raw, baseline)
    if refs is not None:
        result = {**result, "smoke_refs": validate_refs(refs)}
    elif isinstance(wait, dict) and "smoke_refs" in wait:
        validate_refs(refs)
    return result


def stored_wait(value):
    refs = value.get("smoke_refs") if isinstance(value, dict) else None
    raw = {k: v for k, v in value.items() if k != "smoke_refs"} if isinstance(value, dict) else value
    if not evaluated(raw):
        return _stored_wait(value)
    result = _stored_wait(raw)
    if refs is not None:
        result = {**result, "smoke_refs": validate_refs(refs)}
    elif isinstance(value, dict) and "smoke_refs" in value:
        validate_refs(refs)
    return result


def blocked_start(since, record):
    """One wait episode ends only at an explicit open revision."""
    if record["status"] == "open":
        return None
    if record["status"] == "blocked":
        return since or record["updated_at"]
    return since


def blocked_age(item):
    since = item.get("blocked_since")
    age = (None if since is None else max(0, int(
        (dt.datetime.fromisoformat(now()) - dt.datetime.fromisoformat(since)).total_seconds())))
    return {"blocked_since": since, "blocked_age_seconds": age}


def ci_wait_identity(item) -> str:
    """Bounded key binding a CI liveness hint to one exact wait episode.

    The record revision and the stored wait are part of the key, so a hint
    gathered before a lock can never answer for a changed waiter.
    """
    try:
        return digest(canonical([item["id"], item["rev"], item.get("wait")]))
    except (KeyError, TypeError, ValueError, RecursionError, AttributeError):
        return ""


def liveness(store, wait, snapshot, *, item=None, writer_roles=None, ci_unreachable=None):
    observed = _liveness(store, wait, snapshot, item=item, writer_roles=writer_roles,
                         ci_unreachable=ci_unreachable)
    return observed if item is None else {**observed, **blocked_age(item)}


def _liveness(store, wait, snapshot, *, item=None, writer_roles=None, ci_unreachable=None) -> dict:
    """Read-only work replanning evidence, never completion authority.

    Work-item subjects follow the target's current status. CI waits use only
    their receipt-bound routes when a current item is supplied (readiness);
    generic diagnostics leave them receipt_bound. A stored wait of a kind the
    product no longer evaluates is ``unknown``. Unsafe or inconsistent
    observations are unknown.
    """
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
            # A pinned manifest is never a retention root; once reclaimed, no
            # later fact can satisfy the wait. Check before normalization,
            # which itself reads that manifest to validate the bound digest.
            if (item["status"] not in ("blocked", "doing") or not item["holder"]
                    or item["wait"] != wait):
                raise Denied("Terminal readiness requires the current held waiter")
            from . import ci_waits
            # A recorded terminal result resolves from the stored code digest
            # and branch without the pinned manifest, and is stronger than a
            # reclaimed manifest: the wait is satisfied, not impossible. A
            # failed read propagates to the outer handler, as it does when the
            # manifest is present, so an unknown cannot become an impossibility.
            observed = ci_waits.terminal_evidence(store, item)
            if observed is not None:
                return terminal_result(observed)
            return result("impossible", "pinned_snapshot_not_retained")
        wait = store._stored_wait(wait)
        kind = wait["kind"]
        if kind in ("ci", "publication_ci"):
            if item is None:
                return result("receipt_bound", f"{kind}_receipt_route")
            if (item["status"] not in ("blocked", "doing") or not item["holder"]
                    or item["wait"] != wait):
                raise Denied("Terminal readiness requires the current held waiter")
            from . import ci_waits
            observed = ci_waits.terminal_evidence(store, item)
            if observed is None:
                # Locked callers pass hints gathered before the lock: only
                # look them up, never run the adapter while records.lock is
                # held. An unlocked reader keeps the direct query.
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
            from . import proposal_waits
            observed = proposal_waits.evidence(store, item)
            if observed is None:
                return result("pending", "proposal_evidence_absent")
            envelope, computed = observed
            return {**result("terminal", "receipt_route_terminal"), "outcome": envelope["payload"]["state"],
                    "evidence": {"record_digest": computed or digest(canonical(envelope))}}
        if kind == "object_resolved":
            from .object_waits import work_item_state
            state, reason = work_item_state(store, wait["subject"])
            return result(state, reason)
        if snapshot is None:
            snapshot = store.snapshots.get()
        elif callable(snapshot):
            snapshot = snapshot()
        try:
            due = published_content_due(wait, snapshot)
        except ValueError:
            return result("unknown", "snapshot_unavailable")
        if (not due and holder is not None and writer_roles == {holder}
                and subscribed(store.wait_settings(), "sole_writer_actionable")):
            self_resolvable = "sole_writer_code_change"
        return result("due" if due else "pending", "condition_met" if due else "condition_pending")
    except MissingPublicationPrerequisite:
        return result("unknown", "publication_prerequisite_missing")
    except MissingPublicationReceipt:
        return result("unknown", "publication_receipt_missing")
    except (Busy, ConfigError, Denied, OSError, ValueError, TypeError, AttributeError, KeyError, LimitExceeded, RecursionError):
        return result("unknown", "unreadable")
