"""Typed review receipts, bound by the host to the reviewed code digest.

The observed cursor keeps the reviewed input snapshot as evidence alongside
its immutable review-receipt snapshot. Only a validated typed receipt marks
that code reviewed for scheduling and publication; an observed attempt without
a verdict remains pending. A same-code successor needs no new verdict, while a
changed digest does. Neither prose nor queue messages are approval evidence.
"""
from __future__ import annotations

import time

from mizu import config
from mizu_development import author_notices
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.wake_evidence import is_current_observed_cursor
from mizu.fs import DIGEST, loads_finite, safe_read, write_json
from mizu_development.publication import Publication
from . import review_policy

#: Safety envelope for the small immutable receipt and existing observed cursor.
RECORD_BYTES = 4096


def authorized(role) -> bool:
    return "review_verdict" in role.capabilities and review_policy.eligible(role.workspace, role.capabilities)


def context_authorized(context) -> bool:
    return (authorized(context.role) and not getattr(context, "ephemeral", False)
            and context.role.name in context.project.roles)


def prompt(context) -> dict:
    allowed = context_authorized(context)
    return {"review_authority": {"authorized": allowed,
                                 "reviewed_snapshot": context.snapshot["id"] if allowed else None},
            "publication_state": publication_state(context)}


def finish_contract(config, role, *, can_wait):
    """The unbound reference manual includes every field; bound tools need a grant."""
    if role is not None and (config is None or not authorized(role)):
        return "", {}
    wait = can_wait and (role is None or "check_job" in role.capabilities)
    return (" With review_verdict, seal approve or changes_requested for this input snapshot. "
            "Only configured reviewers count for publication. A summary cannot approve."
            + (" Do not combine a verdict with wait_for_check." if wait else ""),
            {"review_verdict": {"type": "string", "enum": list(review_policy.VERDICTS)}})


def finish(context, args):
    if "review_verdict" not in args:
        return {}
    if not context_authorized(context):
        raise Denied("Review verdict requires the configured independent reviewer")
    if "wait_for_check" in args:
        raise Denied("Omit review_verdict with wait_for_check; review after the check resumes the role")
    review = review_policy.check({"verdict": args["review_verdict"], "reviewed_snapshot": context.snapshot["id"],
                                  "role": context.role.name, "run": context.run_dir.name})
    return {"review": review} if context.bound_hit is None else {}


def record(context, finished):
    """Create one immutable review snapshot and its create-only run receipt.

    Read-only runs normally update only their observed cursor. A review needs
    an immutable snapshot to bind the typed verdict, so this creates that single
    snapshot while retaining the ordinary reader wake/lifecycle metadata. The
    observed cursor commits it only after finalization succeeds. Return the
    author notification for delivery only after that commit.
    """
    review = finished.get("review")
    if review is None or finished.get("bound"):
        return None, None
    source = context.snapshot
    captured = {key: source[key] for key in ("files", "code_digest", "skipped", "bytes")}
    captured["review"] = review_policy.check(review)
    if (review["role"] != context.role.name or review["run"] != context.run_dir.name
            or review["reviewed_snapshot"] != source["id"]):
        raise Denied("Review does not bind this run and input snapshot")
    effects = config.recorded_finish_effects(finished)
    receipt = context.project.snapshots.create(
        captured, goal=context.goal, state=finished.get("state", ""),
        run=context.run_dir.name, outcome=finished["outcome"], summary=finished["summary"],
        wake_at=(time.time() + finished["wait_seconds"]
                 if (effects["waiting"] and finished.get("wait_seconds")) else None),
        wake_generation=context.wake_generation,
        next_step=finished.get("next_step"), parent=source["id"],
        author=context.role.name,
        finish_effects=effects)
    write_json(context.run_dir / "review.json",
               {"snapshot": receipt["id"], "review": review}, exclusive=True)
    return receipt, lambda: author_notices.emit(context.project, source, receipt)


def observation(snapshot, receipt) -> dict:
    """A review observes the input, never its own unpublished receipt."""
    if receipt is None:
        return {"snapshot": snapshot["id"], "code_digest": snapshot["code_digest"]}
    return {"snapshot": receipt["parent"], "code_digest": receipt["code_digest"],
            "review_receipt": receipt["id"], "review": receipt["review"]}


def cursor_review(project, expected_role: str, cursor, source):
    """Return the typed review validated for the source's code digest.

    expected_role is the host-supplied recorded holder identity (scheduled or
    policy-selected), never a model argument. Validation here is structural
    and holder-independent: exact receipt shape, snapshot identity and digest
    bindings between cursor, receipt, snapshot and run records, including
    that the recorded verdict names this holder. Current-trust authorization
    is never decided here, so a deauthorized or renamed holder's structurally
    valid receipt still reads as the recorded fact it is; callers that count
    approvals toward a new decision (require_approvals) apply the trust gate
    themselves. The reviewed snapshot remains evidence of what was read: the
    cursor, the review and the receipt's parent must name the same snapshot,
    but a later same-code snapshot does not invalidate it. The cursor is only
    complete when its immutable snapshot and create-only run receipt both
    validate. A no-verdict observed attempt is not a review.
    """
    if not isinstance(expected_role, str) or not expected_role:
        raise Denied("Invalid review holder")
    if not is_current_observed_cursor(cursor) or not isinstance(source, dict):
        raise Denied("Invalid review cursor")
    source_id, code_digest = source.get("id"), source.get("code_digest")
    if (not isinstance(source_id, str) or not DIGEST.fullmatch(source_id)
            or not isinstance(code_digest, str) or not DIGEST.fullmatch(code_digest)):
        raise Denied("Invalid review source")
    evidence = review_policy.cursor_evidence(cursor, expected_role)
    if not evidence:
        raise Denied("Missing review evidence")
    review, receipt_id = evidence
    receipt = project.snapshots.get(receipt_id)
    if (receipt.get("id") != receipt_id or receipt.get("review") != review
            or receipt.get("author") != expected_role or receipt.get("parent") != review["reviewed_snapshot"]
            or cursor["code_digest"] != code_digest or receipt.get("run") != review["run"]
            or receipt.get("code_digest") != code_digest):
        raise Denied("Review does not bind this code digest")
    saved = loads_finite(safe_read(
        project.root, f"runs/{review['run']}/review.json", RECORD_BYTES))
    if saved != {"snapshot": receipt_id, "review": review}:
        raise Denied("Review run binding differs")
    return receipt, review, saved


def observed(project, role, cursor, source, *, for_diff=False) -> bool:
    """Validate a code observation, including any claimed review receipt.

    An attempt without a verdict can still be a diff base. It cannot
    suppress on-change dispatch for a role charged with reviewing code.
    """
    if not is_current_observed_cursor(cursor):
        return False
    if "review" in cursor or "review_receipt" in cursor:
        try:
            cursor_review(project, role.name, cursor, source)
        except (OSError, ValueError, TypeError, AttributeError, RecursionError, Busy, Denied, LimitExceeded):
            return False
        return True
    if not for_diff and "review_verdict" in role.capabilities:
        return False
    snapshot, code = cursor.get("snapshot"), cursor.get("code_digest")
    return (isinstance(snapshot, str) and bool(DIGEST.fullmatch(snapshot))
            and isinstance(code, str) and bool(DIGEST.fullmatch(code))
            and code == source.get("code_digest"))


def _current_reviews(context):
    """Only selected, currently trusted holders count toward a new decision."""
    assigned = set(context.project.roles)
    for holder in context.config.publication.reviewers:
        if holder not in assigned:
            continue
        role = context.config.roles.get(holder)
        if role is None or not authorized(role):
            continue
        try:
            cursor = loads_finite(safe_read(
                context.project.root, f"observed/{holder}.json", RECORD_BYTES))
            _, review, saved = cursor_review(
                context.project, holder, cursor, context.snapshot)
        except (OSError, ValueError, TypeError, AttributeError, RecursionError, Busy, Denied, LimitExceeded):
            continue
        yield review, saved


def publication_state(context) -> dict:
    """Describe recorded publication and current review readiness.

    Readiness counts only currently authorized holders: a structurally valid
    receipt from a since-deauthorized holder stays readable as history via
    cursor_review, but never signals approval readiness here.
    """
    code_digest = context.snapshot["code_digest"]
    if code_digest is not None:  # None would list receipts without a digest filter.
        try:
            page = Publication.list_receipts(context.project.root, code_digest=code_digest,
                                             limit=1, policy=context.config.publication_evidence)
            # list_receipts filters by exact digest and returns only validated
            # receipts, so a match is conclusive; scan_stopped means only that
            # more may exist beyond the bound, never that a match is invalid.
            if page["publications"]:
                return {"cause": "published", "verdict": None, "reviewer": None}
        except (OSError, ValueError, TypeError, AttributeError, RecursionError, Busy, Denied, LimitExceeded):
            pass  # An unavailable receipt is not proof of publication.

    return _review_state(context)


def _review_state(context):
    state = {"cause": "awaiting_review", "verdict": None, "reviewer": None}
    policy = context.config.publication
    if not policy.reviewers or policy.required_approvals < 1:
        return {**state, "cause": "review_not_configured"}

    approvals = set()
    rejecting_holder = None
    for review, _ in _current_reviews(context):
        if review["verdict"] == "approve":
            approvals.add(review["role"])
            if len(approvals) >= policy.required_approvals:
                return {**state, "cause": "approved_queued"}
        elif rejecting_holder is None:
            rejecting_holder = review["role"]
    if rejecting_holder is None:
        return state
    return {"cause": "changes_requested", "verdict": "changes_requested",
            "reviewer": rejecting_holder}


def bare_wait_denial(context):
    """Indefinite writer parking requires complete local dispatch evidence."""
    from . import ci_waits
    from .ci_requests import CiRequests

    if "work_items_transition" not in context.role.capabilities:
        return None

    def refuse(subject):
        return (f"Bare writer wait refused with {subject}: use a timed wait while external "
                "evidence is pending or continue working")

    try:
        root = context.project.root
        receipts = Publication.receipts_for_digest(
            root, context.snapshot["code_digest"], policy=context.config.publication_evidence)
        if not receipts:
            if _review_state(context)["cause"] == "approved_queued":
                return refuse("an approved_queued publication awaiting a receipt")
            return None
        requests = CiRequests(root, context.config.ci_requests)
        for receipt in receipts:
            batches = requests.exact_batches(receipt["publication_id"], receipt["published_sha"])
            if batches is None:
                return refuse("published CI has unknown or incomplete exact request coverage")
            for batch in batches:
                if batch["state"] != "not_dispatched" and not ci_waits.terminal_request_batch(batch):
                    return refuse("published CI lacks complete terminal evidence for every dispatched run")
    except Exception:
        return refuse("incomplete publication or published CI evidence")
    return None


def require_approvals(context, code_digest) -> tuple[dict, ...]:
    """Consume selected holders' latest host-sealed approvals of this digest.

    Missing, unsafe, malformed, unauthorized or mismatched evidence contributes
    nothing; no scan/retry/fallback to older approvals. Human GO remains
    independently required by the caller. Reads are bounded per selected holder;
    model arguments select neither identity, reviewed snapshot nor digest.
    """
    policy = context.config.publication
    denied = "Publication requires an authorized typed approval for the reviewed code digest"
    if policy.required_approvals < 1 or context.snapshot["code_digest"] != code_digest:
        raise Denied(denied)
    # cursor_review already binds every receipt to the context digest.
    approvals = tuple(saved for review, saved in _current_reviews(context)
                      if review["verdict"] == "approve")
    if len(approvals) < policy.required_approvals:
        raise Denied(denied)
    return approvals
