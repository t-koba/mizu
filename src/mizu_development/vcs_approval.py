"""Development policy for operator authorization of publication and merge."""
from __future__ import annotations

import re

from mizu.errors import Denied
from mizu.fs import DIGEST
from mizu.vcs import _SHA, _reject_terminal_controls, check_branch

#: Approval body line binding an approval to the exact pushed tree.
#: Example body line: ``digest: <64 lowercase hex>``.
GO_DIGEST_RE = re.compile(r"^digest:\s*([0-9a-f]{64})\s*$", re.M)

#: Approval body lines binding a merge approval to the assessed destination
#: and proposal endpoints. Example lines: ``target: main``,
#: ``proposal: forge:owner/repo#1``, ``sha: <40/64 hex>``, ``base: <40/64 hex>``.
GO_TARGET_RE = re.compile(r"^target:\s*(\S+)\s*$", re.M)
GO_PROPOSAL_RE = re.compile(r"^proposal:\s*(\S+)\s*$", re.M)
GO_HEAD_RE = re.compile(r"^sha:\s*([0-9a-f]{40}([0-9a-f]{24})?)\s*$", re.M)
GO_BASE_RE = re.compile(r"^base:\s*([0-9a-f]{40}([0-9a-f]{24})?)\s*$", re.M)


def _endpoints(body: str) -> dict | None:
    """Return the merge endpoint lines from an approval body, else ``None``.

    Schema: ``target`` is the destination branch the merge may aim at;
    ``proposal`` names the assessed proposal; ``sha``/``base`` are its
    assessed head and base. Trust: operator-written ``GO`` bodies only;
    the caller compares the result against the live merge arguments.
    Failure: ``None`` when any line is missing (never a partial binding).
    """
    if not isinstance(body, str):
        return None
    target = GO_TARGET_RE.search(body)
    proposal = GO_PROPOSAL_RE.search(body)
    head = GO_HEAD_RE.search(body)
    base = GO_BASE_RE.search(body)
    if target is None or proposal is None or head is None or base is None:
        return None
    return {"target": target.group(1), "proposal": proposal.group(1),
            "sha": head.group(1), "base": base.group(1)}


def _digest(body: str) -> str | None:
    """Return the ``digest:`` line from an approval body, else ``None``."""
    if not isinstance(body, str):
        return None
    match = GO_DIGEST_RE.search(body)
    return match.group(1) if match else None


#: Most recent approval-queue messages examined for one approval check.
MAX_APPROVAL_SCAN = 512


def _approval_text(body) -> str | None:
    """The approval text of a message body: its title and body strings."""
    if not isinstance(body, dict) or not isinstance(body.get("body", ""), str):
        return None
    title = body.get("title")
    if title is not None and not isinstance(title, str):
        return None
    return "\n".join(part for part in (title, body.get("body")) if part)


def require_go_approval(project, branch: str, code_digest: str,
                        endpoints: dict | None = None, *, queue: str | None) -> dict:
    """Require an operator ``GO <branch>`` approval message for this digest.

    Schema: ``branch`` per ``check_branch``; ``code_digest`` 64 hex of the
    exact tree being published (workspace capture, not model supplied).
    ``endpoints`` is None for publication (destination and content are the
    branch and digest themselves) or ``{"target", "id", "sha", "base"}``
    for a proposal merge: the destination and assessed proposal endpoints
    the merge will act on.
    Trust: a message in ``queue`` (the configured ``vcs.approval_queue``) whose
    author the kernel bound as ``operator`` (``mizu queue PROJECT write``).
    Its ``title`` and ``body`` strings together must hold the line
    ``GO <branch>`` and a ``digest: <code digest>`` line; a merge approval
    also needs ``target:``, ``proposal:``, ``sha:`` and ``base:`` lines that
    match the merge. Messages from any other principal never approve.
    Bounds: the newest ``MAX_APPROVAL_SCAN`` messages. Retry/cancellation:
    pure local reads. Evidence: returned ``{"approval": <message id>,
    "branch", "code_digest"}``. Failure: ``Denied`` when no approval queue
    is configured, when no matching operator message exists, when the
    digest is stale, or -- for merges -- when the endpoint binding is
    missing or differs; a digest-only approval never authorizes a merge.
    """
    check_branch(branch)
    if not isinstance(code_digest, str) or not DIGEST.fullmatch(code_digest):
        raise Denied("Invalid code digest for publication approval")
    if endpoints is not None:
        if not isinstance(endpoints, dict):
            raise Denied("Invalid merge endpoints for publication approval")
        check_branch(endpoints.get("target"))
        proposal_id = endpoints.get("id")
        if (not isinstance(proposal_id, str) or not proposal_id
                or len(proposal_id) > 128):
            raise Denied("Invalid merge proposal id for publication approval")
        _reject_terminal_controls(
            proposal_id, "Invalid merge proposal id for publication approval")
        for _key in ("sha", "base"):
            if (not isinstance(endpoints.get(_key), str)
                    or not _SHA.fullmatch(endpoints[_key])):
                raise Denied(f"Invalid merge proposal {_key} for publication approval")
    if not queue:
        raise Denied("Publication approval requires vcs.approval_queue")
    want = "GO " + branch
    saw_stale = saw_unbound = saw_foreign = False

    def matches(message):
        nonlocal saw_stale, saw_unbound, saw_foreign
        text = _approval_text(message.get("body"))
        if text is None or want not in text.splitlines():
            return False
        if message["author"] != "operator":
            saw_foreign = True
            return False
        if _digest(text) != code_digest:
            saw_stale = True
            return False
        if endpoints is not None and _endpoints(text) != {
                "target": endpoints["target"], "proposal": endpoints["id"],
                "sha": endpoints["sha"], "base": endpoints["base"]}:
            saw_unbound = True
            return False
        return True

    message = project.kernel_queues.find_current(queue, matches, limit=MAX_APPROVAL_SCAN)
    if message is not None:
        return {"approval": message["id"], "branch": branch, "code_digest": code_digest}
    if saw_unbound:
        raise Denied("Recorded human approval does not cover this merge "
                     "destination and proposal endpoints")
    if saw_stale:
        raise Denied("Recorded human approval is stale for this code digest")
    if saw_foreign:
        raise Denied("Publication approval must come from the operator")
    raise Denied(f"No recorded human approval {want!r} from the operator in queue {queue}")
