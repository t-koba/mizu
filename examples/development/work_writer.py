"""Authoritative queue writer for live work-item events.

It appends the immutable seed, nonterminal doing/open transitions (including
an ordinary resume from blocked), an audited done-to-open completion reopen, a
doing-to-doing retained-snapshot delivery binding, a sealed direct verified-snapshot done, a same-revision deadline,
code-change, object-resolution, outside-fact, CI or proposal wait overlay on a
doing item, a doing-to-blocked transition whose
wait travels in the same message, a single transition resolving an inline
or sealed split blocked wait, a done transition carrying its completion proof inline, a
dropped transition that is its own completion, and a revision-ceiling
retirement completion. Each append validates the converter's body rules and
binds the exact predecessor event; the store remains authoritative until
cutover. For registration the writer checks object history and cycles through
a trusted exact query. For resolution the planner replays the target.
Result production/source truth and retained acceptance/publication
remain store-backed; the caller's snapshot lookup confirms existence and code
digest, embedded verification is matched exactly, and a retained-acceptance
verification is checked through a caller-supplied trusted exact-acceptance
lookup that returns the immutable receipt for the requested receipt id. Live
callers must use ``mizu.acceptance.get(project.root, receipt_id)`` or an
equivalent publication-validated reader; the writer trusts that reader to
validate the receipt schema and publication binding. The writer checks its own
completion bindings (code digest, passing verdict and snapshot), computes the
canonical acceptance-scope digest as verification_scope in the completion proof
bundle, and keeps it distinct from the item's delivery scope_digest.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from pathlib import Path

from mizu import ci_waits as _ci_waits, vcs as _vcs
from mizu.errors import Denied
from mizu.kernel.queues import ExpectedReferenceUnavailable

from convert_work import (
    DIGEST,
    IDENTIFIER,
    ITEM_ID,
    MAX_REOPEN_REV,
    MAX_REVISIONS,
    MESSAGE_ID,
    RESERVED_TRANSITION_REASONS,
    WAIT_RESOLUTION_REASON,
    ConversionError,
    canonical,
    chain_body,
    chain_event_version,
    chain_message_id_v5,
    text_field,
    timestamp,
    validate_seed,
    wait_field,
)
from work_completion_evidence import (
    HOLDER_ATTESTATION,
    VERIFIED_SNAPSHOT,
    CompletionEvidenceError,
    validate_attestation,
)
import work_object_waits
import work_open_requests
import work_view


QUEUE_NAME = re.compile(r"[a-z][a-z0-9_-]{0,62}\Z")
SHA = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?\Z")


def _checked_branch(branch: object) -> str:
    try:
        _vcs.check_branch(branch)
    except Denied:
        raise ConversionError("invalid CI wait branch") from None
    return branch


def _checked_endpoint(value: object) -> dict:
    if not isinstance(value, dict) or set(value) != {"repo", "ref", "sha"}:
        raise ConversionError("invalid proposal wait endpoint")
    try:
        repo = _vcs._check_repo(value.get("repo"))
        _vcs.check_branch(value.get("ref"))
    except Denied:
        raise ConversionError("invalid proposal wait endpoint") from None
    sha = value.get("sha")
    if not isinstance(sha, str) or SHA.fullmatch(sha) is None:
        raise ConversionError("invalid proposal wait endpoint")
    return {"repo": repo, "ref": value["ref"], "sha": sha}


def _checked_proposal_id(value: object) -> str:
    if not isinstance(value, str) or not 1 <= len(value) <= 128:
        raise ConversionError("invalid VCS proposal id for a merge wait")
    try:
        _vcs._reject_terminal_controls(value, "Invalid VCS proposal id")
    except Denied:
        raise ConversionError("invalid VCS proposal id for a merge wait") from None
    return value


def _checked_checks(checks: object) -> list:
    try:
        _ci_waits._check_names(checks)
    except Denied as exc:
        raise ConversionError(str(exc)) from None
    return sorted(checks)


def _item_id(actor: str, idempotency_key: str) -> str:
    if not isinstance(actor, str) or IDENTIFIER.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    if (not isinstance(idempotency_key, str)
            or not 1 <= len(idempotency_key) <= 128):
        raise ConversionError("work-item idempotency key must be 1-128 characters")
    digest = hashlib.sha256(canonical(["direct-work-item", actor, idempotency_key])).hexdigest()
    return "wi_" + digest[:32]


def _message_id(item: str, rev: int = 1, kind: str = "item") -> str:
    digest = hashlib.sha256(canonical(["live-work-item", item, rev, kind])).hexdigest()
    identifier = digest[:32]
    if chain_event_version(item, rev, kind, identifier):
        raise ConversionError("live work-item event identity collides with an archive identity")
    return identifier


def _stamp(value: str | None) -> str:
    if value is None:
        return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    return timestamp(value, "work-item timestamp").isoformat(timespec="seconds")


def _committed_timestamp(message: dict) -> str:
    committed = message.get("at")
    if not isinstance(committed, str):
        raise ConversionError("work queue message has no committed timestamp")
    return timestamp(committed, "work queue timestamp").isoformat(timespec="seconds")


def _checked_reason(reason: str | None) -> str | None:
    if reason is None:
        return None
    if reason in RESERVED_TRANSITION_REASONS:
        raise ConversionError("reserved work-item reason")
    return text_field(reason, "work-item reason")


def wait_selector(wait: dict) -> dict:
    """Keep independent smoke metadata out of strict selector validators."""
    return {key: value for key, value in wait.items() if key != "smoke_refs"}


def _normalized_wait(wait: object) -> dict:
    """Normalize a wait and enforce the stored canonical byte bound."""
    if not isinstance(wait, dict):
        raise ConversionError("a work-item wait must be an object")
    normalized = _normalized_wait_shape(wait_selector(wait))
    if "smoke_refs" in wait:
        normalized["smoke_refs"] = wait["smoke_refs"]
    wait_field(normalized)
    return normalized


def _normalized_wait_shape(wait: dict) -> dict:
    """Normalize the waits this writer supports before byte-bound validation.

    A code-change baseline is a trusted projection of the currently published
    code digest, and an object subject is an exact work-item identity. The
    writer validates shape; snapshot retention stays the store's authority while
    the writer checks target history and cycles through the caller's trusted query.
    """
    kind = wait.get("kind")
    if kind == "deadline":
        if set(wait) != {"kind", "at"}:
            raise ConversionError("a deadline wait requires exactly kind and at")
        moment = timestamp(wait["at"], "deadline wait")
        return {"kind": "deadline", "at": moment.isoformat(timespec="seconds")}
    if kind == "code_change":
        digest = wait.get("digest")
        if (set(wait) != {"kind", "digest"} or not isinstance(digest, str)
                or DIGEST.fullmatch(digest) is None):
            raise ConversionError("a code-change wait requires exactly kind and a digest")
        return {"kind": "code_change", "digest": digest}
    if kind == "object_resolved":
        subject = wait.get("subject")
        if (set(wait) != {"kind", "subject"} or not isinstance(subject, dict)
                or set(subject) != {"type", "id"}
                or subject.get("type") != "work_item"
                or not isinstance(subject.get("id"), str)
                or ITEM_ID.fullmatch(subject["id"]) is None):
            raise ConversionError(
                "an object resolution wait requires exactly kind and a work-item subject")
        return {"kind": "object_resolved",
                "subject": {"type": "work_item", "id": subject["id"]}}
    if kind in ("ci", "publication_ci"):
        checks = _checked_checks(wait.get("checks"))
        branch = _checked_branch(wait.get("branch"))
        if kind == "ci":
            publication_id = wait.get("publication_id")
            sha = wait.get("sha")
            if (set(wait) != {"kind", "publication_id", "branch", "sha", "checks"}
                    or not isinstance(publication_id, str)
                    or DIGEST.fullmatch(publication_id) is None
                    or not isinstance(sha, str) or SHA.fullmatch(sha) is None):
                raise ConversionError(
                    "a ci wait requires kind, publication receipt, branch, sha and checks")
            return {"kind": "ci", "publication_id": publication_id,
                    "branch": branch, "sha": sha, "checks": checks}
        snapshot_id = wait.get("snapshot_id")
        code_digest = wait.get("code_digest")
        if (set(wait) != {"kind", "snapshot_id", "code_digest", "branch", "checks"}
                or not isinstance(snapshot_id, str) or DIGEST.fullmatch(snapshot_id) is None
                or not isinstance(code_digest, str) or DIGEST.fullmatch(code_digest) is None):
            raise ConversionError(
                "a publication_ci wait requires kind, snapshot, code digest, branch and checks")
        return {"kind": "publication_ci", "snapshot_id": snapshot_id,
                "code_digest": code_digest, "branch": branch, "checks": checks}
    if kind == "proposal_merged":
        publication_id = wait.get("publication_id")
        if (set(wait) != {"kind", "publication_id", "proposal_id", "head", "base"}
                or not isinstance(publication_id, str)
                or DIGEST.fullmatch(publication_id) is None):
            raise ConversionError(
                "a proposal_merged wait requires kind, publication, proposal, head and base")
        return {"kind": "proposal_merged", "publication_id": publication_id,
                "proposal_id": _checked_proposal_id(wait.get("proposal_id")),
                "head": _checked_endpoint(wait.get("head")),
                "base": _checked_endpoint(wait.get("base"))}
    if kind == "outside_fact":
        queue = wait.get("queue")
        observation = wait.get("observation")
        if (set(wait) != {"kind", "queue", "observation"}
                or not isinstance(queue, str) or QUEUE_NAME.fullmatch(queue) is None
                or not isinstance(observation, str) or not observation.strip()
                or len(observation) > 16384 or "\x00" in observation):
            raise ConversionError(
                "an outside-fact wait requires exactly kind, a queue and an observation")
        return {"kind": "outside_fact", "queue": queue,
                "observation": observation}
    raise ConversionError(
        "a work-item wait must be a deadline, code_change, object_resolved, outside_fact, ci, publication_ci or proposal_merged wait")


def _previous_delivery(previous: dict):
    """Decode the carried binding, if the view represents one."""
    if "delivery_schema" not in previous:
        return None
    return work_view.delivery_value(previous)


def seed_request(schema: dict, *, actor: str, idempotency_key: str,
                title: str, origin: str | None = None,
                description: str | None = None, scope: str | None = None,
                smoke_refs=None, root: str | Path | None = None, committed=None,
                now: str | None = None) -> tuple[dict, dict]:
    """Build the validated seed and its exact, clock-independent queue request.

    The item identity is actor-scoped and deterministic, like the store's
    direct creation key. Repeating the exact request reuses the same queue
    message id. Only pass ``committed`` from the trusted replay of that
    thread's first event; the queue still compares the full append request.
    """
    if origin is not None and not isinstance(origin, str):
        raise ConversionError("live work-item origin must be a string")
    item = _item_id(actor, idempotency_key)
    created_at = _stamp(now)
    seed = {
        "id": item,
        "title": title,
        "origin": origin,
        "status": "open",
        "rev": 1,
        "holder": None,
        "created_at": created_at,
        "updated_at": created_at,
    }
    if description is not None:
        seed["description"] = description
    if scope is not None:
        seed["scope"] = scope
    if smoke_refs is not None:
        seed["smoke_refs"] = smoke_refs
    validate_seed(seed, item, imported=False)
    body = chain_body(seed, item, 1, "item", schema, creator=actor)
    # Live seed time is the authenticated queue message time; only converted
    # host archives carry an explicit created_at field.
    body.pop("created_at")
    # Only a replay-validated, already committed seed can outlive its pairs.
    if committed is not None:
        row, original = committed
        if row["id"] != _message_id(item) or original != body:
            raise Denied("conflicting work-item create retry")
    elif smoke_refs:
        if root is None:
            raise ConversionError("live work-item smoke references need a project root")
        from mizu.errors import MizuError
        from mizu.smoke_refs import require_pairs
        try:
            require_pairs(Path(root), smoke_refs)
        except MizuError as exc:
            raise ConversionError(str(exc)) from exc
    return seed, dict(queue="work", body=body, id=_message_id(item), refs=[])


def append_seed(queue, schema: dict, *, actor: str, **fields) -> dict:
    seed, request = seed_request(schema, actor=actor, committed=None, **fields)
    message = queue.append(**request, actor="role:" + actor, now=seed["created_at"])
    # An exact retry returns the original message; the seed must describe that
    # committed event, not the retry request's uncommitted clock value.
    seed["created_at"] = seed["updated_at"] = _committed_timestamp(message)
    return {"item": seed, "message": message}


SEALED_HELD_OPEN_KINDS = ("code_change", "object_resolved")
SEALED_BLOCKED_KINDS = SEALED_HELD_OPEN_KINDS + ("publication_ci",)


def _checked_held_reopen_evidence(evidence: object) -> dict:
    """Check shape only; admission verifies the blocked wait and source fact."""
    if not isinstance(evidence, dict) or not evidence:
        raise ConversionError("invalid sealed reopen claim")
    if set(evidence) == {"snapshot_id", "code_digest"}:
        return _checked_resolution_evidence({"kind": "code_change"}, evidence)
    if set(evidence) == {"event", "digest", "rev", "state"}:
        event = evidence.get("event")
        return _checked_resolution_evidence(
            {"kind": "object_resolved",
             "subject": {"type": "work_item", "id": event}}, evidence)
    raise ConversionError("invalid sealed reopen claim")


def sealed_successor(previous, wait, successor):
    """Check a sealed wait exit, release or drop; return the split-tail guard."""
    status = previous["status"]
    if (successor.get("scope") != previous.get("scope")
            or (wait is not None and _normalized_wait(wait) != wait)):
        raise ConversionError("invalid sealed predecessor")
    open_drop = (status == "open" and previous.get("holder") is None
                 and wait is None and successor.get("status") == "dropped")
    held = (previous.get("holder") == "role:worker"
            and (status == "doing" or (status == "blocked" and wait is not None)))
    if not (open_drop or held):
        raise ConversionError("invalid sealed predecessor")
    if successor["status"] == "doing":
        allowed = wait is not None and (status == "doing" or wait["kind"] == "deadline")
    elif successor["status"] == "open" and "proof_bundle" in successor:
        allowed = (status == "blocked" and successor.get("reason") == WAIT_RESOLUTION_REASON
                   and wait["kind"] in SEALED_BLOCKED_KINDS)
        if (allowed and wait["kind"] == "publication_ci"
                and "source_digest" not in work_view.checked_proof_bundle(successor)["evidence"]):
            raise ConversionError("sealed publication waits require publisher supersession")
    else:
        allowed = (successor["status"] in ("open", "dropped")
                   and _checked_reason(successor.get("reason")) is not None
                   and successor.get("holder") is None
                   and not {"wait", "proof", "proof_bundle", "snapshot"}.intersection(successor))
    if not allowed:
        raise ConversionError("invalid sealed successor")
    if wait is not None:
        return status, canonical(wait).decode().removesuffix("\n")


def _check_tail(previous, previous_event_id, expected_rev, replayed_open=None, seal_event=None, *, successor=None):
    # Live blocks are inline; converted waits and live doing waits are split.
    status = previous["status"]
    tail_kind = "item" if expected_rev == 1 else "transition"
    if status == "doing" and previous.get("wait") is not None:
        tail_kind = "wait"
    expected = _message_id(previous["item"], expected_rev, tail_kind)
    overlay = None
    if seal_event is not None:
        if "wait" in previous or (successor is not None and successor["status"] in ("open", "dropped")):
            if successor is None:
                raise ConversionError("invalid sealed wait predecessor")
            overlay = sealed_successor(previous, previous.get("wait"), successor)
            if overlay is not None:
                tail_kind = "wait"
        elif (status, previous.get("holder")) == ("open", "role:worker"):
            if (not successor or successor["status"] != "doing"
                    or successor.get("scope") != previous.get("scope")
                    or successor.get("holder") != "role:worker"):
                raise ConversionError("invalid sealed reopen claim")
            _checked_held_reopen_evidence(
                previous.get("wait_resolution", {}).get("evidence"))
        elif ((successor is not None and successor["status"] != "doing")
              or (status, previous.get("holder")) not in (("open", None), ("doing", "role:worker"))):
            raise ConversionError("invalid sealed claim predecessor")
        if replayed_open is not None:
            raise ConversionError("invalid sealed claim predecessor")
        expected = chain_message_id_v5(previous["item"], expected_rev, tail_kind)
    elif replayed_open is not None:
        # Only a fully replayed operator link can change the predecessor id.
        row = work_view.check_row(replayed_open, 0, require_author=True)
        body = row["body"]
        if (tail_kind != "transition" or previous["status"] != "open"
                or body["item"] != previous["item"] or body["rev"] != expected_rev
                or row["id"] != previous_event_id or not work_open_requests.is_request_transition(row, body)):
            raise ConversionError("invalid replayed open request tail")
        expected = work_open_requests.transition_id(row["refs"][1])
    if previous_event_id != expected:
        raise ConversionError("previous event does not match the replayed revision")
    return overlay


def _item_refs(record, previous, smoke_refs=None):
    if smoke_refs is not None:
        record["smoke_refs"] = smoke_refs
    elif "smoke_refs" in previous:
        record["smoke_refs"] = previous["smoke_refs"]


def append_transition(queue, schema: dict, *, previous: dict,
                      previous_event_id: str, expected_rev: int, replayed_open=None,
                      seal_event=None,
                      status: str, actor: str, smoke_refs=None, reason: str | None = None,
                      scope: str | None = None, now: str | None = None) -> dict:
    """Append one nonterminal transition after an exact replayed predecessor.

    ``previous`` is the current item projected by ``work_view`` and
    ``previous_event_id`` is its live tail. This slice supports ``doing`` and
    ``open`` transitions without waits or completion, including an ordinary
    reopen or resume from ``blocked`` that clears its wait. An adopted
    worker-held sealed blocked or doing wait also releases with an ordinary
    ``open`` that keeps scope/delivery, pins the exact split wait, carries a
    nonblank nonreserved reason and releases the holder without proof; a sealed
    doing tail without a wait releases the same way against its exact
    predecessor with the seal as sole referrer, distinct from proofs and
    operator requests. A converted automatic code-change or object-resolved
    reopen retains its holder as worker-held ``open``; only that held-open tail
    accepts ``doing`` at unchanged scope with a free slot, checked as a sealed
    reopen claim (shared evidence predicates, independent terminal target
    authentication on admission and replay). A claimed wait
    resolution needs ``append_resolution`` and its proof bundle; the store
    remains the authority until the later cutover.
    """
    if not isinstance(previous, dict):
        raise ConversionError("invalid previous work item")
    item = previous.get("item")
    if not isinstance(item, str):
        raise ConversionError("previous work item has no identity")
    if not isinstance(previous.get("title"), str):
        raise ConversionError("previous work item has no title")
    if previous.get("kind") not in ("item", "transition"):
        raise ConversionError("previous work item is not an item or transition view")
    if previous.get("status") not in ("open", "doing", "blocked"):
        raise ConversionError("only open, doing or blocked items support this transition")
    if type(expected_rev) is not int or expected_rev < 1:
        raise ConversionError("previous work-item revision is invalid")
    if previous.get("rev") != expected_rev:
        raise ConversionError("previous work-item revision does not match")
    if status not in ("doing", "open"):
        raise ConversionError("only nonterminal doing/open transitions are supported")
    if not isinstance(actor, str) or IDENTIFIER.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    # A sealed release requires a reason, checked with its predecessor below.
    if seal_event is None or status != "open":
        reason = _checked_reason(reason)
    if scope is not None and scope != previous.get("scope") and reason is None:
        raise ConversionError("a scope change requires a reason")
    if seal_event is not None and actor != "worker":
        raise ConversionError("sealed claims require the worker")

    record = {
        "title": previous["title"],
        "status": status,
        "rev": expected_rev + 1,
        "holder": actor if status == "doing" else None,
        "updated_at": _stamp(now),
        "reason": reason,
        "delivery_schema": 1,
        "delivery": _previous_delivery(previous),
    }
    if "body" in previous:
        record["description"] = previous["body"]
    if scope is not None:
        record["scope"] = text_field(scope, "revision scope")
    elif "scope" in previous:
        record["scope"] = previous["scope"]
    _item_refs(record, previous, smoke_refs)

    # The replayed view carries the canonical delivery text; the converter
    # compares store-shaped decoded values, so decode only that field here.
    body_previous = dict(previous)
    if "delivery_schema" in body_previous:
        body_previous["delivery"] = work_view.delivery_value(body_previous)
    body = chain_body(record, item, record["rev"], "transition", schema,
                      previous=body_previous, status=status, reason=reason)
    overlay = _check_tail(previous, previous_event_id, expected_rev, replayed_open, seal_event, successor=body)
    work_view.check_transition_effect(previous, body)
    message = _append_after_tail(
        queue, item=item, rev=record["rev"], kind="transition", actor=actor,
        previous_event_id=previous_event_id, body=body, seal_event=seal_event, overlay=overlay,
        resolution=previous.get("wait_resolution") if seal_event else None,
        refs=[previous_event_id], now=record["updated_at"],
    )
    record["updated_at"] = _committed_timestamp(message)
    return {"item": item, "record": record, "message": message}


def append_reopen(queue, schema: dict, *, previous: dict,
                    previous_event_id: str, expected_rev: int, actor: str,
                    reason: str, smoke_refs=None, now: str | None = None) -> dict:
    """Append one audited done-to-open completion reopen after its proof.

    ``previous`` is the done item projected by ``work_view`` and
    ``previous_event_id`` is its live tail. The transition clears holder, wait,
    snapshot, delivery and proof state, preserves title, description, scope,
    delivery schema and smoke references, and carries a nonblank reason. The
    queue id stays deterministic per revision, so an exact retry returns the
    committed event. The store remains the authority until cutover.
    """
    if not isinstance(previous, dict):
        raise ConversionError("invalid previous work item")
    item = previous.get("item")
    if not isinstance(item, str):
        raise ConversionError("previous work item has no identity")
    if not isinstance(previous.get("title"), str):
        raise ConversionError("previous work item has no title")
    if previous.get("status") != "done":
        raise ConversionError("completion reopening requires a done work item")
    if previous.get("kind") not in ("transition", "completion"):
        raise ConversionError("completion reopening requires a done transition view")
    if "proof" not in previous or "proof_bundle" not in previous:
        raise ConversionError("completion reopen has no proved prior completion")
    if type(expected_rev) is not int or expected_rev < 1:
        raise ConversionError("previous work-item revision is invalid")
    if previous.get("rev") != expected_rev:
        raise ConversionError("previous work-item revision does not match")
    if expected_rev > MAX_REOPEN_REV:
        raise ConversionError("completion reopen exceeds revision headroom")
    if not isinstance(actor, str) or IDENTIFIER.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    if actor != "worker":
        raise ConversionError("completion reopen must be written by the worker")
    reason = _checked_reason(reason)
    if reason is None or not reason.strip():
        raise ConversionError("completion reopening requires a reason")
    _check_tail(previous, previous_event_id, expected_rev)
    try:
        reason_digest = hashlib.sha256(canonical(reason)).hexdigest()
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ConversionError("completion reopen reason cannot be encoded") from exc
    marker = {"challenged_rev": expected_rev, "challenger": actor,
              "reason_digest": reason_digest}
    record = {
        "title": previous["title"],
        "status": "open",
        "rev": expected_rev + 1,
        "holder": None,
        "reason": reason,
        "updated_at": _stamp(now),
        "delivery_schema": 1,
        "delivery": None,
        "reopen": marker,
    }
    if "body" in previous:
        record["description"] = previous["body"]
    if "scope" in previous:
        record["scope"] = previous["scope"]
    _item_refs(record, previous, smoke_refs)
    body_previous = dict(previous)
    if "delivery_schema" in body_previous:
        body_previous["delivery"] = work_view.delivery_value(body_previous)
    body = chain_body(record, item, record["rev"], "transition", schema,
                      previous=body_previous, status="open", reason=reason)
    if body.get("holder") is not None or body.get("snapshot") is not None:
        raise ConversionError("completion reopen retains holder or snapshot state")
    if "wait" in body or "proof" in body or "proof_bundle" in body:
        raise ConversionError("completion reopen carries wait or proof state")
    work_view.checked_body({"body": body}, schema)
    work_view.check_immutable_fields(previous, body, has_description=True)
    work_view.check_event_scope(previous, body, "transition")
    work_view.check_transition_effect(previous, body)
    work_view.check_live_transition(previous, {"author": "role:" + actor}, body)
    work_view.checked_delivery_binding(previous, body, snapshot_lookup=None,
                                       is_reopening=True, author="role:" + actor)
    message = _append_after_tail(
        queue, item=item, rev=record["rev"], kind="transition", actor=actor,
        previous_event_id=previous_event_id, body=body,
        refs=[previous_event_id], now=record["updated_at"],
    )
    record["updated_at"] = _committed_timestamp(message)
    return {"item": item, "record": record, "message": message}


def append_binding(queue, schema: dict, *, previous: dict,
                   previous_event_id: str, expected_rev: int, actor: str, smoke_refs=None,
                   snapshot: dict, reason: str | None = None,
                   now: str | None = None, snapshot_lookup=None, seal_event=None) -> dict:
    """Bind a retained snapshot, allowing an explicit same-scope refresh.

    ``snapshot`` is a trusted projection carrying exactly ``id`` and
    ``code_digest``. The caller supplies a trusted exact snapshot lookup; without
    it the binding fails closed. A carried binding remains history across scope
    corrections. For the current scope it may be replaced only by naming a
    different snapshot explicitly; repeating the existing snapshot is a no-op
    and is refused. Queue append guards the exact live predecessor, or the sole
    seal referrer for an adopted sealed doing tail; retaining
    and publishing the snapshot stays the store's authority until cutover.
    """
    if not isinstance(previous, dict):
        raise ConversionError("invalid previous work item")
    item = previous.get("item")
    if not isinstance(item, str):
        raise ConversionError("previous work item has no identity")
    if not isinstance(previous.get("title"), str):
        raise ConversionError("previous work item has no title")
    if previous.get("kind") not in ("item", "transition"):
        raise ConversionError("previous work item is not an item or transition view")
    if previous.get("status") != "doing":
        raise ConversionError("delivery binding requires a doing item")
    if not isinstance(actor, str) or IDENTIFIER.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    if previous.get("holder") != "role:" + actor:
        raise ConversionError("delivery binding must be written by the current holder")
    if previous.get("wait") is not None:
        raise ConversionError("doing item already has a wait")
    previous_delivery = _previous_delivery(previous)
    scope_digest = (hashlib.sha256(canonical(previous["scope"])).hexdigest()
                    if previous.get("scope") is not None else None)
    same_scope_binding = (
        previous_delivery is not None
        and previous_delivery["scope_digest"] == scope_digest
    )
    if type(expected_rev) is not int or expected_rev < 1:
        raise ConversionError("previous work-item revision is invalid")
    if previous.get("rev") != expected_rev:
        raise ConversionError("previous work-item revision does not match")
    if not isinstance(snapshot, dict) or set(snapshot) != {"id", "code_digest"}:
        raise ConversionError(
            "delivery snapshot projection must carry exactly id and code_digest")
    snapshot_id = snapshot.get("id")
    code_digest = snapshot.get("code_digest")
    if not work_view.is_digest(snapshot_id) or not work_view.is_digest(code_digest):
        raise ConversionError("delivery snapshot projection is invalid")
    if (same_scope_binding
            and snapshot_id == previous_delivery["snapshot_id"]):
        raise ConversionError(
            "doing item already has a delivery binding for its current scope")
    reason = _checked_reason(reason)
    if seal_event is not None and actor != "worker":
        raise ConversionError("sealed binding requires the worker")
    _check_tail(previous, previous_event_id, expected_rev, seal_event=seal_event)

    delivery = {
        "snapshot_id": snapshot_id,
        "code_digest": code_digest,
        "scope_digest": scope_digest,
        "binding_rev": expected_rev + 1,
    }
    record = {
        "title": previous["title"],
        "status": "doing",
        "rev": expected_rev + 1,
        "holder": actor,
        "reason": reason,
        "updated_at": _stamp(now),
        "delivery_schema": 1,
        "delivery": delivery,
    }
    if "body" in previous:
        record["description"] = previous["body"]
    if "scope" in previous:
        record["scope"] = previous["scope"]
    _item_refs(record, previous, smoke_refs)
    body_previous = dict(previous)
    if "delivery_schema" in body_previous:
        body_previous["delivery"] = previous_delivery
    body = chain_body(record, item, record["rev"], "transition", schema,
                      previous=body_previous, status="doing", reason=reason)
    work_view.check_immutable_fields(previous, body, has_description=True)
    work_view.check_event_scope(previous, body, "transition")
    work_view.check_live_transition(
        previous, {"author": "role:" + actor}, body)
    work_view.check_transition_effect(previous, body)
    if _existing_live_event(queue, item, record["rev"], "transition", actor) is None:
        fact = _trusted_snapshot(
            snapshot_lookup, snapshot_id, code_digest, "delivery binding")
        work_view.checked_delivery_binding(
            previous, body,
            snapshot_lookup=lambda key: fact if key == snapshot_id else None,
            author="role:" + actor)
    message = _append_after_tail(
        queue, item=item, rev=record["rev"], kind="transition", actor=actor,
        previous_event_id=previous_event_id, body=body, seal_event=seal_event,
        refs=[previous_event_id], now=record["updated_at"],
    )
    record["updated_at"] = _committed_timestamp(message)
    return {"item": item, "record": record, "message": message}


def _check_close_wait(previous, actor):
    if previous.get("status") == "blocked" or previous.get("wait") is not None:
        if (previous.get("status") not in ("doing", "blocked") or actor != "worker"
                or previous.get("holder") != "role:worker" or previous.get("kind") != "transition"
                or not previous.get("wait")):
            raise ConversionError("closing waiting work requires a worker-held wait")


def append_completion(queue, schema: dict, *, previous: dict,
                      previous_event_id: str, expected_rev: int, actor: str, smoke_refs=None,
                      evidence: dict | None = None,
                      snapshot: dict | None = None,
                      reason: str | None = None,
                      now: str | None = None,
                      snapshot_lookup=None, acceptance_lookup=None, seal_event=None) -> dict:
    """Append one done transition carrying its completion proof inline.

    A sealed adopted worker-held doing tail may close directly with a verified
    snapshot and no live suffix; sealed closes refuse holder attestation.
    A dropped completion may be corrected by the worker with a reason;
    snapshot corrections require independently retained acceptance.
    Exactly one completion source selects the policy: ``evidence`` for holder
    attestation, or ``snapshot`` for verified snapshot. The snapshot projection
    carries ``id``, ``code_digest`` and ``verification`` from a trusted retained
    snapshot; a caller-supplied trusted exact snapshot lookup must confirm that
    snapshot and code digest, and any embedded verification must match exactly,
    or the completion fails closed. When the verification uses
    ``source="retained_acceptance"`` a caller-supplied trusted exact-acceptance
    lookup must return the exact immutable receipt for the requested
    ``receipt_id``; live callers must use ``mizu.acceptance.get(project.root,
    receipt_id)`` or an equivalent publication-validated reader that validates
    the complete versioned receipt and, for schema-2 CI receipts, the immutable
    publication binding. The writer checks its own completion bindings (code
    digest, passing verdict and snapshot), computes the canonical
    acceptance-scope digest as ``verification_scope`` in the completion proof
    bundle, and keeps that acceptance scope distinct from the item's delivery
    ``scope_digest``. For schema-2 CI receipts the receipt scope's snapshot id
    must name the bound snapshot. The prior delivery binding must already name
    that snapshot and code digest. An exact retry of a retained-acceptance
    completion reconstructs the proof from the committed candidate's canonical
    scope digest and lets ``queue.append`` verify author, body and refs; it does
    not need the original snapshot or receipt lookup again. Changed input still
    conflicts with that committed message. New writes require both trusted
    lookups. The queue event is the only completion message; retained acceptance
    receipts and publication stay the store's authority.
    """
    if not isinstance(previous, dict):
        raise ConversionError("invalid previous work item")
    item = previous.get("item")
    if not isinstance(item, str):
        raise ConversionError("previous work item has no identity")
    if not isinstance(previous.get("title"), str):
        raise ConversionError("previous work item has no title")
    correction = previous.get("status") == "dropped"
    if not isinstance(actor, str) or IDENTIFIER.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    if correction:
        if (previous.get("kind") != "completion" or previous.get("holder") is not None
                or actor != "worker" or reason is None):
            raise ConversionError("dropped correction requires the worker and a reason")
    else:
        if previous.get("kind") not in ("item", "transition") or previous.get("status") not in ("doing", "blocked"):
            raise ConversionError("completion requires a doing or blocked item")
        if previous.get("holder") != "role:" + actor:
            raise ConversionError("completion must be written by the current holder")
    _check_close_wait(previous, actor)
    if type(expected_rev) is not int or expected_rev < 1:
        raise ConversionError("previous work-item revision is invalid")
    if previous.get("rev") != expected_rev:
        raise ConversionError("previous work-item revision does not match")
    if (evidence is None) == (snapshot is None):
        raise ConversionError("completion requires exactly one proof source")
    if seal_event is not None and (evidence is not None or actor != "worker"):
        raise ConversionError("sealed done requires a verified snapshot")
    reason = _checked_reason(reason)
    _check_tail(previous, previous_event_id, expected_rev, seal_event=seal_event)

    body_previous = dict(previous)
    if "delivery_schema" in body_previous:
        body_previous["delivery"] = work_view.delivery_value(body_previous)
    delivery = body_previous.get("delivery")
    record = {
        "title": previous["title"],
        "status": "done",
        "rev": expected_rev + 1,
        "holder": None,
        "reason": reason,
        "updated_at": _stamp(now),
        "delivery_schema": 1,
        "delivery": delivery,
    }
    if "body" in previous:
        record["description"] = previous["body"]
    if "scope" in previous:
        record["scope"] = previous["scope"]
    _item_refs(record, previous, smoke_refs)
    if "checks" in previous:
        record["checks"] = previous["checks"]
    snapshot_id = None
    code_digest = None
    verification = None
    verification_scope = None
    if evidence is not None:
        try:
            validate_attestation(evidence)
        except CompletionEvidenceError as exc:
            raise ConversionError(str(exc)) from None
        record.update({
            "snapshot_id": None,
            "verification": None,
            "delivered_tree": None,
            "verification_scope": None,
            "completion_policy": HOLDER_ATTESTATION,
            "completion_evidence": evidence,
        })
    else:
        if (not isinstance(snapshot, dict)
                or set(snapshot) != {"id", "code_digest", "verification"}):
            raise ConversionError(
                "completion snapshot must carry id, code_digest and verification")
        snapshot_id = snapshot["id"]
        code_digest = snapshot["code_digest"]
        verification = snapshot["verification"]
        if not work_view.is_digest(snapshot_id) or not work_view.is_digest(code_digest):
            raise ConversionError("completion snapshot identity is invalid")
        if (not isinstance(verification, dict)
                or verification.get("passed") is not True
                or verification.get("code_digest") != code_digest):
            raise ConversionError(
                "completion snapshot verification is not passing and digest-bound")
        if not isinstance(delivery, dict):
            raise ConversionError("verified completion requires a prior delivery binding")
        if (delivery.get("snapshot_id") != snapshot_id
                or delivery.get("code_digest") != code_digest):
            raise ConversionError("completion snapshot does not match the delivery binding")
        if correction and verification.get("source") != "retained_acceptance":
            raise ConversionError("dropped correction requires independently retained acceptance")
        if verification.get("source") == "retained_acceptance":
            if (set(verification) != {"source", "receipt_id", "passed", "code_digest"}
                    or verification.get("source") != "retained_acceptance"
                    or verification.get("passed") is not True
                    or verification.get("code_digest") != code_digest
                    or not work_view.is_digest(verification.get("receipt_id"))):
                raise ConversionError(
                    "verified completion retained verification is invalid")
            # The committed candidate is the receipt for an ambiguous prior
            # append. Reconstruct its proof using the already-committed
            # acceptance-scope digest, then let queue.append enforce exact
            # author/body/refs identity. New writes still validate both
            # authoritative facts before any append.
            candidate = _existing_live_event(
                queue, item, record["rev"], "transition", actor)
            if candidate is None:
                _trusted_snapshot(snapshot_lookup, snapshot_id, code_digest,
                                  "verified completion")
                _, verification_scope = _trusted_acceptance(
                    acceptance_lookup, verification["receipt_id"], code_digest,
                    snapshot_id)
            else:
                candidate_body = candidate.get("body")
                if not isinstance(candidate_body, dict):
                    raise ConversionError(
                        "existing completion candidate is invalid")
                work_view.checked_body(candidate, schema)
                candidate_bundle = work_view.checked_completion_bundle(candidate_body)
                if (not isinstance(candidate_bundle, dict)
                        or not work_view.is_digest(
                            candidate_bundle.get("verification_scope"))):
                    raise ConversionError(
                        "existing retained completion scope is invalid")
                verification_scope = candidate_bundle["verification_scope"]
        record.update({
            "snapshot_id": snapshot_id,
            "verification": verification,
            "delivered_tree": code_digest,
            "verification_scope": verification_scope,
            "completion_policy": VERIFIED_SNAPSHOT,
            "completion_evidence": None,
        })
    body = chain_body(record, item, record["rev"], "transition", schema,
                      previous=body_previous, status="done", reason=reason)
    completion = chain_body(record, item, record["rev"], "completion", schema,
                            previous=body_previous, status="done", reason=reason)
    body["proof"] = completion["proof"]
    body["proof_bundle"] = completion["proof_bundle"]
    work_view.checked_body({"body": body}, schema)
    work_view.check_immutable_fields(previous, body, has_description=True)
    work_view.check_event_scope(previous, body, "transition")
    work_view.check_live_transition(
        previous, {"author": "role:" + actor}, body)
    work_view.check_transition_effect(previous, body)
    checked_bundle = work_view.checked_completion_bundle(body)
    work_view.checked_completion_delivery(body, checked_bundle)
    if (snapshot_id is not None
            and verification is not None
            and verification.get("source") != "retained_acceptance"
            and _existing_live_event(queue, item, record["rev"], "transition", actor) is None):
        fact = _trusted_snapshot(snapshot_lookup, snapshot_id, code_digest,
                                 "verified completion")
        try:
            matches = canonical(fact.get("verification")) == canonical(verification)
        except (TypeError, ValueError, RecursionError, UnicodeError):
            matches = False
        if not matches:
            raise ConversionError(
                "verified completion snapshot verification mismatch")
    message = _append_after_tail(
        queue, item=item, rev=record["rev"], kind="transition", actor=actor,
        previous_event_id=previous_event_id, body=body, seal_event=seal_event,
        refs=[previous_event_id], now=record["updated_at"],
    )
    record["updated_at"] = _committed_timestamp(message)
    return {"item": item, "record": record, "proof": body["proof"],
            "message": message}


def append_drop(queue, schema: dict, *, previous: dict,
                previous_event_id: str, expected_rev: int, replayed_open=None, actor: str, smoke_refs=None,
                reason: str, now: str | None = None, seal_event=None) -> dict:
    """Append one dropped transition that is its own completion.

    The archive writes a dropped transition followed by a bare completion that
    only repeats the state and reason. A live worker event carries both, so the
    reader treats this one transition as the completion; the store remains the
    authority until cutover. An adopted open tail or worker-held doing tail
    may drop directly against its exact seal with the seal as sole referrer;
    a doing or blocked wait drops against its exact split wait. An item
    already at the revision ceiling needs ``append_retirement``, which adds
    the terminal completion at that same last revision.
    """
    if not isinstance(previous, dict):
        raise ConversionError("invalid previous work item")
    item = previous.get("item")
    if not isinstance(item, str):
        raise ConversionError("previous work item has no identity")
    if not isinstance(previous.get("title"), str):
        raise ConversionError("previous work item has no title")
    if previous.get("kind") not in ("item", "transition"):
        raise ConversionError("previous work item is not an item or transition view")
    if previous.get("status") not in ("open", "doing", "blocked"):
        raise ConversionError("dropped transitions require a nonterminal item")
    if not isinstance(actor, str) or IDENTIFIER.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    _check_close_wait(previous, actor)
    if previous.get("status") == "open" and previous.get("holder") not in (None, "role:" + actor):
        raise ConversionError("held-open work belongs to its holder")
    if type(expected_rev) is not int or expected_rev < 1:
        raise ConversionError("previous work-item revision is invalid")
    if previous.get("rev") != expected_rev:
        raise ConversionError("previous work-item revision does not match")
    if expected_rev >= work_view.MAX_REVISIONS:
        raise ConversionError("retirement at the revision ceiling requires append_retirement")
    reason = _checked_reason(reason)
    if reason is None:
        raise ConversionError("dropping a work item requires a reason")
    if seal_event is not None and actor != "worker":
        raise ConversionError("sealed drop requires the worker")
    body_previous = dict(previous)
    if "delivery_schema" in body_previous:
        body_previous["delivery"] = work_view.delivery_value(body_previous)
    record = {
        "title": previous["title"],
        "status": "dropped",
        "rev": expected_rev + 1,
        "holder": None,
        "reason": reason,
        "updated_at": _stamp(now),
        "delivery_schema": 1,
        "delivery": body_previous.get("delivery"),
    }
    if "body" in previous:
        record["description"] = previous["body"]
    if "scope" in previous:
        record["scope"] = previous["scope"]
    _item_refs(record, previous, smoke_refs)
    if "checks" in previous:
        record["checks"] = previous["checks"]
    body = chain_body(record, item, record["rev"], "transition", schema,
                      previous=body_previous, status="dropped", reason=reason)
    overlay = _check_tail(previous, previous_event_id, expected_rev, replayed_open,
                          seal_event, successor=body)
    work_view.checked_body({"body": body}, schema)
    work_view.check_immutable_fields(previous, body, has_description=True)
    work_view.check_event_scope(previous, body, "transition")
    work_view.check_live_transition(
        previous, {"author": "role:" + actor}, body)
    work_view.check_transition_effect(previous, body)
    if work_view.checked_completion_bundle(body) is not None:
        raise ConversionError("dropped completion cannot carry proof")
    work_view.checked_completion_delivery(previous, None)
    message = _append_after_tail(
        queue, item=item, rev=record["rev"], kind="transition", actor=actor,
        previous_event_id=previous_event_id, body=body, seal_event=seal_event,
        overlay=overlay, refs=[previous_event_id], now=record["updated_at"],
    )
    record["updated_at"] = _committed_timestamp(message)
    return {"item": item, "record": record, "message": message}


def append_retirement(queue, schema: dict, *, previous: dict,
                      previous_event_id: str, expected_rev: int, replayed_open=None, actor: str,
                      reason: str, now: str | None = None, seal_event=None) -> dict:
    """Append the terminal completion that retires an exhausted item.

    A revision-ceiling retirement is one completion at the last revision; it
    carries no new revision, holder or proof and clears the wait. A doing wait
    overlay or split imported wait is the predecessor; a live blocked wait
    travels inline on its transition. Only the exact seal may already refer
    to an imported predecessor. The store sidecar keeps the chain
    hash and CI cleanup until cutover.
    """
    if not isinstance(previous, dict):
        raise ConversionError("invalid previous work item")
    item = previous.get("item")
    if not isinstance(item, str):
        raise ConversionError("previous work item has no identity")
    if not isinstance(previous.get("title"), str):
        raise ConversionError("previous work item has no title")
    if previous.get("kind") not in ("item", "transition"):
        raise ConversionError("previous work item is not an item or transition view")
    if previous.get("rev") != work_view.MAX_REVISIONS:
        raise ConversionError("retirement requires an exhausted item")
    if previous.get("status") not in ("open", "doing", "blocked"):
        raise ConversionError("retirement requires a nonterminal item")
    if not isinstance(actor, str) or IDENTIFIER.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    if (previous.get("status") == "open"
            and previous.get("holder") not in (None, "role:" + actor)):
        raise ConversionError("held-open work belongs to its holder")
    if (type(expected_rev) is not int or expected_rev != work_view.MAX_REVISIONS
            or previous.get("rev") != expected_rev):
        raise ConversionError("retirement requires the revision ceiling")
    if seal_event is not None and actor != "worker":
        raise ConversionError("sealed retirement requires the worker")
    reason = _checked_reason(reason)
    if reason is None:
        raise ConversionError("retirement requires a nonblank reason")
    reason = reason.strip()
    if not reason:
        raise ConversionError("retirement requires a nonblank reason")
    record = {
        "title": previous["title"],
        "status": "dropped",
        "rev": expected_rev,
        "reason": reason,
        "updated_at": _stamp(now),
    }
    if "body" in previous:
        record["description"] = previous["body"]
    if "scope" in previous:
        record["scope"] = previous["scope"]
    body = chain_body(record, item, expected_rev, "completion", schema,
                      terminal=True, reason=reason)
    overlay = _check_tail(previous, previous_event_id, expected_rev, replayed_open,
                          seal_event, successor=body)
    work_view.checked_body({"body": body}, schema)
    work_view.check_immutable_fields(previous, body, has_description=True)
    work_view.check_event_scope(previous, body, "completion")
    if work_view.checked_completion_bundle(body) is not None:
        raise ConversionError("retirement completion cannot carry proof")
    work_view.checked_completion_delivery(previous, None)
    message = _append_after_tail(
        queue, item=item, rev=expected_rev, kind="completion", actor=actor,
        previous_event_id=previous_event_id, body=body, seal_event=seal_event,
        overlay=overlay, refs=[previous_event_id], now=record["updated_at"],
    )
    record["updated_at"] = _committed_timestamp(message)
    return {"item": item, "record": record, "message": message}


def _tail_guard(queue, tail_id: str, actor: str, seal_event=None, overlay=None, resolution=None) -> tuple[dict, dict]:
    """Return the append guards and the exact predecessor they fingerprint."""
    holder = "role:" + actor
    try:
        event = queue.message(tail_id, holder)
    except Exception:
        raise ConversionError("previous work event is unavailable") from None
    if (not isinstance(event, dict) or event.get("id") != tail_id
            or event.get("queue") != "work"
            or event.get("removed", False) is not False
            or "body" not in event or "refs" not in event):
        raise ConversionError("previous work event is unavailable")
    try:
        body_digest = hashlib.sha256(canonical(event["body"])).hexdigest()
        refs_digest = hashlib.sha256(canonical(event["refs"])).hexdigest()
    except (TypeError, ValueError, RecursionError, UnicodeError):
        raise ConversionError("previous work event is unavailable") from None
    guard = {"_expected_ref": ("work", body_digest, refs_digest)}
    if seal_event is None:
        guard["_expected_tail"] = ("work", tail_id)
    else:
        # The live chain references the converted event, not its seal. Only
        # that exact host seal may already refer to it under the append lock.
        seal = work_view.check_row(queue.message(seal_event, holder), 0, require_author=True)
        body = seal["body"]
        status = body.get("status")
        event_body = event["body"]
        if overlay is not None:
            if event_body.get("kind") != "wait" or (status, event_body.get("body")) != overlay:
                raise ConversionError("invalid sealed wait tail")
        elif status not in ("open", "doing") or event_body.get("kind") not in ("item", "transition"):
            raise ConversionError("invalid sealed claim")
        if (seal["author"] != "host" or seal["id"] != seal_event or event.get("author") != "host"
                or event_body.get("status") != status
                or any(body.get(k) != event_body.get(k) for k in ("item", "rev", "title"))
                or work_view.checked_seal(seal, body)["last"] != tail_id
                or body.get("kind") != "transition"
                or "wait" in body or "wait" in event_body):
            raise ConversionError("invalid sealed claim")
        if resolution is not None and (status != "open" or event_body["kind"] != "transition"
                                       or event_body.get("reason") != WAIT_RESOLUTION_REASON
                                       or work_view.checked_proof_bundle(event_body) != resolution):
            raise ConversionError("invalid sealed reopen proof")
        expected = None if status == "open" and resolution is None else holder
        if body.get("holder") is not None or event_body.get("holder") != expected:
            raise ConversionError("invalid sealed claim")
        guard["_expected_referrers"] = ("work", tail_id, (seal_event,))
    return guard, event


def _refuse_self_object_wait(item: str, wait: dict) -> None:
    """Refuse the one cycle an append can establish on its own."""
    subject = wait.get("subject") if wait.get("kind") == "object_resolved" else None
    if isinstance(subject, dict) and subject.get("id") == item:
        raise ConversionError("an object wait cannot target its own item")


def _existing_live_event(queue, item: str, rev: int, kind: str, actor: str):
    """Return an already committed event for an idempotent retry, if any."""
    try:
        message = queue.message(_message_id(item, rev, kind), "role:" + actor)
    except (Denied, OSError, ValueError):
        return None
    return message if isinstance(message, dict) and "body" in message else None


def _append_after_tail(queue, *, item: str, rev: int, kind: str, actor: str,
                      previous_event_id: str, body: dict, refs: list,
                      now: str, seal_event=None, overlay=None, resolution=None) -> dict:
    """Append after an exact tail, preserving deterministic retries.

    The queue guard checks the source fingerprint and exact same-queue
    referrers under its append lock. If another identical writer wins between
    our preflight read and that guard, retry without the guard so the queue can
    verify the exact deterministic operation rather than misclassifying it as
    stale.
    """
    event_id = _message_id(item, rev, kind)

    def append(*, guarded: bool) -> dict:
        # A retry skips the referrer CAS, not the converted holder/proof check.
        extra = {}
        if guarded or resolution is not None:
            extra, _ = _tail_guard(queue, previous_event_id, actor, seal_event, overlay, resolution)
        return queue.append(
            "work", body, "role:" + actor, refs=refs, id=event_id, now=now,
            **(extra if guarded else {}),
        )

    if _existing_live_event(queue, item, rev, kind, actor) is not None:
        return append(guarded=False)
    try:
        return append(guarded=True)
    except ExpectedReferenceUnavailable:
        if _existing_live_event(queue, item, rev, kind, actor) is not None:
            return append(guarded=False)
        raise ConversionError("previous event is no longer the live tail") from None


def _trusted_snapshot(snapshot_lookup, snapshot_id: str, code_digest: str,
                      action: str) -> dict:
    """Return the exact retained snapshot fact, or fail closed."""
    if not callable(snapshot_lookup):
        raise ConversionError(f"a {action} requires a trusted snapshot lookup")
    try:
        fact = snapshot_lookup(snapshot_id)
    except Exception:
        raise ConversionError(f"{action} snapshot is unavailable") from None
    if not isinstance(fact, dict):
        raise ConversionError(f"{action} snapshot is missing")
    if fact.get("id") != snapshot_id or fact.get("code_digest") != code_digest:
        raise ConversionError(f"{action} snapshot binding mismatch")
    return fact


def _trusted_acceptance(acceptance_lookup, receipt_id: str, code_digest: str,
                        snapshot_id: str) -> tuple[dict, str]:
    """Return the exact immutable acceptance receipt and its scope digest.

    The lookup is the authority: live callers must use
    ``mizu.acceptance.get(project.root, receipt_id)`` or an equivalent
    publication-validated reader that validates the complete versioned receipt
    and, for schema-2 CI receipts, the immutable publication binding. The
    writer checks only its own bindings: the delivered code digest and passing
    verdict match, the canonical acceptance-scope digest returned as
    ``verification_scope`` is computed from the receipt's scope, and for
    schema-2 CI receipts the receipt scope's snapshot id names the bound
    snapshot. Anything else fails closed before any append.
    """
    if not callable(acceptance_lookup):
        raise ConversionError(
            "verified completion requires a trusted acceptance lookup")
    try:
        receipt = acceptance_lookup(receipt_id)
    except Exception:
        raise ConversionError(
            "verified completion acceptance receipt is unavailable") from None
    if not isinstance(receipt, dict):
        raise ConversionError(
            "verified completion acceptance receipt is missing")
    if receipt.get("passed") is not True:
        raise ConversionError(
            "verified completion acceptance receipt is not passing")
    if receipt.get("code_digest") != code_digest:
        raise ConversionError(
            "verified completion acceptance receipt code mismatch")
    scope = receipt.get("scope")
    if not isinstance(scope, dict):
        raise ConversionError(
            "verified completion acceptance scope is invalid")
    try:
        verification_scope = hashlib.sha256(canonical(scope)).hexdigest()
    except (TypeError, ValueError, RecursionError, UnicodeError):
        raise ConversionError(
            "verified completion acceptance scope is invalid") from None
    if receipt.get("schema") == 2:
        ci = scope.get("ci")
        if not isinstance(ci, dict) or ci.get("snapshot_id") != snapshot_id:
            raise ConversionError(
                "verified completion acceptance CI snapshot mismatch")
    return receipt, verification_scope


def _check_object_wait_history(item: str, wait: dict, schema: dict, *,
                               object_wait_query=None,
                               object_wait_chain_limit=None,
                               object_wait_snapshot_lookup=None,
                               object_wait_message_lookup=None) -> None:
    """Validate cross-item target history and cycles through the queue checker."""
    if wait.get("kind") != "object_resolved":
        return
    if (not callable(object_wait_query)
            or type(object_wait_chain_limit) is not int
            or object_wait_chain_limit < 1):
        raise ConversionError(
            "an object wait requires a trusted target-history query and chain limit")
    try:
        work_object_waits.check_object_wait_registration(
            object_wait_query, item, wait, schema,
            max_hops=object_wait_chain_limit,
            snapshot_lookup=object_wait_snapshot_lookup,
            message_lookup=object_wait_message_lookup,
        )
    except ConversionError as exc:
        text = str(exc)
        if ("object wait target missing" in text
                or "object wait cycle" in text
                or "object wait traversal limit exceeded" in text):
            raise
        raise ConversionError("object wait target history is unavailable") from None
    except Exception:
        raise ConversionError("object wait target history is unavailable") from None


def append_wait(queue, schema: dict, *, previous: dict,
                previous_event_id: str, expected_rev: int, actor: str,
                wait: dict, reason: str | None = None,
                now: str | None = None,
                object_wait_query=None, object_wait_chain_limit=None,
                object_wait_snapshot_lookup=None,
                object_wait_message_lookup=None) -> dict:
    """Append one same-revision wait overlay on a doing item.

    The item stays ``doing`` and no blocked transition is attempted. Waits are
    accepted only in normalized form and within the stored canonical byte
    bound; a code-change digest is a trusted
    projection of the published baseline, an object subject is an exact
    work-item identity, an outside-fact wait names its queue and the exact
    observation text, a CI wait carries its trusted receipt/snapshot
    projection and normalized check set, and a proposal wait carries its
    trusted publication and exact endpoint projection. The writer validates
    cross-item target history and cycles through a caller-supplied trusted
    exact work-history query; without it object waits fail closed. Receipt
    selection and retention stay the store's authority until cutover; an
    object wait cannot target its own item.
    """
    if not isinstance(previous, dict):
        raise ConversionError("invalid previous work item")
    item = previous.get("item")
    if not isinstance(item, str):
        raise ConversionError("previous work item has no identity")
    if not isinstance(previous.get("title"), str):
        raise ConversionError("previous work item has no title")
    if previous.get("kind") not in ("item", "transition"):
        raise ConversionError("previous work item is not an item or transition view")
    if previous.get("status") != "doing":
        raise ConversionError("wait overlays require a doing item")
    if previous.get("wait") is not None:
        raise ConversionError("doing item already has a wait")
    if type(expected_rev) is not int or expected_rev < 1:
        raise ConversionError("previous work-item revision is invalid")
    if previous.get("rev") != expected_rev:
        raise ConversionError("previous work-item revision does not match")
    if not isinstance(actor, str) or IDENTIFIER.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    if previous.get("holder") != "role:" + actor:
        raise ConversionError("wait overlay must be written by the current holder")
    normalized = _normalized_wait(wait)
    _refuse_self_object_wait(item, normalized)
    reason = _checked_reason(reason) if reason is not None else previous.get("reason")
    previous_kind = "item" if expected_rev == 1 else "transition"
    if previous_event_id != _message_id(item, expected_rev, previous_kind):
        raise ConversionError("previous event does not match the replayed revision")

    record = {
        "title": previous["title"],
        "status": "doing",
        "rev": expected_rev,
        "holder": actor,
        "reason": reason,
        "updated_at": _stamp(now),
    }
    if "body" in previous:
        record["description"] = previous["body"]
    if "scope" in previous:
        record["scope"] = previous["scope"]
    if "delivery_schema" in previous:
        record["delivery_schema"] = 1
        record["delivery"] = _previous_delivery(previous)
    payload = json.dumps(normalized, ensure_ascii=False, sort_keys=True,
                         separators=(",", ":"), allow_nan=False)
    body = chain_body(record, item, expected_rev, "wait", schema,
                      payload=payload)
    work_view.check_immutable_fields(previous, body, has_description=False)
    work_view.check_event_scope(previous, body, "wait")
    work_view.check_live_wait_holder(
        previous, {"author": "role:" + actor}, body)
    if normalized.get("kind") == "object_resolved":
        if _existing_live_event(queue, item, expected_rev, "wait", actor) is None:
            _check_object_wait_history(
                item, normalized, schema,
                object_wait_query=object_wait_query,
                object_wait_chain_limit=object_wait_chain_limit,
                object_wait_snapshot_lookup=object_wait_snapshot_lookup,
                object_wait_message_lookup=object_wait_message_lookup,
            )
    message = queue.append(
        "work", body, "role:" + actor, refs=[previous_event_id],
        id=_message_id(item, expected_rev, "wait"),
        now=record["updated_at"],
    )
    record["updated_at"] = _committed_timestamp(message)
    return {"item": item, "record": record, "wait": normalized,
            "message": message}


def _checked_resolution_evidence(wait: dict, evidence: object) -> dict:
    """Validate the local evidence shape; the reader verifies the source."""
    if not isinstance(evidence, dict) or not evidence:
        raise ConversionError("wait resolution evidence must be a nonempty object")
    kind = wait.get("kind")
    if kind == "code_change":
        if (set(evidence) != {"snapshot_id", "code_digest"}
                or not all(isinstance(value, str)
                           and DIGEST.fullmatch(value) is not None
                           for value in evidence.values())
                or evidence["code_digest"] == wait.get("digest")):
            raise ConversionError(
                "code-change resolution requires changed snapshot evidence")
        return evidence
    if kind == "outside_fact":
        if (set(evidence) != {"queue", "message_id"}
                or evidence.get("queue") != wait.get("queue")
                or not isinstance(evidence.get("queue"), str)
                or not isinstance(evidence.get("message_id"), str)
                or MESSAGE_ID.fullmatch(evidence["message_id"]) is None):
            raise ConversionError(
                "outside-fact resolution requires its exact queue and message")
        return evidence
    if kind in ("ci", "publication_ci", "proposal_merged"):
        result_id = evidence.get("result_id")
        if (set(evidence) != {"result_id", "observed_at", "detail"}
                or not isinstance(result_id, str)
                or MESSAGE_ID.fullmatch(result_id) is None):
            raise ConversionError(
                "wait-result resolution requires exactly result_id, observed_at and detail")
        try:
            timestamp(evidence.get("observed_at"), "wait-result observation")
            detail = evidence.get("detail")
            if (not isinstance(detail, dict)
                    or any(not isinstance(key, str) for key in detail)):
                raise ConversionError(
                    "wait-result detail must be a JSON object with string keys")
            encoded = canonical(detail)
        except ConversionError:
            raise
        except (TypeError, ValueError, RecursionError, UnicodeError) as exc:
            raise ConversionError(
                "wait-result detail is not canonical JSON: " + str(exc)) from None
        if len(encoded) > 131072:
            raise ConversionError("wait-result detail exceeds its declared bound")
        return evidence
    subject = wait.get("subject")
    if (set(evidence) != {"event", "digest", "rev", "state"}
            or not isinstance(subject, dict)
            or evidence.get("event") != subject.get("id")
            or not isinstance(evidence.get("event"), str)
            or ITEM_ID.fullmatch(evidence["event"]) is None
            or not isinstance(evidence.get("digest"), str)
            or DIGEST.fullmatch(evidence["digest"]) is None
            or type(evidence.get("rev")) is not int
            or not 1 <= evidence["rev"] <= MAX_REVISIONS
            or evidence.get("state") not in ("done", "dropped")):
        raise ConversionError(
            "object resolution requires exact terminal work-item evidence")
    return evidence


def append_resolution(queue, schema: dict, *, previous: dict,
                      previous_event_id: str, expected_rev: int, actor: str,
                      evidence: dict | None, now: str | None = None,
                      message_lookup=None, snapshot_lookup=None,
                      wait_event_lookup=None, seal_event=None) -> dict:
    """Resolve one live inline or sealed split blocked wait as a single open transition.

    Code-change, object, outside-fact and receipt-routed waits are accepted.
    The caller supplies the exact evidence projection: a changed published
    snapshot for code_change, the replayed terminal digest of the queue
    projection for an object subject, the exact queue and message id of the
    outside-fact observation, or {result_id, observed_at, detail} for a
    ci/publication_ci/proposal_merged result. For publication_ci only, None
    requests supersession evidence from the authorized snapshot reader.
    The writer validates shape and wait binding; result truth and snapshot
    retention stay the store's authority
    (cross-item history was checked when the wait was written). An object wait
    cannot target its own item. For outside-fact and receipt waits the writer
    reuses the replay predicates before the first queue append, checking the
    exact current wait event and deterministic refs plus the exact trusted
    host fact identity, body binding and availability through trusted
    authorized lookups. A missing or unavailable lookup fails closed and
    caller evidence is never trusted. For sealed waits the writer checks
    the guarded split overlay and, for code changes, the snapshot binding.
    Publication supersession also binds delivery to the referenced host
    transition and requires the publisher decision and receipt. For objects
    it checks evidence shape and subject; the planner must replay the target.
    A refused first attempt appends nothing so a corrected retry can succeed.
    """
    if not isinstance(previous, dict):
        raise ConversionError("invalid previous work item")
    item = previous.get("item")
    if not isinstance(item, str):
        raise ConversionError("previous work item has no identity")
    if not isinstance(previous.get("title"), str):
        raise ConversionError("previous work item has no title")
    if previous.get("kind") not in ("item", "transition"):
        raise ConversionError("previous work item is not an item or transition view")
    if previous.get("status") != "blocked":
        raise ConversionError("wait resolutions require a blocked item")
    wait = previous.get("wait")
    if not isinstance(wait, dict) or wait.get("kind") not in (
            "code_change", "object_resolved", "outside_fact",
            "ci", "publication_ci", "proposal_merged"):
        raise ConversionError(
            "only code-change, object, outside-fact or receipt waits can be resolved locally")
    if type(expected_rev) is not int or expected_rev < 1:
        raise ConversionError("previous work-item revision is invalid")
    if previous.get("rev") != expected_rev:
        raise ConversionError("previous work-item revision does not match")
    if not isinstance(actor, str) or IDENTIFIER.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    if previous.get("holder") != "role:" + actor:
        raise ConversionError("wait resolution must be written by the current holder")
    if seal_event is not None:
        if actor != "worker" or previous_event_id != chain_message_id_v5(item, expected_rev, "wait"):
            raise ConversionError("invalid sealed resolution predecessor")
    else:
        if previous_event_id != _message_id(item, expected_rev, "transition"):
            raise ConversionError("previous event does not match the replayed revision")
        if _normalized_wait(wait) != wait:
            raise ConversionError("wait resolution does not match an exact local wait")
    _refuse_self_object_wait(item, wait)
    superseded = evidence is None and wait["kind"] == "publication_ci"
    if superseded:
        evidence = work_view.supersession_evidence(snapshot_lookup, previous, wait, previous_event_id)
    else:
        evidence = _checked_resolution_evidence(wait, evidence)
    stamp = _stamp(now)
    wait_digest = hashlib.sha256(canonical(wait)).hexdigest()
    resolution = {
        "kind": "superseded" if superseded else "due", "evidence": evidence,
        "wait_rev": expected_rev, "wait_digest": wait_digest,
        "resolved_at": stamp,
    }
    record = {
        "title": previous["title"],
        "status": "open",
        "rev": expected_rev + 1,
        "holder": actor,
        "reason": WAIT_RESOLUTION_REASON,
        "updated_at": stamp,
        "delivery_schema": 1,
        "delivery": _previous_delivery(previous),
        "wait_resolution": resolution,
    }
    if "body" in previous:
        record["description"] = previous["body"]
    if "scope" in previous:
        record["scope"] = previous["scope"]
    _item_refs(record, previous)
    body_previous = dict(previous)
    if "delivery_schema" in body_previous:
        body_previous["delivery"] = work_view.delivery_value(body_previous)
    body = chain_body(record, item, record["rev"], "transition", schema,
                      previous=body_previous, status="open",
                      reason=WAIT_RESOLUTION_REASON)
    work_view.check_immutable_fields(previous, body, has_description=True)
    work_view.check_event_scope(previous, body, "transition")
    work_view.check_live_transition(
        previous, {"author": "role:" + actor}, body, resolution)
    work_view.check_transition_effect(previous, body)
    refs = [previous_event_id]
    if superseded:
        body.update(snapshot=evidence["snapshot_id"], publication_id=evidence["publication_id"])
    elif wait["kind"] == "code_change":
        # The queue retains declared digest fields, not nested proof evidence.
        body["snapshot"] = evidence["snapshot_id"]
    elif wait["kind"] == "outside_fact":
        refs.append(evidence["message_id"])
    elif wait["kind"] in ("ci", "publication_ci", "proposal_merged"):
        refs.append(evidence["result_id"])
    guard = {}
    holder = "role:" + actor
    wait_event = None
    if seal_event is not None:
        overlay = sealed_successor(previous, wait, body)
        guard, tail = _tail_guard(queue, previous_event_id, actor, seal_event, overlay)
        if wait["kind"] == "code_change":
            _trusted_snapshot(snapshot_lookup, evidence["snapshot_id"], evidence["code_digest"], "sealed resolution")
        elif superseded:
            # The guarded overlay pins the wait, not the delivery. Match the
            # latter against the host transition the overlay must reference.
            wait_event = work_view.check_row(tail, 0, require_author=True)
            transition_id = chain_message_id_v5(item, expected_rev, "transition")
            try:
                transition = queue.message(transition_id, holder)
            except Exception:
                raise ConversionError("sealed publication transition unavailable") from None
            transition = work_view.check_row(transition, 0, require_author=True)
            if (transition["id"] != transition_id or transition["author"] != "host"
                    or transition.get("queue") != "work" or transition["seq"] >= wait_event["seq"]
                    or transition["body"].get("kind") != "transition"
                    or any(transition["body"].get(k) != previous.get(k) for k in (
                        "item", "rev", "status", "holder", "scope", "delivery", "delivery_schema", "smoke_refs"))):
                raise ConversionError("sealed publication transition mismatch")
    elif wait["kind"] in ("outside_fact", "ci", "publication_ci", "proposal_merged"):
        existing = _existing_live_event(queue, item, record["rev"], "transition", actor)
        if superseded and existing is None:
            guard, wait_event = _tail_guard(queue, previous_event_id, actor)
        if existing is None or superseded:
            try:
                if wait_event_lookup is not None:
                    wait_event = wait_event_lookup(previous_event_id)
                elif wait_event is None:
                    wait_event = queue.message(previous_event_id, holder)
            except Exception:
                raise ConversionError("wait resolution current wait event is unavailable") from None
            if not isinstance(wait_event, dict):
                raise ConversionError("wait resolution current wait event is missing")
            if expected_rev < 2:
                raise ConversionError("previous event does not match the replayed revision")
            previous_kind = "item" if expected_rev == 2 else "transition"
            work_view.check_resolution_wait_event(
                wait_event, wait, item=item, rev=expected_rev, holder=holder,
                expected_id=previous_event_id, expected_ref=_message_id(item, expected_rev - 1, previous_kind))
            if superseded and work_view.delivery_value(wait_event["body"]) != record["delivery"]:
                raise ConversionError("publication delivery mismatch")

    def verify_resolution(current, bundle, row, event):
        if event is None or superseded:
            return  # Already committed or verified above against trusted facts.
        check = (work_view.check_outside_fact_resolution if wait["kind"] == "outside_fact"
                 else work_view.check_wait_result_resolution)
        check(current["wait"], bundle, event, row, message_lookup=message_lookup)

    bundle = work_view.checked_wait_resolution(
        previous, {"author": holder, "refs": refs, "at": stamp},
        body, verify_resolution, wait_event=wait_event)
    if bundle is None or bundle["evidence"] != evidence:
        raise ConversionError("wait resolution bundle does not match its evidence")
    message = queue.append(
        "work", body, "role:" + actor, refs=refs,
        id=_message_id(item, record["rev"], "transition"),
        now=record["updated_at"], **guard,
    )
    record["updated_at"] = _committed_timestamp(message)
    record["wait_resolution"] = {**resolution,
                                 "resolved_at": record["updated_at"]}
    return {"item": item, "record": record, "message": message}


def append_blocked(queue, schema: dict, *, previous: dict,
                   previous_event_id: str, expected_rev: int, actor: str, smoke_refs=None,
                   wait: dict, reason: str | None = None,
                   now: str | None = None,
                   object_wait_query=None, object_wait_chain_limit=None,
                   object_wait_snapshot_lookup=None,
                   object_wait_message_lookup=None) -> dict:
    """Append one blocked transition with a CI wait or a local/outside-fact wait.

    The transition itself carries the canonical wait payload, so a crash can
    never publish a blocked revision without its wait. Archive conversion keeps
    its separate same-revision wait message; replay accepts both forms. An
    object wait validates cross-item target history and cycles through a
    caller-supplied trusted exact work-history query; without it the wait fails
    closed before anything is appended.
    """
    if not isinstance(previous, dict):
        raise ConversionError("invalid previous work item")
    item = previous.get("item")
    if not isinstance(item, str):
        raise ConversionError("previous work item has no identity")
    if not isinstance(previous.get("title"), str):
        raise ConversionError("previous work item has no title")
    if previous.get("kind") not in ("item", "transition"):
        raise ConversionError("previous work item is not an item or transition view")
    if previous.get("status") != "doing":
        raise ConversionError("blocked transitions require a doing item")
    if previous.get("wait") is not None:
        raise ConversionError("doing item already has a wait")
    if type(expected_rev) is not int or expected_rev < 1:
        raise ConversionError("previous work-item revision is invalid")
    if previous.get("rev") != expected_rev:
        raise ConversionError("previous work-item revision does not match")
    if not isinstance(actor, str) or IDENTIFIER.fullmatch(actor) is None:
        raise ConversionError("invalid work-item actor")
    if previous.get("holder") != "role:" + actor:
        raise ConversionError("blocked transition must be written by the current holder")
    reason = _checked_reason(reason)
    normalized = _normalized_wait(wait)
    _refuse_self_object_wait(item, normalized)
    previous_kind = "item" if expected_rev == 1 else "transition"
    if previous_event_id != _message_id(item, expected_rev, previous_kind):
        raise ConversionError("previous event does not match the replayed revision")

    record = {
        "title": previous["title"],
        "status": "blocked",
        "rev": expected_rev + 1,
        "holder": actor,
        "reason": reason,
        "updated_at": _stamp(now),
        "delivery_schema": 1,
        "delivery": _previous_delivery(previous),
    }
    if "body" in previous:
        record["description"] = previous["body"]
    if "scope" in previous:
        record["scope"] = previous["scope"]
    _item_refs(record, previous, smoke_refs)
    payload = json.dumps(normalized, ensure_ascii=False, sort_keys=True,
                         separators=(",", ":"), allow_nan=False)
    body_previous = dict(previous)
    if "delivery_schema" in body_previous:
        body_previous["delivery"] = work_view.delivery_value(body_previous)
    body = chain_body(record, item, record["rev"], "transition", schema,
                      previous=body_previous, status="blocked", reason=reason)
    body["wait"] = payload
    work_view.check_immutable_fields(previous, body, has_description=True)
    work_view.check_event_scope(previous, body, "transition")
    work_view.check_live_transition(
        previous, {"author": "role:" + actor}, body)
    work_view.check_live_wait_holder(
        previous, {"author": "role:" + actor}, body)
    work_view.check_transition_effect(previous, body, replacement_wait=True)
    work_view.parsed_wait(payload, schema)
    if normalized.get("kind") == "object_resolved":
        if _existing_live_event(queue, item, record["rev"], "transition", actor) is None:
            _check_object_wait_history(
                item, normalized, schema,
                object_wait_query=object_wait_query,
                object_wait_chain_limit=object_wait_chain_limit,
                object_wait_snapshot_lookup=object_wait_snapshot_lookup,
                object_wait_message_lookup=object_wait_message_lookup,
            )
    message = queue.append(
        "work", body, "role:" + actor, refs=[previous_event_id],
        id=_message_id(item, record["rev"], "transition"),
        now=record["updated_at"],
    )
    record["updated_at"] = _committed_timestamp(message)
    return {"item": item, "record": record, "wait": normalized,
            "message": message}
