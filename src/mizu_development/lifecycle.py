"""Successors and recorded transition authority for development work items."""
from typing import NamedTuple

from mizu.errors import Denied, LimitExceeded, MissingPublicationReceipt
from mizu.fs import PREVIEW_BYTES, canonical, digest, identifier, now
from mizu_development.creation import SEED_FIELDS, validate_origin, validate_scope
from mizu.source_refs import validate_source_refs
from . import completion, waits

OPEN_STATUS_ORDER = {"doing": 0, "blocked": 1, "open": 2}
OPEN_STATUSES = tuple(OPEN_STATUS_ORDER)
HOLDING = ("doing", "blocked")  # statuses that may carry a wait or a delivery
TERMINALS = ("done", "dropped")
STATUSES = ("open", "doing", "blocked", *TERMINALS)


def doing_start(previous, record):
    """Hold start: the first doing revision since the last non-doing one."""
    return (previous or record["updated_at"]) if record["status"] == "doing" else None


MAX_REOPEN_REV = 252  # Leaves four appends for reopen/claim/bind/close before 256.
_RESET = {**dict.fromkeys(completion.PROOF_FIELDS), "delivery_schema": 1}
DELIVERY_EVENT_FIELDS = SEED_FIELDS | _RESET.keys() | {
    "actor", "transition", "reason", "wait", "scope", "blocked_since", "delivery"}
_REQUEST_FIELDS = (DELIVERY_EVENT_FIELDS - _RESET.keys() - {"status", "transition"}
                   | {"from"})


def manual_holder(current, status, actor):
    return (actor if status == "doing" else
            (current["holder"] or actor) if status == "blocked" else None)


def expand_request(message, item_id, ordinal):
    """Decode a self-contained subscription; full history still checks its chain and pins."""
    if "wait_request" not in message:
        return message
    request = message["wait_request"]
    if (set(message) != {"wait_request"} or not isinstance(request, dict)
            or request.keys() - {"description", "source_refs"} != _REQUEST_FIELDS
            or request["id"] != item_id or type(request["rev"]) is not int
            or request["rev"] != ordinal or ordinal < 2 or request["from"] not in ("open", "doing", "blocked")
            or not isinstance(request["wait"], dict) or not isinstance(request["wait"].get("kind"), str)):
        raise Denied("Invalid work-item wait request")
    identifier(request["actor"])
    identifier(request["holder"])
    record = {**request, **_RESET, "status": "blocked"}
    record["transition"] = {"from": record.pop("from"), "to": "blocked"}
    return record


def successor(current, status, actor, holder, reason, *, stamp=None):
    """Inherit descriptive fields, delivery and source pins, not one-shot evidence."""
    record = {**current, "rev": current["rev"] + 1, "status": status,
              "updated_at": now() if stamp is None else stamp, "actor": actor, "holder": holder, "reason": reason,
              "transition": {"from": current["status"], "to": status},
              "wait": None, **_RESET, "scope": current.get("scope"), "delivery": current.get("delivery")}
    record["blocked_since"] = waits.blocked_start(current, record)
    record.pop("reopen", None)
    record.pop("wait_resolution", None)
    for key in completion.COMPLETION_FIELDS:
        record.pop(key, None)
    return record


def held_open_by_other(item, actor):
    return item["status"] == "open" and item["holder"] not in (None, actor)


def _check_open_holder(previous, actor):
    if held_open_by_other(previous, actor):
        raise Denied("Held-open work belongs to its holder")


def manual_plan(previous, *, status, actor, reason):
    """Policy-only base of a manual successor: holder, status, reason, reset fields."""
    _check_open_holder(previous, actor)
    holder = manual_holder(previous, status, actor)
    return successor(previous, status, actor, holder, reason)


def _completion_inputs(store, actor, status, snapshot_id, evidence):
    config = store.completion_evidence
    policy = config.for_actor(actor)
    contract = config.policies.get(policy) if status == "done" else None
    if status == "done" and contract is None:
        raise Denied("Unknown completion contract")
    if status != "done" and evidence is not None:
        raise Denied(f"{policy}: inline evidence is accepted only for done")
    return policy, contract, status == "doing" and snapshot_id is not None


def complete(store, current, record, *, item_id, actor, status, wait, snapshot_id,
             scope, source_refs, evidence):
    """Apply host-side effects to a planned successor against the locked head."""
    policy, contract, binding_request = _completion_inputs(store, actor, status, snapshot_id, evidence)
    registered = None
    if wait is not None:
        if status not in ("blocked", "doing"):
            raise Denied("Only blocked or doing work items carry waits")
        registered = waits.register(store, wait, item_id=item_id, actor=actor,
                                    holder=record["holder"], status=status)
    record["wait"] = registered
    completion.attach(store, current, record, policy, contract, snapshot_id, evidence, binding_request)
    if scope is not None:
        record["scope"] = scope
    if source_refs is not None:
        record["source_refs"] = source_refs
    if status == "blocked" and registered is not None:
        request = {key: value for key, value in record.items()
                   if key not in _RESET and key not in ("status", "transition")}
        return {"wait_request": {**request, "from": current["status"]}}
    return record


def manual(store, item_id, *, status, actor, reason, wait, snapshot_id, scope,
           source_refs, evidence):
    """Plan guards before locking, but select and build steps only on the locked head."""
    _, contract, binding_request = _completion_inputs(store, actor, status, snapshot_id, evidence)
    publication = (binding_request or status in ("blocked", "doing") and waits.needs_publication_lock(wait)
                   or contract is not None and snapshot_id is not None and contract.needs_publication_lock())

    def step(status, snapshot_id, reason=None, wait=None, scope=None, source_refs=None, evidence=None):
        def build(current):
            record = manual_plan(current, status=status, actor=actor, reason=reason)
            return complete(store, current, record, item_id=item_id, actor=actor, status=status,
                            wait=wait, snapshot_id=snapshot_id, scope=scope,
                            source_refs=source_refs, evidence=evidence)
        return build

    def bind_steps(current):
        # A synthetic claim must not satisfy an original-holder requirement.
        if (current["status"] not in HOLDING or current.get("delivery") is not None
                or rule.require_holder and current["holder"] != actor):
            return ()
        claim = (step("doing", None),) if current["status"] == "blocked" else ()
        return (*claim, step("doing", snapshot_id))

    rule = contract.ordinary if contract is not None else None
    implicit = (rule is not None and rule.require_delivery and rule.require_snapshot
                and snapshot_id is not None and wait is None)
    build = step(status, snapshot_id, reason, wait, scope, source_refs, evidence)

    def request_retirement(expected_rev):
        req = retirement_request(item_id, expected_rev, status, actor, reason)
        if any(value is not None for value in (wait, snapshot_id, scope, source_refs)):
            raise Denied("Retirement cannot change scope, evidence, references or waits")
        return req

    return build, publication, request_retirement, bind_steps if implicit else None


def _valid_reason(reason):
    return isinstance(reason, str) and reason.strip() and len(reason) <= 4000


def validate_reopen_reason(reason):
    if not _valid_reason(reason):
        raise Denied("Completion reopen reason must be nonblank text of 1-4000 characters")


def reopen(current, actor, reason):
    if current["status"] != "done":
        raise Denied("Completion reopening requires a done work item")
    if current["rev"] > MAX_REOPEN_REV:
        raise Denied("Completion reopening requires revision headroom: current rev must be <= 252")
    validate_reopen_reason(reason)
    record = successor(current, "open", actor, None, reason)
    record.update(delivery=None,
                  reopen={"challenged_rev": current["rev"], "challenger": actor,
                          "reason_digest": digest(canonical(reason))})
    return record


def check_blocked_liveness(store, current, blocked_waiter, ci_unreachable, *, status, reason) -> None:
    """Check the pre-lock CI hint against the locked wait without adapter I/O."""
    if not blocked_waiter:
        return
    blocked_wait = blocked_waiter.get("wait")
    if (isinstance(blocked_wait, dict)
            and blocked_wait.get("kind") in ("ci", "publication_ci")):
        if ci_unreachable is None:
            raise Denied("Cannot verify CI wait reachability: work-item change index "
                         "unavailable; retry after locked recovery")
        if (current["status"] == "blocked"
                and waits.ci_wait_identity(blocked_waiter) not in ci_unreachable):
            raise Denied("Cannot verify CI wait reachability: the blocked wait changed; "
                         "re-read and retry")
    hints = ci_unreachable if ci_unreachable is not None else {}
    state = waits.liveness(store, blocked_wait, None, item=blocked_waiter,
                           ci_unreachable=hints)
    needs_open = state["state"] in ("terminal", "impossible")
    if needs_open and (status == "blocked" or (status == "doing" and current["status"] == "blocked")):
        raise Denied(f"Reopen blocked work with a reason before renewing its wait: {state['reason']}")
    if (status == "open" and needs_open
            and (not isinstance(reason, str) or not reason.strip())):
        raise Denied("Reopening blocked work requires a reason")


class Transition(NamedTuple):
    """Replayed facts the lifecycle policy reads; no live policy decided them."""
    actor: str
    status: str
    reopening: bool
    binding: bool
    release: bool
    scope_changed: bool
    refs_changed: bool
    wait_changed: bool


def replay_transition(store, previous: dict, record: dict, *, verify_snapshots: bool = True,
                      allow_missing_proof: bool = False) -> Transition:
    """Replay a record against history: self-describing facts and retained references only.

    Nothing here consults live policy. The record's own declared contract, the
    immutable chain and the store's retained waits, snapshots and receipts decide.
    Only replay tolerates absent proof bytes.
    """
    from mizu_development.work_history import MAX_REVISIONS, _timestamp
    from .wait_resolutions import validate_resolution

    if "blocked_since" not in record:
        raise Denied("Work-item transition is missing required blocked_since")
    fields = record.keys() - completion.COMPLETION_FIELDS - {"source_refs", "description", "wait_resolution", "reopen"}
    if fields != DELIVERY_EVENT_FIELDS or ("description" in record) != ("description" in previous):
        raise Denied("Invalid work-item transition fields")
    completion.validate_fields(record, previous_status=previous["status"])
    if "source_refs" in previous and "source_refs" not in record:
        raise Denied("A transition cannot remove its source reference field")
    if "source_refs" in record:
        validate_source_refs(record["source_refs"])
    if record["blocked_since"] != waits.blocked_start(previous, record):
        raise Denied("Blocked start does not match work-item history")
    actor = identifier(record["actor"])
    reopening = "reopen" in record
    if reopening:
        marker, reason = record["reopen"], record["reason"]
        if (previous["status"] != "done" or record["status"] != "open"
                or previous["rev"] > MAX_REOPEN_REV
                or not isinstance(marker, dict)
                or set(marker) != {"challenged_rev", "challenger", "reason_digest"}
                or type(marker["challenged_rev"]) is not int
                or marker["challenged_rev"] != previous["rev"]
                or marker["challenger"] != actor
                or not _valid_reason(reason)
                or marker["reason_digest"] != digest(canonical(reason))
                or record.get("scope") != previous.get("scope")
                or "wait_resolution" in record
                or any(record.get(key) is not None for key in
                       ("holder", "wait", "delivery", "blocked_since", *completion.PROOF_FIELDS))):
            raise Denied("Invalid audited completion reopen marker or state")
    validate_origin(record["origin"])
    status = record["status"]
    previous_scope = previous.get("scope")
    record_scope = record["scope"]
    if record_scope is not None:
        validate_scope(record_scope)
    scope_changed = record_scope != previous_scope
    wait_changed = (status == previous["status"] == "doing"
                    and (record.get("wait") or None) != (previous.get("wait") or None))
    refs_changed = record.get("source_refs", []) != previous.get("source_refs", [])
    binding = completion.validate_delivery(
        store, previous, record, verify_snapshots=verify_snapshots)
    release = (status == previous["status"] == "open" and previous["holder"] is not None
               and record["holder"] is None and "wait_resolution" not in record)
    if (any(record[key] != previous[key] for key in ("id", "title", "origin", "created_at")
            + (("description",) if "description" in previous else ()))
            or type(record["rev"]) is not int or record["rev"] != previous["rev"] + 1
            or record["rev"] > MAX_REVISIONS
            or not _timestamp(record["updated_at"])
            or record["transition"] != {"from": previous["status"], "to": status}):
        raise Denied("Invalid work-item revision chain")
    if "wait_resolution" in record:
        validate_resolution(store, previous, record, allow_missing_proof=allow_missing_proof)
    if status in ("blocked", "doing") and record["wait"] is not None:
        try:
            waits.stored(store, record["wait"], item=record)
        except MissingPublicationReceipt:
            if not allow_missing_proof:
                raise
    elif record["wait"] is not None:
        raise Denied("Only blocked or doing work items carry waits")
    completion.validate_completion(store, record)
    return Transition(actor=actor, status=status, reopening=reopening, binding=binding,
                      release=release, scope_changed=scope_changed,
                      refs_changed=refs_changed, wait_changed=wait_changed)


def validate_policy(previous: dict, record: dict, facts: Transition) -> None:
    """Apply the lifecycle policy a replayed record must satisfy.

    This is the deployment-owned half: the status machine, holder rules and
    reason requirements. A driver that writes records can own it while the
    host keeps ``replay_transition``.
    """
    status = facts.status
    if (status not in STATUSES or (previous["status"] == "done" and not facts.reopening)
            or (previous["status"] == "dropped" and status != "done")
            or (status == previous["status"] and not facts.scope_changed and not facts.refs_changed
                and not facts.binding and not facts.release and not facts.wait_changed)):
        raise Denied("Invalid work-item status transition")
    _check_open_holder(previous, facts.actor)
    if "wait_resolution" not in record and record["holder"] != manual_holder(
            previous, status, facts.actor):
        raise Denied("Invalid work-item revision chain")
    reason = record["reason"]
    if reason is not None and (not isinstance(reason, str) or not reason.strip()):
        raise Denied("Work-item reason must be nonempty text")
    if status == "dropped" and reason is None:
        raise Denied("Dropping a work item requires a reason")


def validate_transition(store, previous: dict, record: dict, *, verify_snapshots: bool = True,
                        allow_missing_proof: bool = False):
    """Replay the host-owned record, then apply the policy it declares."""
    facts = replay_transition(store, previous, record,
                              verify_snapshots=verify_snapshots,
                              allow_missing_proof=allow_missing_proof)
    validate_policy(previous, record, facts)


def retirement_request(item_id, expected_rev, status, actor, reason):
    from mizu_development.work_history import MAX_REVISIONS
    identifier(actor)
    if (type(expected_rev) is not int or expected_rev != MAX_REVISIONS
            or status != "dropped" or not _valid_reason(reason)):
        raise Denied("Exhausted work requires explicit dropped retirement with a 1-4000 character reason")
    try:
        reason.encode("utf-8")
    except UnicodeEncodeError:
        raise Denied("Retirement reason must be valid UTF-8") from None
    return {"id": item_id, "expected_rev": expected_rev, "status": status,
            "actor": actor, "reason": reason.strip()}


def _require_exhausted(current, actor):
    from mizu_development.work_history import MAX_REVISIONS
    if current["rev"] != MAX_REVISIONS or current["status"] not in OPEN_STATUS_ORDER:
        raise Denied("Retirement requires an exhausted nonterminal work item")
    _check_open_holder(current, actor)


def replay_retirement(current, record, chain_sha256):
    """Validate the optional final message against every replayed revision."""
    from mizu_development.work_history import _timestamp
    if record is None:
        return current
    fields = {"schema", "request", "request_sha256", "chain_sha256", "created_at"}
    req = record.get("request")
    if (set(record) != fields or type(record.get("schema")) is not int
            or record["schema"] != 1 or not isinstance(req, dict)
            or set(req) != {"id", "expected_rev", "status", "actor", "reason"}
            or record.get("chain_sha256") != chain_sha256
            or not _timestamp(record.get("created_at"))):
        raise Denied("Invalid work-item retirement binding or fields")
    normalized = retirement_request(current["id"], req["expected_rev"], req["status"], req["actor"], req["reason"])
    if req != normalized or record["request_sha256"] != digest(canonical(normalized)):
        raise Denied("Invalid work-item retirement request identity")
    _require_exhausted(current, req["actor"])
    return _project_retirement(current, record)


def retire(current, req, state):
    """Only exact retries may reuse the committed projection and timestamp."""
    record = state["record"]
    if record is not None:
        if record["request"] != req:
            raise Denied("Work-item retirement conflicts with the committed request")
        return record, state["head"]
    _require_exhausted(current, req["actor"])
    record = {"schema": 1, "request": req, "request_sha256": digest(canonical(req)),
              "chain_sha256": state["chain_sha256"], "created_at": now()}
    if len(canonical(record)) > PREVIEW_BYTES:
        raise LimitExceeded("Work-item retirement exceeds byte bound")
    return record, _project_retirement(current, record)


def _project_retirement(current, record):
    req = record["request"]
    projected = {**current, "status": "dropped", "holder": None, "wait": None,
                 "actor": req["actor"], "reason": req["reason"], "updated_at": record["created_at"],
                 "transition": {"from": current["status"], "to": "dropped"},
                 "snapshot_id": None, "verification": None, "delivered_tree": None,
                 "verification_scope": None}
    projected.pop("wait_resolution", None)
    if len(canonical(projected)) > PREVIEW_BYTES:
        raise LimitExceeded("Work-item event exceeds byte bound")
    return projected
