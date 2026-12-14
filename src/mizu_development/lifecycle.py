"""Successors and recorded transition authority for development work items."""
from mizu.errors import Denied, LimitExceeded, MissingPublicationReceipt
from mizu.fs import PREVIEW_BYTES, canonical, digest, identifier, now
from mizu_development.creation import SEED_FIELDS, validate_origin, validate_scope
from . import completion, waits

OPEN_STATUS_ORDER = {"doing": 0, "blocked": 1, "open": 2}
TERMINALS = ("done", "dropped")
STATUSES = ("open", "doing", "blocked", *TERMINALS)
MAX_REOPEN_REV = 252  # Leaves four appends for reopen/claim/bind/close before 256.
#: Records written before the delivery claim existed keep the older field
#: set. They stay readable history; a closure written now always carries the
#: claim, and the ledger refuses one that cannot state it.
LEGACY_EVENT_FIELDS = SEED_FIELDS | {"actor", "transition", "reason", "wait", "snapshot_id",
                                    "verification"}
#: Records written before the scope existed carry the delivery claim
#: but no scope. They stay readable history.
DELIVERED_EVENT_FIELDS = LEGACY_EVENT_FIELDS | {"delivered_tree"}
#: Pre-delivery-schema records carry scope but no explicit delivery binding.
SCOPED_EVENT_FIELDS = DELIVERED_EVENT_FIELDS | {"scope"}
#: Every transition written now carries the delivery-schema
#: projection; older shapes remain readable without rewriting their history.
DELIVERY_EVENT_FIELDS = SCOPED_EVENT_FIELDS | {"delivery_schema", "delivery", "verification_scope"}
# Description is immutable, scope optional on older records.
_EVENT_SHAPES = {
    described: {frozenset(base | scope | ({"description"} if described else set()))
                for base in (DELIVERY_EVENT_FIELDS, DELIVERED_EVENT_FIELDS, LEGACY_EVENT_FIELDS)
                for scope in (set(), {"scope"})}
    for described in (False, True)
}


def manual_holder(current, status, actor):
    return (actor if status == "doing" else
            (current["holder"] or actor) if status == "blocked" else None)


_RESET = {"snapshot_id": None, "verification": None, "delivered_tree": None,
          "delivery_schema": 1, "verification_scope": None}
_REQUEST_FIELDS = (DELIVERY_EVENT_FIELDS - _RESET.keys() - {"status", "transition"}
                   | {"from", "blocked_since"})


def expand_request(message, item_id, ordinal):
    """Decode a self-contained subscription; full history still checks its chain and pins."""
    if "wait_request" not in message:
        return message
    request = message["wait_request"]
    if (set(message) != {"wait_request"} or not isinstance(request, dict)
            or request.keys() - {"description", "smoke_refs"} != _REQUEST_FIELDS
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
    """Inherit descriptive fields, delivery and smoke pins, not one-shot evidence."""
    record = {**current, "rev": current["rev"] + 1, "status": status,
              "updated_at": now() if stamp is None else stamp, "actor": actor, "holder": holder, "reason": reason,
              "transition": {"from": current["status"], "to": status},
              "wait": None, **_RESET, "scope": current.get("scope"), "delivery": current.get("delivery")}
    record["blocked_since"] = waits.blocked_start(current.get("blocked_since"), record)
    record.pop("reopen", None)
    record.pop("wait_resolution", None)
    return record


def _check_holder(previous, status, actor, policy):
    completion.check_holder(previous, status, actor, policy)
    _check_open_holder(previous, actor)


def _check_open_holder(previous, actor):
    if previous["status"] == "open" and previous["holder"] not in (None, actor):
        raise Denied("Held-open work belongs to its holder")


def manual(store, item_id, *, status, actor, reason, wait, snapshot_id, scope, smoke_refs, evidence):
    """Plan the publication guard before locking; build only against locked history."""
    policy, binding_request = completion.select(
        store.completion_evidence, actor, status, snapshot_id, evidence)
    publication_wait = (status in ("blocked", "doing") and waits.needs_publication_lock(wait))

    def build(current, _previous):
        _check_holder(current, status, actor, policy)
        holder = manual_holder(current, status, actor)
        registered = None
        if wait is not None:
            if status not in ("blocked", "doing"):
                raise Denied("Only blocked or doing work items carry waits")
            registered = waits.register(store, wait, item_id=item_id, actor=actor, holder=holder, status=status)
        record = successor(current, status, actor, holder, reason)
        record["wait"] = registered
        completion.attach(store, current, record, policy, snapshot_id, evidence, binding_request)
        if scope is not None:
            record["scope"] = scope
        if smoke_refs is not None:
            record["smoke_refs"] = smoke_refs
        if status == "blocked" and registered is not None:
            request = {key: value for key, value in record.items()
                       if key not in _RESET and key not in ("status", "transition")}
            return {"wait_request": {**request, "from": current["status"]}}
        return record

    def request_retirement(expected_rev):
        req = retirement_request(item_id, expected_rev, status, actor, reason)
        if any(value is not None for value in (wait, snapshot_id, scope, smoke_refs)):
            raise Denied("Retirement cannot change scope, evidence, references or waits")
        return req

    return build, binding_request or publication_wait, request_retirement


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
    record = successor(current, "open", actor, None, reason)
    record.update(delivery=None, delivery_schema=current.get("delivery_schema", 1),
                  reopen={"challenged_rev": current["rev"], "challenger": actor,
                          "reason_digest": digest(canonical(reason))})
    record.pop("completion_policy", None)
    record.pop("completion_evidence", None)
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


def validate_transition(store, previous: dict, record: dict, *, verify_snapshots: bool = True,
                         allow_missing_proof: bool = False, blocked_since=None):
    """Return the blocked start across legacy revisions; only replay tolerates absent proof bytes."""
    from mizu.work_items import MAX_REVISIONS, _timestamp
    from .wait_resolutions import validate_resolution

    fields = set(record) - {"smoke_refs", "blocked_since", "wait_resolution",
                            "completion_policy", "completion_evidence", "reopen"}
    policy = completion.stored_policy(record)
    if "blocked_since" in previous and "blocked_since" not in record:
        raise Denied("A transition cannot remove its blocked start")
    since = record.get("blocked_since")
    if since is not None and not _timestamp(since):
        raise Denied("Invalid blocked start timestamp")
    if "smoke_refs" in previous and "smoke_refs" not in record:
        raise Denied("A transition cannot remove its smoke reference field")
    if fields not in _EVENT_SHAPES["description" in previous]:
        raise Denied("Invalid work-item transition fields")
    start = waits.blocked_start(previous.get("blocked_since", blocked_since), record)
    if "blocked_since" in record and since != start:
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
                or any(key in record for key in ("completion_policy", "completion_evidence", "wait_resolution"))
                or any(record.get(key) is not None for key in
                       ("holder", "wait", "snapshot_id", "verification", "delivered_tree",
                        "verification_scope", "delivery", "blocked_since"))):
            raise Denied("Invalid audited completion reopen marker or state")
    validate_origin(record["origin"], stored=True)
    status = record["status"]
    previous_scope = previous.get("scope")
    record_scope = record.get("scope")
    if record_scope is not None:
        validate_scope(record_scope)
    scope_changed = record_scope != previous_scope
    wait_changed = (status == previous["status"] == "doing"
                    and (record.get("wait") or None) != (previous.get("wait") or None))
    refs_changed = (record.get("smoke_refs", []) != previous.get("smoke_refs", [])
                    or (record.get("wait") or {}).get("smoke_refs", []) !=
                       (previous.get("wait") or {}).get("smoke_refs", []))
    binding, delivery_snapshot = completion.validate_delivery(
        store, previous, record, verify_snapshots=verify_snapshots)
    release = (status == previous["status"] == "open" and previous["holder"] is not None
               and record["holder"] is None and "wait_resolution" not in record)
    if (status not in STATUSES or (previous["status"] == "done" and not reopening)
            or (previous["status"] == "dropped" and status != "done")
            or (status == previous["status"] and not scope_changed and not refs_changed
                and not binding and not release and not wait_changed)):
        raise Denied("Invalid work-item status transition")
    _check_holder(previous, status, actor, policy)
    if "wait_resolution" in record:
        validate_resolution(store, previous, record, allow_missing_proof=allow_missing_proof)
    elif record["holder"] != manual_holder(previous, status, actor):
        raise Denied("Invalid work-item revision chain")
    if (any(record[key] != previous[key] for key in ("id", "title", "origin", "created_at")
            + (("description",) if "description" in previous else ()))
            or type(record["rev"]) is not int or record["rev"] != previous["rev"] + 1
            or record["rev"] > MAX_REVISIONS
            or not _timestamp(record["updated_at"])
            or record["transition"] != {"from": previous["status"], "to": status}):
        raise Denied("Invalid work-item revision chain")
    reason = record["reason"]
    if reason is not None and (not isinstance(reason, str) or not reason.strip()):
        raise Denied(f"{policy}: Work-item reason must be nonempty text" if status == "done"
                     else "Work-item reason must be nonempty text")
    if status == "dropped" and reason is None:
        raise Denied("Dropping a work item requires a reason")
    if status in ("blocked", "doing") and record["wait"] is not None:
        try:
            waits.stored(store, record["wait"], item=record)
        except MissingPublicationReceipt:
            if not allow_missing_proof:
                raise
    elif record["wait"] is not None:
        raise Denied("Only blocked or doing work items carry waits")
    completion.validate_completion(store, previous, record, policy, delivery_snapshot)
    return start


def retirement_request(item_id, expected_rev, status, actor, reason):
    from mizu.work_items import MAX_REVISIONS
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
    from mizu.work_items import MAX_REVISIONS
    if current["rev"] != MAX_REVISIONS or current["status"] not in OPEN_STATUS_ORDER:
        raise Denied("Retirement requires an exhausted nonterminal work item")
    _check_open_holder(current, actor)


def replay_retirement(current, record, chain_sha256):
    """Validate the optional final message against every replayed revision."""
    from mizu.work_items import _timestamp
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
