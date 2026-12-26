"""Exact VCS change-proposal merge waits on work items.

Registration requires an exact publication receipt and a host-recorded complete
enumeration observation in the configured queue; stored waits keep only their
receipt-pinned endpoints. A complete poll retains immutable per-revision
source evidence for every current matching wait. The worker producer validates
that host evidence against exact native history before writing its result
queue; configured non-worker holders retain their direct SharedRecords delivery.
Observations and acknowledgements never transition a work item.
"""
from __future__ import annotations

import heapq
import re

from mizu_development.ci_observation import POLL_STATE_FILE
from mizu.errors import Denied, LimitExceeded
from mizu.fs import MAX_FRAME, DIGEST, canonical, digest, identifier, lock, read_json
from mizu.kernel.queues import QueueStore
from mizu_development.publication import Publication
from mizu.shared_records import (RECORD_BYTES, RECEIPT_BYTES, KindPolicy, SharedRecords,
                             _token, complete_selected, validate_selected,
                             wait_page_bytes as _page_bytes)
from mizu.smoke_refs import validate_refs
from mizu_development.work_history import MAX_REVISIONS
from mizu_development.work_rows import timestamp_order
from mizu_development import lifecycle
from mizu_development import vcs
from mizu_development import vcs_responses

KIND = "proposal_merged"
FIELDS = {"kind", "publication_id", "proposal_id"}
_MESSAGE_ID = re.compile("[0-9a-f]{32}\\Z")
#: Singleton fact lines of a proposal observation used by a wait.
_FACTS = frozenset({"id", "state", "head", "base", "enumeration"})


def _proposal_id(value) -> str:
    if (not isinstance(value, str) or not value or len(value) > 128):
        raise Denied("Invalid VCS proposal id for a merge wait")
    vcs._reject_terminal_controls(value, "Invalid VCS proposal id for a merge wait")
    return value


def _facts(body: str) -> dict:
    found = {}
    for line in body.splitlines():
        name, sep, value = line.partition(": ")
        if sep and name in _FACTS:
            if name in found:
                raise Denied("Ambiguous proposal observation")
            found[name] = value
    return found


def observation(store, proposal_id: str, *, actor=None):
    """Read the latest complete observation by its fact-derived message id.

    The poll publishes one bounded proposal-id -> message-id inventory for each
    complete enumeration before writing any row. Registration reads that exact
    id, then the host-authored message it names; a missing, foreign, misplaced
    or edited body cannot pin a wait. Actor inspection additionally requires
    readable, due, unreplaced facts with explicit identity and completeness;
    it never consumes a message or recovers a pending operation.
    """
    try:
        inventory = read_json(store.root / POLL_STATE_FILE, {})
        if not isinstance(inventory, dict):
            raise Denied("Invalid VCS poll state")
        complete = inventory.get("proposal_complete_messages")
        if not isinstance(complete, dict) or len(complete) > vcs_responses.MAX_PROPOSALS:
            raise Denied("Invalid complete proposal inventory")
        for key, message_id in complete.items():
            _proposal_id(key)
            if not isinstance(message_id, str) or not _MESSAGE_ID.fullmatch(message_id):
                raise Denied("Invalid complete proposal inventory")
    except (OSError, ValueError, TypeError) as exc:
        raise Denied("Complete proposal inventory is unavailable") from exc
    message_id = complete.get(proposal_id)
    if message_id is None or (actor is not None and list(complete.values()).count(message_id) != 1):
        raise Denied("Proposal merge wait requires a complete proposal observation")
    return exact_observation(store, proposal_id, message_id, actor=actor)


def exact_observation(store, proposal_id: str, message_id: str, *, actor):
    """Validate one retained host message, without asserting inventory freshness."""
    if not isinstance(message_id, str) or not _MESSAGE_ID.fullmatch(message_id):
        raise Denied("Invalid proposal observation id")
    queue = store.vcs.get("observation_queue")
    if not isinstance(queue, str) or not queue or queue not in store.queues:
        raise Denied("Proposal merge wait requires a configured observation queue")
    messages = QueueStore(store.root, store.queues)
    message = (messages._message_by_id(message_id) if actor is None else
               messages.message(message_id, actor, no_recovery=True))
    if (message is None or "replaced_by" in message or message.get("id") != message_id
            or message.get("queue") != queue or message.get("author") != "host"):
        raise Denied("Proposal observation is not a host-recorded complete message")
    body = message.get("body")
    if (not isinstance(body, dict) or set(body) != {"title", "body"}
            or not isinstance(body["title"], str) or not isinstance(body["body"], str)):
        raise Denied("Proposal observation body is unavailable")
    if vcs_responses._proposal_message_id(proposal_id, body["title"], body["body"]) != message_id:
        raise Denied("Proposal observation id differs from its facts")
    facts = _facts(body["body"])
    if actor is not None and (facts.get("id") != proposal_id or facts.get("enumeration") != "complete"):
        raise Denied("Expected the exact complete proposal observation")
    state = facts.get("state")
    title = f"Proposal {proposal_id} {state}"[:vcs_responses.MAX_PROPOSAL_TITLE_CHARS]
    if state not in vcs_responses.PROPOSAL_STATES or body["title"] != title:
        raise Denied("Proposal observation is not a complete proposal fact")
    endpoints = {}
    for key in ("head", "base"):
        parts = facts.get(key, "").rsplit(" ", 2)
        if len(parts) != 3:
            raise Denied("Unpinned proposal endpoint")
        endpoints[key] = vcs_responses._check_endpoint(dict(zip(("repo", "ref", "sha"), parts)))
    return message_id, state, endpoints


def normalize(store, value, *, stored=False):
    """Validate a new wait against the observation, or a stored wait against its pins."""
    fields = FIELDS | {"head", "base"} if stored else FIELDS
    if not isinstance(value, dict) or set(value) != fields or value.get("kind") != KIND:
        raise Denied("Invalid proposal_merged wait fields")
    proposal_id = _proposal_id(value["proposal_id"])
    if stored:
        endpoints = {key: vcs_responses._check_endpoint(value[key]) for key in ("head", "base")}
        if any(set(endpoint) != {"repo", "ref", "sha"} for endpoint in endpoints.values()):
            raise Denied("Proposal wait requires pinned head and base endpoints")
    receipt = Publication.read_receipt(store.root, value["publication_id"])
    if not stored:
        _, _, endpoints = observation(store, proposal_id)
    if any(set(endpoint) != {"repo", "ref", "sha"} for endpoint in endpoints.values()):
        raise Denied("Proposal wait requires pinned head and base endpoints")
    if (vcs._short_branch_name(endpoints["head"]["ref"])
            != vcs._short_branch_name(receipt["branch"])
            or endpoints["head"]["sha"] != receipt["published_sha"]):
        raise Denied("Proposal head differs from the publication receipt")
    return {**value, **endpoints}


def _items(store):
    for item in store.current_items(statuses=lifecycle.HOLDING):
        if (item.get("wait") or {}).get("kind") == KIND:
            yield item


def _record_id(item):
    return f"proposal-wait:{item['id']}:{item['rev']}"


def _validate(subject, payload):
    if (set(subject) != {"work_item", "rev", "holder"}
            or type(subject["rev"]) is not int or not 1 <= subject["rev"] <= MAX_REVISIONS
            or set(payload) != {"kind", "trust", "work_item", "rev", "holder", "wait", "state"}
            or payload["kind"] != KIND or payload["state"] != "merged"
            or payload["trust"] != "external-untrusted"
            or any(payload[key] != subject[key] for key in subject)):
        raise Denied("Invalid proposal merge event")
    identifier(subject["work_item"])
    identifier(subject["holder"])
    wait = payload["wait"]
    if (not isinstance(wait, dict)
            or set(wait) - {"smoke_refs"} != FIELDS | {"head", "base"}
            or wait.get("kind") != KIND
            or not isinstance(wait.get("publication_id"), str)
            or not DIGEST.fullmatch(wait["publication_id"])):
        raise Denied("Invalid proposal merge binding")
    _proposal_id(wait["proposal_id"])
    validate_refs(wait.get("smoke_refs", []))
    for key in ("head", "base"):
        if set(vcs_responses._check_endpoint(wait[key])) != {"repo", "ref", "sha"}:
            raise Denied("Unpinned proposal merge endpoint")


def shared_store(store):
    return SharedRecords(store.root, {"proposal.wait": KindPolicy(
        frozenset({"host.vcs"}), _validate, maximum=8192)})


def _envelope(item):
    subject = {"work_item": item["id"], "rev": item["rev"], "holder": item["holder"]}
    return {"schema": 1, "id": _record_id(item), "kind": "proposal.wait",
            "created_at": item["updated_at"], "writer": "host.vcs", "subject": subject,
            "payload": {**subject, "kind": KIND, "trust": "external-untrusted",
                        "wait": item["wait"], "state": "merged"}}


def observe(project, rows):
    """Retain merge facts per current wait from a complete host enumeration.

    The worker producer uses this immutable source only inside the host and
    appends a separate result to ``work_wait_results``. Other holders also use
    the source through their configured SharedRecords delivery route.
    """
    if not isinstance(rows, list) or len(rows) > vcs_responses.MAX_PROPOSALS:
        raise Denied("Invalid complete proposal enumeration")
    by_id = {row["id"]: row for row in rows}
    if len(by_id) != len(rows):
        raise Denied("Duplicate VCS proposal id")
    store = project.work_items
    with lock(store.root / "locks" / "records.lock"):
        shared = shared_store(store)
        indexed = store.receipt_wait_items(wait_kinds=(KIND,))
        items = _items(store) if indexed is None else indexed
        for item in items:
            wait = item["wait"]
            row = by_id.get(wait["proposal_id"])
            if (row is not None and row["state"] == "merged"
                    and all(row[key] == wait[key] for key in ("head", "base"))):
                normalize(store, wait, stored=True)
                envelope = _envelope(item)
                if item["holder"] == "worker":
                    from mizu_development.work_wait_results import has_durable_result
                    if has_durable_result(project, item, envelope["payload"]):
                        continue
                shared.put(envelope, writer="host.vcs")


def evidence(store, item):
    """Read exact host-retained merge evidence before recipient filtering.

    Only a complete-enumeration poll writes this envelope. The worker producer
    reads it internally; non-worker holders use its separate delivery route.
    Callers hold the item lock, and acknowledgement never proves a merge.
    """
    observed = merge_record(store, item)
    if observed is None:
        return None
    if observed[0] != _envelope(item):
        raise Denied("Proposal evidence binding changed")
    return observed


def merge_record(store, item):
    """Read by revision before delivery filtering; caller must bind the envelope."""
    shared = shared_store(store)
    record_id = _record_id(item)
    # Distinguish absence from unsafe/corrupt evidence; never repair it.
    if shared._read(shared.record_name(record_id), RECORD_BYTES) is None:
        if shared._read(shared._receipt_name(item["holder"], record_id), RECEIPT_BYTES) is not None:
            raise Denied("Proposal receipt has no record")
        return None
    return shared.get(record_id)


def retire_worker_source(store, item):
    """Retire one worker-only source after result append or exact supersession.

    The caller owns ``records.lock`` and has established that this immutable
    wait revision no longer needs its source. Non-worker deliveries retain the
    shared envelope and receipt under their existing acknowledgement contract.
    """
    if (item.get("holder") != "worker" or item.get("status") not in lifecycle.HOLDING
            or (item.get("wait") or {}).get("kind") != KIND):
        return False
    shared = shared_store(store)
    record_id = _record_id(item)
    if shared._read(shared.record_name(record_id), RECORD_BYTES) is None:
        if shared._read(shared._receipt_name("worker", record_id), RECEIPT_BYTES) is not None:
            raise Denied("Proposal receipt has no record")
        return False
    envelope, computed = shared.get(record_id)
    if envelope != _envelope(item):
        raise Denied("Proposal source differs from its exact wait")
    shared._retire(record_id, writer="host.vcs", role="worker", expected_digest=computed)
    return True


def _event(role, envelope, computed):
    return {**envelope["payload"], "record_id": envelope["id"],
            "record_digest": computed,
            "ack_token": _token(role, envelope["id"], computed)}


def _candidates(store, role, *, limit):
    shared = shared_store(store)
    selected = []
    indexed = store.receipt_wait_items(wait_kinds=(KIND,))
    items = _items(store) if indexed is None else indexed
    for item in items:
        if item["holder"] != role:
            continue
        observed = evidence(store, item)
        if observed is None:
            continue
        envelope, computed = observed
        if shared.received(role, envelope["id"], computed):
            continue
        selected.append(((timestamp_order(item["updated_at"]), item["id"]), envelope))
        selected = heapq.nsmallest(limit, selected, key=lambda pair: pair[0])
    if _page_bytes([]) > MAX_FRAME:
        raise LimitExceeded("Proposal wait page metadata exceeds byte bound")
    return shared, selected


def _events(shared, role, selected, *, persist):
    events, manifest = [], ()
    for (_, _), envelope in selected:
        computed = digest(canonical(envelope))
        event = _event(role, envelope, computed)
        if _page_bytes(events + [event]) > MAX_FRAME:
            if not events:
                raise LimitExceeded("Proposal wait event exceeds the generic prompt frame bound")
            break
        if persist:
            shared.put(envelope, writer="host.vcs")
            manifest += shared.freeze(role, [envelope["id"]])
        events.append(event)
    return events, manifest


def delivery(store, role, *, limit=10):
    """Freeze configured non-worker deliveries; no model-supplied manifest."""
    identifier(role)
    if type(limit) is not int or not 1 <= limit <= 100:
        raise Denied("Invalid proposal wait delivery limit")
    if role == "worker":
        return [], ()
    with lock(store.root / "locks" / "records.lock"):
        shared, selected = _candidates(store, role, limit=limit)
        return _events(shared, role, selected, persist=True)


def pending(store, role, *, limit=10):
    return delivery(store, role, limit=limit)[0]


def readiness_init(store, role, *, limit=10):
    """Start a read-only accumulator; the caller holds ``records.lock``."""
    identifier(role)
    if type(limit) is not int or not 1 <= limit <= 100:
        raise Denied("Invalid proposal wait delivery limit")
    return {"role": role, "limit": limit, "shared": shared_store(store), "selected": []}


def readiness_feed(state, store, item):
    """Feed one fully reconstructed work item to the proposal accumulator."""
    if (item["status"] not in lifecycle.HOLDING
            or (item.get("wait") or {}).get("kind") != KIND
            or item["holder"] != state["role"]):
        return
    try:
        observed = evidence(store, item)
        if observed is None:
            return
        envelope, computed = observed
        if shared_store(store).received(state["role"], envelope["id"], computed):
            return
        key = ((timestamp_order(item["updated_at"]), item["id"]), envelope)
    except (Denied, LimitExceeded, OSError, ValueError):
        return  # one broken waiter cannot hide another item's evidence
    state["selected"].append(key)
    state["selected"] = heapq.nsmallest(state["limit"], state["selected"],
                                        key=lambda pair: pair[0])


def readiness_events(state):
    """Finalize without writes: no read-only probe may create evidence."""
    return _events(state["shared"], state["role"], state["selected"], persist=False)[0]


def validate_selection(context, tokens):
    validate_selected(context, shared_store(context.project.work_items),
                      context.proposal_wait_manifest, tokens, "Proposal")


def complete(context, finished):
    """Apply explicitly selected frozen proposal-wait receipts after success."""
    complete_selected(context, finished, shared_store(context.project.work_items),
                      context.proposal_wait_manifest, "Proposal")
