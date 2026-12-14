"""Append, validate and acknowledge Stage-3 wait results without mutating work."""
from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Mapping
from dataclasses import asdict
from functools import partial

from work_records import DIGEST as _DIGEST, ITEM_ID as _ITEM, MAX_REVISIONS, MESSAGE_ID as _ID
from mizu import ci_waits, vcs
from mizu.errors import Denied, MizuError

from mizu.fs import canonical, digest, loads_finite
from mizu.kernel import QueueStore
from mizu.kernel.queue_query import MAX_CURSOR_CHARS
from mizu.kernel.queues import INTEGER_LIMIT, ExpectedReferenceUnavailable
from mizu.message_acks import Source
from mizu.publication import SHA
from mizu.shared_records import Delivery, SharedRecords, _token

QUEUE = "work_wait_results"
ACK_QUEUE = "work_wait_result_acks"
_ROLE = "worker"
_HOLDER = f"role:{_ROLE}"
MAX_DETAIL = 131072
_RESULT_KINDS = {"ci": ("ci",), "publication_ci": ("publication_recorded", "ci"),
                 "proposal_merged": ("proposal_merged",)}
_PAGE_SIZE = 16
_MAX_PAGES = 16
_QUERY_FIELDS = frozenset({"seq", "queue", "id", "author", "removed", "message"})
_ACK_QUERY_FIELDS = _QUERY_FIELDS | {"at", "deliver_at"}
_FIELDS = {"kind", "work_item", "wait_event", "wait_rev", "holder", "wait_digest",
           "source_digest", "observed_at", "detail"}
_ACK_FIELDS = {"source_queue", "source_id", "source_digest", "source_refs_digest", "ack_token", "principal"}
_MESSAGE_FIELDS = {"queue", "seq", "id", "author", "at", "deliver_at", "refs", "body"}


def _wait_binding(event: object, holder: str) -> tuple[dict, dict]:
    body = event.get("body") if isinstance(event, dict) else None
    if (not isinstance(body, dict) or event.get("queue") != "work"
            or event.get("removed", False) is not False):
        raise ValueError("result requires an exact work wait event")
    if body.get("kind") == "wait":
        if not isinstance(body.get("body"), str):
            raise ValueError("result requires an exact work wait event")
        encoded_wait = body["body"]
    elif (body.get("kind") == "transition" and body.get("status") == "blocked"
          and isinstance(body.get("wait"), str)):
        encoded_wait = body["wait"]
    else:
        raise ValueError("result requires an exact work wait event")
    item, event_id, rev = body.get("item"), event.get("id"), body.get("rev")
    if (not isinstance(item, str) or not _ITEM.fullmatch(item)
            or not isinstance(event_id, str) or not _ID.fullmatch(event_id)
            or type(rev) is not int or not 1 <= rev <= MAX_REVISIONS
            or body.get("status") not in ("blocked", "doing")
            or holder != _HOLDER or body.get("holder", holder) != holder):
        raise ValueError("invalid work wait binding")
    try:
        wait = loads_finite(encoded_wait)
        wait_digest = digest(canonical(wait))
    except (ValueError, RecursionError):
        raise ValueError("invalid work wait JSON") from None
    wait_kind = wait.get("kind") if isinstance(wait, dict) else None
    if not isinstance(wait_kind, str) or wait_kind not in _RESULT_KINDS:
        raise ValueError("unsupported work wait kind for results")
    return ({"work_item": item, "wait_event": event_id, "wait_rev": rev,
             "holder": holder, "wait_digest": wait_digest}, wait)


def _binding(kind: str, event: object, holder: str) -> dict:
    binding, wait = _wait_binding(event, holder)
    if kind not in _RESULT_KINDS[wait["kind"]]:
        raise ValueError("result kind does not match the work wait kind")
    return {"kind": kind, **binding}


def _timestamp(value: object) -> dt.datetime:
    if not isinstance(value, str) or len(value) > 64:
        raise ValueError("expected a bounded, timezone-aware ISO timestamp")
    try:
        instant = dt.datetime.fromisoformat(value)
    except ValueError:
        raise ValueError("expected a bounded, timezone-aware ISO timestamp") from None
    if instant.tzinfo is None or instant.utcoffset() is None:
        raise ValueError("expected a bounded, timezone-aware ISO timestamp")
    return instant


def _decode_detail(text: object) -> tuple[dict, str]:
    if not isinstance(text, str) or len(text) > MAX_DETAIL:
        raise ValueError("result detail exceeds its character bound or is not text")
    raw = text.encode("utf-8")
    if len(raw) > MAX_DETAIL:
        raise ValueError("result detail exceeds its UTF-8 byte bound")
    detail = loads_finite(text)
    if not isinstance(detail, dict) or canonical(detail) != raw:
        raise ValueError("result detail must be a canonical JSON object")
    return detail, digest(raw)


def _result_id(body: dict) -> str:
    return digest(canonical(["work-wait-result-v1", body["kind"], body["wait_event"],
                             body["source_digest"]]))[:32]


def build_result(kind: str, wait_event: dict, *, holder: str, observed_at: str, detail: dict) -> dict:
    """Build append arguments from a replayed wait event and preserved source detail."""
    result = _result_args(_binding(kind, wait_event, holder), detail)
    _timestamp(observed_at)
    result["body"]["observed_at"] = observed_at
    return result


def _result_args(binding: dict, detail: dict) -> dict:
    try:
        text = canonical(detail).decode("utf-8")
    except (TypeError, ValueError, RecursionError):
        raise ValueError("result detail is not JSON") from None
    decoded, source_digest = _decode_detail(text)
    if decoded != detail:
        raise ValueError("result detail is not lossless JSON")
    body = {**binding, "source_digest": source_digest, "detail": text}
    return {"id": _result_id(body), "body": body, "refs": [body["wait_event"]]}


def validate_result(row: object, wait_event: dict, *, holder: str) -> dict:
    """Check an authenticated queue read against the replayed wait; return decoded detail.

    The caller establishes the event and holder by replay. A caller using this
    result to resolve a wait must also establish that the wait is current. This
    checks the envelope and bindings, not source truth.
    """
    if (not isinstance(row, dict) or row.get("queue") != QUEUE or row.get("author") != "host"
            or row.get("removed", False) is not False):
        raise ValueError("result requires an authenticated host row in work_wait_results")
    body = row.get("body")
    if not isinstance(body, dict) or set(body) != _FIELDS:
        raise ValueError("invalid wait result fields")
    binding = _binding(body["kind"], wait_event, holder)
    if (row.get("refs") != [binding["wait_event"]] or type(body["wait_rev"]) is not int
            or any(body[key] != value for key, value in binding.items())):
        raise ValueError("result does not bind the exact work wait event")
    _timestamp(body["observed_at"])
    detail, source_digest = _decode_detail(body["detail"])
    if body["source_digest"] != source_digest or row.get("id") != _result_id(body):
        raise ValueError("result source digest or deterministic id does not match")
    return detail


def _query_indexed_rows(queue_query: Callable[[dict], dict], queue: str,
                       field: str, value: str, fields: frozenset[str], label: str,
                       *, where: dict | None = None) -> list[dict]:
    """Exhaust one bounded exact-index query with a stable view and row order."""
    query = {"scope": {"field": field, "value": value},
             "select": sorted(fields), "limit": _PAGE_SIZE, "count": True}
    if where is not None:
        query["where"] = where
    args = {"queue": queue, "query": query}
    cursor = view_at = None
    cursors, ids = set(), set()
    rows = []
    previous_seq = INTEGER_LIMIT + 1
    for _ in range(_MAX_PAGES):
        page = queue_query(args if cursor is None else {**args, "cursor": cursor})
        if (not isinstance(page, dict) or not {"view_at", "next", "pending", "more", "count"} <= page.keys()
                or not isinstance(page.get("rows"), list) or len(page["rows"]) > _PAGE_SIZE):
            raise ValueError(f"malformed {label} query page")
        stamp = page["view_at"]
        _timestamp(stamp)
        if view_at is not None and stamp != view_at:
            raise ValueError(f"inconsistent {label} query view_at")
        view_at = stamp
        cursor = page["next"]
        if cursor is None:
            if page["pending"] is not False or page["more"] is not False:
                raise ValueError(f"{label} query history is incomplete")
        elif (not isinstance(cursor, str) or not cursor.strip() or len(cursor) > MAX_CURSOR_CHARS
              or cursor in cursors or page["pending"] is not True or page["more"] is not None
              or page["count"] is not None):
            raise ValueError(f"invalid {label} query continuation")
        if cursor is not None:
            cursors.add(cursor)

        for row in page["rows"]:
            if not isinstance(row, dict) or row.keys() != fields or row["queue"] != queue:
                raise ValueError(f"malformed {label} query row")
            seq, identifier = row["seq"], row["id"]
            if (type(seq) is not int or not 1 <= seq < previous_seq
                    or not isinstance(identifier, str) or not _ID.fullmatch(identifier) or identifier in ids):
                raise ValueError(f"invalid {label} query order or identity")
            previous_seq = seq
            ids.add(identifier)
            rows.append(row)

        if cursor is None:
            if type(page["count"]) is not int or page["count"] != len(ids):
                raise ValueError(f"{label} query count does not match its history")
            return rows
    raise ValueError(f"{label} query exceeds {_MAX_PAGES} pages")


def query_current_candidates(queue_query: Callable[[dict], dict],
                             wait_event: dict, *, holder: str) -> list[tuple[dict, dict]]:
    """Return authenticated live candidate rows with decoded details.

    Run the bounded, exhaustive, stable-view non-consuming ``work_wait_results``
    query for the exact wait event and validate each row with
    :func:`validate_result` against the replayed wait and holder. Duplicate
    live result kinds are refused. This performs no deliveries, writes or
    acknowledgements; the caller establishes that the wait is current and, for
    consuming reads, performs exact point reads only after this query is
    exhausted. Validation failures raise ``ValueError`` (or
    ``TypeError``/``RecursionError`` from decoded JSON); query-reader exceptions
    propagate. No partial result is returned.
    """
    binding, _ = _wait_binding(wait_event, holder)
    indexed = _query_indexed_rows(
        queue_query, QUEUE, "body.wait_event", binding["wait_event"], _QUERY_FIELDS,
        "wait result", where={"op": "eq", "field": "removed", "value": False})
    candidates = []
    for row in indexed:
        message = row["message"]
        if (row["removed"] is not False or row["author"] != "host"
                or not isinstance(message, dict) or set(message) != {"body", "refs"}
                or not isinstance(message["body"], dict) or type(message["body"].get("wait_rev")) is not int
                or not isinstance(message["refs"], list)):
            raise ValueError("malformed or unavailable live wait result query row")
        if message["body"].get("wait_event") != binding["wait_event"]:
            raise ValueError("wait result query row is outside the exact wait event scope")
        candidates.append({"queue": QUEUE, "seq": row["seq"], "id": row["id"],
                           "author": row["author"], **message})

    kinds: set[str] = set()
    pairs: list[tuple[dict, dict]] = []
    for candidate in candidates:
        detail = validate_result(candidate, wait_event, holder=holder)
        kind = candidate["body"]["kind"]
        if kind in kinds:
            raise ValueError(f"duplicate live wait result kind: {kind}")
        kinds.add(kind)
        pairs.append((candidate, detail))
    return pairs


def _ack_expected(candidate: object) -> tuple[str, str, str, str]:
    """Return (body digest, refs digest, token, id) for one live result candidate."""
    if (not isinstance(candidate, dict) or candidate.get("queue") != QUEUE
            or not isinstance(candidate.get("id"), str) or not _ID.fullmatch(candidate["id"])
            or not isinstance(candidate.get("body"), dict)
            or not isinstance(candidate.get("refs"), list)):
        raise ValueError("invalid wait result candidate for acknowledgement query")
    try:
        body_digest = digest(canonical(candidate["body"]))
        refs_digest = digest(canonical(candidate["refs"]))
    except (TypeError, ValueError, RecursionError):
        raise ValueError("invalid wait result candidate for acknowledgement query") from None
    token = Source(QUEUE, candidate["id"], body_digest, refs_digest, ACK_QUEUE).token(_ROLE)
    return body_digest, refs_digest, token, token[:32]


def _validate_ack_row(row: dict, candidate: dict, body_digest: str, refs_digest: str,
                      token: str, ack_id: str) -> dict:
    """Check one live acknowledgement query row against the exact candidate."""
    body, refs = row["body"], row["refs"]
    _timestamp(row["at"])
    if row["deliver_at"] is not None:
        raise ValueError("wait result acknowledgement must be immediate")
    if (row["author"] != "host" or not isinstance(body, dict) or set(body) != _ACK_FIELDS
            or body["source_queue"] != QUEUE or body["principal"] != _HOLDER):
        raise ValueError("invalid wait result acknowledgement fields")
    if (not isinstance(body["source_id"], str) or not _ID.fullmatch(body["source_id"])
            or body["source_id"] != candidate["id"] or refs != [candidate["id"]]):
        raise ValueError("wait result acknowledgement query row is outside the exact result scope")
    if (not isinstance(body["source_digest"], str) or not _DIGEST.fullmatch(body["source_digest"])
            or not isinstance(body["source_refs_digest"], str)
            or not _DIGEST.fullmatch(body["source_refs_digest"])
            or not isinstance(body["ack_token"], str) or not _DIGEST.fullmatch(body["ack_token"])
            or body["source_digest"] != body_digest or body["source_refs_digest"] != refs_digest):
        raise ValueError("wait result acknowledgement digest does not match the exact result")
    binding = Source(QUEUE, body["source_id"], body["source_digest"],
                     body["source_refs_digest"], ACK_QUEUE)
    expected = binding.token(_ROLE)
    if body["ack_token"] != expected or body["ack_token"] != token:
        raise ValueError("wait result acknowledgement token does not match")
    if row["id"] != expected[:32] or row["id"] != ack_id:
        raise ValueError("wait result acknowledgement id does not match")
    return {"queue": ACK_QUEUE, "seq": row["seq"], "id": row["id"],
            "author": row["author"], "body": body, "refs": refs}


def query_ack_receipt(queue_query: Callable[[dict], dict], candidate: dict) -> dict | None:
    """Return the verified live acknowledgement row for one exact candidate, or None.

    Query only ``work_wait_result_acks`` through its exact ``body.source_id``
    index for the candidate id. The bounded, exhaustive, stable-view
    non-consuming pages (16 rows, 16 pages) include removed rows; any removed,
    malformed, duplicate, unexhausted or inconsistent evidence raises
    ``ValueError`` (or ``TypeError``/``RecursionError`` from decoded JSON).
    Each live row is checked as host-authored, immediately available, and
    timestamped; it must have the exact acknowledgement schema,
    ``source_queue`` ``work_wait_results``, ``source_id`` equal to the candidate
    id, ``refs`` exactly ``[candidate id]``, source and refs digests against the
    exact candidate body and refs, the computed
    ``mizu.message_acks.Source(..., ACK_QUEUE).token('worker')``, row id equal
    to ``token[:32]`` and principal ``role:worker``. More than one live row
    for the same candidate is refused. This performs no deliveries, writes,
    removals or acknowledgements; ``None`` is only the absence of a live
    receipt in this view, never proof of historical non-acknowledgement.
    No partial result is returned.
    """
    body_digest, refs_digest, token, ack_id = _ack_expected(candidate)
    candidate_id = candidate["id"]
    rows = _query_indexed_rows(
        queue_query, ACK_QUEUE, "body.source_id", candidate_id, _ACK_QUERY_FIELDS,
        "wait result acknowledgement")
    ack_rows = []
    for row in rows:
        message = row["message"]
        if row["removed"] is not False:
            raise ValueError("removed wait result acknowledgement query row")
        if (row["author"] != "host"
                or not isinstance(message, dict) or set(message) != {"body", "refs"}
                or not isinstance(message["body"], dict)
                or not isinstance(message["refs"], list)):
            raise ValueError("malformed wait result acknowledgement query row")
        if message["body"].get("source_id") != candidate_id:
            raise ValueError("wait result acknowledgement query row is outside the exact result scope")
        ack_rows.append({"queue": ACK_QUEUE, "seq": row["seq"], "id": row["id"],
                         "author": row["author"], "at": row["at"],
                         "deliver_at": row["deliver_at"], **message})

    if not ack_rows:
        return None
    validated = [_validate_ack_row(row, candidate, body_digest, refs_digest, token, ack_id)
                 for row in ack_rows]
    if len(validated) != 1:
        raise ValueError("duplicate live wait result acknowledgement")
    return validated[0]


def read_current_results(queue_query: Callable[[dict], dict], message_read: Callable[[str], dict | None],
                         wait_event: dict, *, holder: str) -> list[tuple[dict, dict]]:
    """Return (delivered message with original ack_token, decoded detail) pairs.

    Use authorized readers and the exact current wait and holder established
    by complete work_view replay. The result index cannot establish currency.
    Exhaust the non-consuming query before requesting any deliveries. A
    failure returns no results; point reads already made still count as
    deliveries, not acknowledgements. Neither reader establishes source truth
    or changes work status.
    """
    pairs = query_current_candidates(queue_query, wait_event, holder=holder)

    results = []
    for candidate, detail in pairs:
        delivery = message_read(candidate["id"])
        if (not isinstance(delivery, dict) or set(delivery) != _MESSAGE_FIELDS | {"ack_token", "ack_handle"}
                or "removed" in delivery
                or any(delivery.get(key) != value for key, value in candidate.items())):
            raise ValueError("exact wait result delivery is unavailable or differs from the query")
        _timestamp(delivery["at"])
        if delivery["deliver_at"] is not None:
            _timestamp(delivery["deliver_at"])
        token = delivery["ack_token"]
        expected = Source(QUEUE, delivery["id"], digest(canonical(delivery["body"])),
                          digest(canonical(delivery["refs"])), ACK_QUEUE).token(_ROLE)
        if token != expected:
            raise ValueError("wait result delivery has no exact ack_token")
        results.append((delivery, detail))
    return results


def _read_message(store: QueueStore, message_id: str, *, missing_ok: bool = False) -> dict | None:
    try:
        return store.message(message_id, "host")
    except Denied as exc:
        # QueueStore has no typed not-found exception for an exact read.
        if missing_ok and str(exc) == f"No message {message_id}":
            return None
        raise


def _read_exact(store: QueueStore, queue: str, message_id: str, *, missing_ok: bool = False) -> dict | None:
    row = _read_message(store, message_id, missing_ok=missing_ok)
    if row is None and missing_ok:
        return None
    if (not isinstance(row, dict) or row.get("queue") != queue or row.get("id") != message_id
            or type(row.get("seq")) is not int or not 1 <= row["seq"] <= INTEGER_LIMIT):
        raise ValueError("invalid exact queue row")
    return row


def _host_message(row: dict) -> None:
    if set(row) != _MESSAGE_FIELDS or row["author"] != "host":
        raise ValueError("expected a live immutable host message")
    _timestamp(row["at"])
    if row["deliver_at"] is not None:
        _timestamp(row["deliver_at"])


def _tombstone(row: dict) -> dict:
    fact = row["removed"]
    if (set(row) != {"queue", "seq", "id", "removed"} or not isinstance(fact, dict)
            or set(fact) != {"by", "at", "id", "binding"} or fact["id"] != row["id"]
            or fact["by"] not in ("host", "operator")):
        raise ValueError("invalid wait result tombstone")
    _timestamp(fact["at"])
    binding = fact["binding"]
    if (not isinstance(binding, dict)
            or set(binding) != {"author", "body_digest", "refs_digest", "deliver_at"}
            or binding["author"] != "host"
            or any(not isinstance(binding[key], str) or not _DIGEST.fullmatch(binding[key])
                   for key in ("body_digest", "refs_digest"))):
        raise ValueError("invalid wait result tombstone binding")
    if binding["deliver_at"] is not None:
        _timestamp(binding["deliver_at"])
    return binding


def _check_source_binding(row: dict, body_digest: str, refs_digest: str) -> str | None:
    if row.get("queue") != QUEUE:
        raise ValueError("expected a work_wait_results source")
    if "removed" in row:
        binding = _tombstone(row)
    else:
        _host_message(row)
        binding = {"author": row["author"], "body_digest": digest(canonical(row["body"])),
                   "refs_digest": digest(canonical(row["refs"])), "deliver_at": row["deliver_at"]}
    if ({key: binding.get(key) for key in ("author", "body_digest", "refs_digest")}
            != {"author": "host", "body_digest": body_digest, "refs_digest": refs_digest}):
        raise ValueError("source binding does not match the exact host result body and refs")
    return binding["deliver_at"]


def validate_resolution_result(row: dict, wait_event: dict, *, holder: str, wait_kind: str,
                               bundle: dict, resolution_at: str) -> None:
    """Match the compact resolution proof against a live result or its bound removal."""
    evidence = bundle["evidence"]
    kind = "proposal_merged" if wait_kind == "proposal_merged" else "ci"
    result = build_result(kind, wait_event, holder=holder, observed_at=evidence["observed_at"],
                          detail=evidence["detail"])
    body = result["body"]
    if body["wait_rev"] != bundle["wait_rev"] or body["wait_digest"] != bundle["wait_digest"]:
        raise ValueError("proof does not bind the exact work wait event")
    if result["id"] != evidence["result_id"] or row.get("id") != result["id"]:
        raise ValueError("deterministic id does not match the terminal wait result")
    deliver_at = _check_source_binding(row, digest(canonical(body)), digest(canonical(result["refs"])))
    resolution_instant = _timestamp(resolution_at)
    if deliver_at is not None and _timestamp(deliver_at) >= resolution_instant:
        raise ValueError("wait result was not available by the resolution event time")


def _source_author(kind: str) -> tuple[str, str]:
    return ("proposal.wait", "host.vcs") if kind == "proposal_merged" else ("ci.wait", "host.ci")


def _source(observation: dict, binding: dict, wait: dict, lookup: Callable) -> dict:
    payload = {k: v for k, v in observation.items() if k not in ("record_id", "record_digest", "ack_token")}
    subject = {"work_item": binding["work_item"], "rev": binding["wait_rev"], "holder": _ROLE}
    kind = payload["kind"]
    proposal = kind == "proposal_merged"
    trust = "publication-record" if kind == "publication_recorded" else "external-untrusted"
    if (type(payload.get("rev")) is not int or any(payload.get(k) != v for k, v in subject.items())
            or payload.get("trust") != trust):
        raise ValueError("observation differs from work wait subject or source trust")
    wait_digest = binding["wait_digest"]
    # Legacy proposal delivery binds the entire wait rather than sending its digest.
    if payload.get("wait_digest", wait_digest if proposal else None) != wait_digest:
        raise ValueError("observation does not bind the canonical work wait")
    if proposal and (payload.get("state") != "merged" or "observed_at" in payload
                     or canonical(payload.get("wait")) != canonical(wait)):
        raise ValueError("proposal merge does not bind the complete work wait")

    record_id, record_digest = observation.get("record_id"), observation.get("record_digest")
    if observation.get("ack_token") != _token(_ROLE, record_id, record_digest):
        raise ValueError("invalid legacy observation acknowledgement token")
    envelope = lookup(record_id)
    family, writer = _source_author(kind)
    if (not isinstance(envelope, dict) or envelope.get("id") != record_id
            or (envelope.get("kind"), envelope.get("writer")) != (family, writer)
            or canonical(envelope.get("subject")) != canonical(subject)
            or canonical(envelope.get("payload")) != canonical(payload)
            or digest(canonical(envelope)) != record_digest):
        raise ValueError("observation does not match its immutable source record")
    return payload


def _verify_snapshot(payload: dict, wait: dict, receipt: Mapping) -> None:
    target = {key: wait.get(key) for key in ("snapshot_id", "code_digest")}
    observed = {key: receipt.get(key) for key in target}
    if (any(not isinstance(v, str) or not _DIGEST.fullmatch(v) for v in (*target.values(), *observed.values()))
            or any(payload.get(k) != v for k, v in target.items())):
        raise ValueError("observation requires exact wait and receipt snapshot pins")
    relation = payload.get("snapshot_relation") if payload["kind"] == "ci" else "exact"
    if relation == "strict_descendant":
        distance = payload.get("ancestry_distance")
        if (observed["snapshot_id"] == target["snapshot_id"] or payload.get("observed_snapshot") != observed
                or type(distance) is not int or distance <= 0):
            raise ValueError("invalid strict descendant receipt binding")
    elif (relation != "exact" or observed != target
          or {"observed_snapshot", "ancestry_distance"} & payload.keys()):
        raise ValueError("observation does not bind the exact wait snapshot receipt")


def _verify_receipt(payload: dict, wait: dict, lookup: Callable) -> None:
    kind = payload["kind"]
    publication_id = (wait if kind == "proposal_merged" else payload).get("publication_id")
    if not isinstance(publication_id, str) or not _DIGEST.fullmatch(publication_id):
        raise ValueError("invalid observation publication id")
    receipt = lookup(publication_id)
    if not isinstance(receipt, Mapping) or receipt.get("publication_id") != publication_id:
        raise ValueError("observation requires an exact publication receipt")
    branch, sha = receipt.get("branch"), receipt.get("published_sha")
    vcs.check_branch(branch)
    if not isinstance(sha, str) or not SHA.fullmatch(sha):
        raise ValueError("invalid receipt revision")
    if kind == "proposal_merged":
        head, base = (vcs._check_endpoint(wait.get(key)) for key in ("head", "base"))
        if ("sha" not in head or "sha" not in base or head["sha"] != sha
                or vcs._short_branch_name(head["ref"]) != vcs._short_branch_name(branch)):
            raise ValueError("proposal endpoints do not match the pinned publication")
        return

    if payload.get("branch") != branch or payload.get("sha") != sha or wait.get("branch") != branch:
        raise ValueError("observation branch or revision differs from its publication")
    if wait["kind"] == "ci":
        if (wait.get("publication_id") != publication_id or wait.get("sha") != sha
                or {"snapshot_id", "code_digest", "snapshot_relation", "observed_snapshot",
                    "ancestry_distance"} & payload.keys()):
            raise ValueError("receipt-pinned CI observation differs from its wait")
    else:
        _verify_snapshot(payload, wait, receipt)

    checks = wait.get("checks")
    ci_waits._check_names(checks)
    if kind == "publication_recorded":
        if {"checks", "conclusion", "snapshot_relation"} & payload.keys():
            raise ValueError("publication notice cannot report CI results")
        return
    rows = payload.get("checks")
    if not isinstance(rows, list) or len(rows) != len(checks):
        raise ValueError("observation must contain one row per declared check")
    terminal = ci_waits.terminal({"checks": sorted(checks), "sha": sha}, payload)
    if (terminal is None or canonical(sorted(rows, key=lambda row: row["check"])) != canonical(terminal)
            or payload.get("conclusion") != ci_waits._conclusion(terminal)):
        raise ValueError("invalid terminal CI checks or conclusion")


def append_observation(store: QueueStore, wait_event: dict, observation: dict, *, holder: str,
                       receipt_lookup: Callable[[str], Mapping], source_record_lookup: Callable[[str], dict],
                       clock: Callable[[], str]) -> dict | None:
    """Mirror a verified legacy delivery; never acknowledge it or resolve work.

    The caller supplies the exact wait event and holder from validated replay,
    an exact receipt reader and a validated immutable SharedRecords reader.
    This adapter does not establish that the wait is still current. The clock
    is needed only for a new proposal result, which has no source timestamp.
    """
    row = _append_observation(store, wait_event, observation, holder=holder,
                              receipt_lookup=receipt_lookup, source_record_lookup=source_record_lookup,
                              clock=clock)
    return None if row is None or "removed" in row else row


def _verify_observation(wait_event: dict, observation: dict, holder: str, source_record_lookup: Callable,
                        receipt_lookup: Callable) -> tuple[dict, dict]:
    binding, wait = _wait_binding(wait_event, holder)
    kind = observation.get("kind") if isinstance(observation, dict) else None
    if kind not in _RESULT_KINDS[wait["kind"]]:
        raise ValueError("observation kind does not match the work wait kind")
    result = _result_args({"kind": kind, **binding}, observation)
    payload = _source(observation, binding, wait, source_record_lookup)
    _verify_receipt(payload, wait, receipt_lookup)
    if kind != "proposal_merged":
        _timestamp(payload.get("observed_at"))
    return result, payload


def _append_observation(store: QueueStore, wait_event: dict, observation: dict, *, holder: str,
                        receipt_lookup: Callable[[str], Mapping], source_record_lookup: Callable[[str], dict],
                        clock: Callable[[], str],
                        replay_wait: Callable[[], tuple[dict, bool] | None] | None = None,
                        require_existing: bool = False,
                        expected_referrers: tuple[str, ...] | None = None) -> dict | None:
    """Return a verified result or tombstone; None only when replay proves supersession.

    A validated sealed view can supply its exact same-queue seal referrer; the
    queue guard compares that complete bounded referrer set under the append
    lock. Otherwise a new result requires the live wait to have no same-queue
    referrers. Neither guard interprets work policy.
    """
    result, payload = _verify_observation(wait_event, observation, holder, source_record_lookup, receipt_lookup)
    kind = result["body"]["kind"]
    identifier = result["id"]
    row = _read_exact(store, QUEUE, identifier, missing_ok=not require_existing)
    if row is None:
        stamp = clock() if kind == "proposal_merged" else payload["observed_at"]
        _timestamp(stamp)
        result["body"]["observed_at"] = stamp
        guard = {}
        if replay_wait is not None:
            queue = wait_event["queue"]
            exact_ref = (queue, digest(canonical(wait_event["body"])),
                         digest(canonical(wait_event["refs"])))
            if expected_referrers is None:
                guard = {"_expected_tail": (queue, wait_event["id"]),
                         "_expected_ref": exact_ref}
            else:
                guard = {"_expected_referrers": (queue, wait_event["id"], expected_referrers),
                         "_expected_ref": exact_ref}
        try:
            store.append(QUEUE, actor="host", **result, **guard)
        except ExpectedReferenceUnavailable:
            # Source and receipt already matched this exact event. Do not treat
            # refusal as supersession unless complete replay now proves it.
            if replay_wait is not None and replay_wait() == (wait_event, True):
                return None
            raise
        except (MizuError, OSError):
            row = _read_exact(store, QUEUE, identifier, missing_ok=True)
            if row is None:
                raise
        else:
            # The append may return an operation receipt if removal won the race.
            row = _read_exact(store, QUEUE, identifier)
    if "removed" in row:
        _tombstone(row)
        return row
    _host_message(row)
    validate_result(row, wait_event, holder=holder)
    if (row["deliver_at"] is not None or row["body"]["kind"] != kind
            or row["body"]["detail"] != result["body"]["detail"]):
        raise ValueError("stored result differs from the exact observation")
    return row


def append_current_observation(queue_query: Callable[[dict], dict], schema: dict, store: QueueStore,
                               observation: dict, *, holder: str,
                               receipt_lookup: Callable[[str], Mapping],
                               source_record_lookup: Callable[[str], dict],
                               clock: Callable[[], str], snapshot_lookup: Callable | None = None,
                               message_lookup: Callable | None = None) -> dict | None:
    """Replay the exact current thread before mirroring one legacy observation.

    The indexed replay establishes that the item is active, held by ``holder``,
    and still at the observation's wait revision and binding. The append guard
    requires the exact event to remain the thread tail. Stale or superseded
    deliveries return ``None`` without appending or waking. ``None``
    does not establish that a wait is resolved or that evidence is absent.
    Query, replay, source, or receipt errors propagate fail-closed. This remains a
    preparation-only adapter: it does not acknowledge the source or resolve
    work state.
    """
    replay_wait = partial(_replay_wait, queue_query, schema, observation, holder=holder,
                          snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
    selected = replay_wait()
    if selected is None or selected[1]:
        return None
    event, _ = selected
    row = _append_observation(store, event, observation, holder=holder, receipt_lookup=receipt_lookup,
                              source_record_lookup=source_record_lookup, clock=clock, replay_wait=replay_wait)
    return None if row is None or "removed" in row else row


def mirror_current_observation(queue_query: Callable[[dict], dict], schema: dict, store: QueueStore,
                               observation: dict, *, holder: str, source_store: SharedRecords,
                               manifest: tuple[Delivery, ...], receipt_lookup: Callable[[str], Mapping],
                               clock: Callable[[], str], snapshot_lookup: Callable | None = None,
                               message_lookup: Callable | None = None) -> dict | None:
    """Receipt one legacy delivery after copying it or proving it superseded.

    Use the matching host SharedRecords store and the frozen manifest returned
    with the observation by ci_waits.delivery or proposal_waits.delivery.
    A new copy guards the exact work-thread tail under the append lock;
    replay, append and source receipt are not a cross-store transaction.
    Returns the exact live result or tombstone for a current wait. An exact
    historical wait in the same complete replay permits a source receipt
    without appending or waking. Both that case and an unmatched wait return
    None; an unmatched wait gets no receipt. Errors propagate. Neither path
    delivers or acknowledges a declared result or changes the work item.
    """
    replay_wait = partial(_replay_wait, queue_query, schema, observation, holder=holder,
                          snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
    selected = replay_wait()
    if selected is None:
        return None
    event, superseded = selected

    allowed = source_store._manifest(_ROLE, manifest)
    token = observation.get("ack_token")
    entry = allowed.get(token) if isinstance(token, str) else None
    if (entry is None or entry.record_id != observation.get("record_id")
            or entry.record_digest != observation.get("record_digest")):
        raise ValueError("observation is not in the frozen shared record manifest")

    def read_source(record_id):
        return source_store.get(record_id, expected_digest=entry.record_digest)[0]

    if superseded:
        _verify_observation(event, observation, holder, read_source, receipt_lookup)
        row = None
    else:
        row = _append_observation(store, event, observation, holder=holder, receipt_lookup=receipt_lookup,
                                  source_record_lookup=read_source, clock=clock, replay_wait=replay_wait)
    source_store.acknowledge(_ROLE, [asdict(entry)], manifest=(entry,) if row is None else manifest)
    return row


def _fixture_payload(wait: dict, receipt: Mapping, facts: dict | None, observed_at: str) -> dict | None:
    kind = wait["kind"]
    if facts is not None and (
            not isinstance(facts, dict) or facts.get("complete") is not True
            or facts.get("truncated", False) is not False or facts.get("scan_stopped", False) is not False
            or facts.get("cursor") is not None):
        return None
    if kind == "proposal_merged":
        if facts is None:
            return None
        rows = vcs.parse_proposals(facts)
        by_id = {row["id"]: row for row in rows}
        if len(by_id) != len(rows):
            raise ValueError("duplicate proposal fixture id")
        row = by_id.get(wait.get("proposal_id"))
        if (row is None or row["state"] != "merged"
                or any(row[key] != wait.get(key) for key in ("head", "base"))):
            return None
        return {"kind": kind, "trust": "external-untrusted", "state": "merged", "wait": wait}

    pins = {"publication_id": receipt["publication_id"], "branch": receipt.get("branch"),
            "sha": receipt.get("published_sha")}
    if kind == "publication_ci":
        pins.update({key: wait.get(key) for key in ("snapshot_id", "code_digest")})
        if facts is None:
            return {**pins, "kind": "publication_recorded", "trust": "publication-record",
                    "observed_at": receipt.get("recorded_at", observed_at)}
    if facts is None or any(facts.get(key) != pins[key] for key in ("branch", "sha")):
        return None
    checks = wait.get("checks")
    ci_waits._check_names(checks)
    rows = ci_waits.terminal({"checks": sorted(checks), "sha": pins["sha"]}, facts)
    if rows is None:
        return None
    return {**pins, "kind": "ci", "trust": "external-untrusted", "observed_at": observed_at,
            "checks": rows, "conclusion": ci_waits._conclusion(rows),
            **({"snapshot_relation": "exact"} if kind == "publication_ci" else {})}


def _current_receipt_wait(view: dict) -> dict | None:
    wait = view.get("wait")
    kind = wait.get("kind") if isinstance(wait, dict) else None
    if (view.get("holder") == _HOLDER and view["status"] in ("blocked", "doing")
            and isinstance(kind, str) and kind in _RESULT_KINDS):
        return wait
    return None


def admit_receipt_wait(queue_query: Callable[[dict], dict], schema: dict, store: QueueStore,
                       item_id: str, facts: dict | None, *, publication_id: str,
                       receipt_lookup: Callable[[str], Mapping | None], source_store: SharedRecords,
                       observed_at: str, snapshot_lookup: Callable | None = None,
                       expected_wait_event: str | None = None) -> dict | None:
    """Admit one fixture observation for the current declared work wait.

    The item and receipt IDs limit the lookup scope; neither is evidence. ``facts`` is a
    complete fixture status/proposals response, or None for a publication notice.
    Only declared work messages, the exact receipt reader and the isolated
    fixture source store are needed. A discovered wait ID, when supplied, must
    still be current. No protected state is changed.
    """
    if __package__:
        from .work_view import project_thread
    else:
        from work_view import project_thread

    message_lookup = partial(store.message, actor="host")
    thread = project_thread(queue_query, item_id, schema, snapshot_lookup=snapshot_lookup,
                            message_lookup=message_lookup)
    if thread is None:
        return None
    view = thread["item"]
    wait = _current_receipt_wait(view)
    if wait is None:
        return None
    event, _ = thread["events"][-1]
    if expected_wait_event is not None and event["id"] != expected_wait_event:
        return None
    binding, exact_wait = _wait_binding(event, _HOLDER)
    if binding["wait_rev"] != view["rev"] or canonical(exact_wait) != canonical(wait):
        raise ValueError("current work view differs from its selected wait event")

    if not isinstance(publication_id, str) or not _DIGEST.fullmatch(publication_id):
        raise ValueError("invalid observation publication id")
    if wait["kind"] != "publication_ci" and publication_id != wait.get("publication_id"):
        return None
    receipt = receipt_lookup(publication_id)
    if not isinstance(receipt, Mapping) or receipt.get("publication_id") != publication_id:
        raise ValueError("observation requires an exact publication receipt")
    payload = _fixture_payload(wait, receipt, facts, observed_at)
    if payload is None:
        return None
    read_receipt = {publication_id: dict(receipt)}.get
    _verify_receipt(payload, wait, read_receipt)
    _timestamp(observed_at)
    kind = payload["kind"]
    if kind != "proposal_merged":
        _timestamp(payload["observed_at"])

    family, writer = _source_author(kind)
    record_id = "stage3-fixture-wait:" + digest(canonical([event["id"], kind]))[:32]
    subject = {"work_item": item_id, "rev": binding["wait_rev"], "holder": _ROLE}
    payload = {**payload, **subject, **({"wait_digest": binding["wait_digest"]} if kind != "proposal_merged" else {})}
    envelope = {"schema": 1, "id": record_id, "kind": family, "writer": writer,
                "created_at": observed_at, "subject": subject, "payload": payload}
    try:
        first, record_digest = source_store.get(record_id)
    except Denied as exc:
        # SharedRecords has no typed not-found exception for an exact read.
        if str(exc) != "Shared record is unavailable":
            raise
        record_digest = source_store.put(envelope, writer=writer)
    else:
        # Only capture times come from the first write. All other fields,
        # including a publication notice's receipt time when present, must match.
        envelope["created_at"] = first["created_at"]
        if kind == "ci" or (kind == "publication_recorded" and "recorded_at" not in receipt):
            payload["observed_at"] = first["payload"].get("observed_at")
        if canonical(first) != canonical(envelope):
            raise ValueError("fixture facts do not match the immutable source record")
        envelope = first

    payload = envelope["payload"]
    stamp = payload.get("observed_at", envelope["created_at"])
    # Check any prior receipt before a queue write: it must pin these same
    # bytes. A receipted source for a current wait must already have a result.
    received = source_store.received(_ROLE, record_id, record_digest)
    entry = Delivery(_ROLE, record_id, record_digest, _token(_ROLE, record_id, record_digest))
    observation = {**payload, "record_id": record_id, "record_digest": record_digest, "ack_token": entry.ack_token}
    replay_wait = partial(_replay_wait, queue_query, schema, observation, holder=_HOLDER,
                          snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
    seal_event = thread.get("seal_event")
    expected_referrers = (seal_event,) if seal_event is not None else None
    row = _append_observation(store, event, observation, holder=_HOLDER, receipt_lookup=read_receipt,
                              source_record_lookup=lambda rid: source_store.get(rid, expected_digest=record_digest)[0],
                              clock=lambda: stamp, replay_wait=replay_wait, require_existing=received,
                              expected_referrers=expected_referrers)
    if row is not None:
        exact = build_result(kind, event, holder=_HOLDER, observed_at=stamp, detail=observation)
        _check_source_binding(row, digest(canonical(exact["body"])), digest(canonical(exact["refs"])))
    if not received:
        source_store.acknowledge(_ROLE, [asdict(entry)], manifest=(entry,))
    return row


def schedule_receipt_waits(queue_query: Callable[[dict], dict], schema: dict, store: QueueStore, *,
                           read_observation: Callable[[str, dict], tuple[str, dict | None] | None],
                           receipt_lookup: Callable[[str], Mapping | None], source_store: SharedRecords,
                           observed_at: str, snapshot_lookup: Callable | None = None,
                           limit: int = 64, page_limit: int = 64) -> list[dict]:
    """Run one bounded pre-cutover fixture pass over verified catalog candidates.

    Observed catalog gaps abort the pass before observation reads or writes.
    An exhausted advisory catalog still does not prove global coverage. The
    fixture reader takes an item ID and its replayed wait; it returns None to
    skip or (publication ID, facts), where None facts can request a notice.
    Return the admitted rows (including bound tombstones), not work decisions.
    """
    if __package__:
        from .work_catalog import ConversionError, project_catalog
    else:
        from work_catalog import ConversionError, project_catalog

    catalog = project_catalog(queue_query, schema, limit=limit, page_limit=page_limit,
                              snapshot_lookup=snapshot_lookup, include_tail_event=True,
                              message_lookup=partial(_read_message, store, missing_ok=True))
    if catalog["coverage_incomplete"]:
        gap = catalog["incomplete"][0]
        raise ConversionError(f"incomplete catalog evidence for {gap['item']}: {gap['reason']}")

    rows = []
    for candidate in catalog["active"]:
        wait = _current_receipt_wait(candidate["view"])
        if wait is None:
            continue
        item_id = candidate["item"]
        observation = read_observation(item_id, wait)
        if observation is None:
            continue
        publication_id, facts = observation
        row = admit_receipt_wait(queue_query, schema, store, item_id, facts,
                                 publication_id=publication_id, receipt_lookup=receipt_lookup,
                                 source_store=source_store, observed_at=observed_at,
                                 snapshot_lookup=snapshot_lookup, expected_wait_event=candidate["tail_event"])
        if row is not None:
            rows.append(row)
    return rows


def _replay_wait(queue_query: Callable[[dict], dict], schema: dict, observation: dict, *,
                 holder: str, snapshot_lookup: Callable | None,
                 message_lookup: Callable | None) -> tuple[dict, bool] | None:
    """Find the observation's exact wait in complete replay and report supersession."""
    if (not callable(queue_query) or not isinstance(schema, dict) or not isinstance(observation, dict)
            or holder != _HOLDER):
        raise ValueError("expected queue replay inputs, a source observation and the worker holder")
    item_id, rev = observation.get("work_item"), observation.get("rev")
    if not isinstance(item_id, str) or not _ITEM.fullmatch(item_id):
        raise ValueError("observation has no exact work item id")

    if __package__:
        from .work_view import project_thread
    else:
        from work_view import project_thread

    thread = project_thread(queue_query, item_id, schema,
                            snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
    if thread is None or type(rev) is not int or not 1 <= rev <= thread["item"]["rev"]:
        return None
    revision = [(event, body) for event, body in thread["events"]
                if body["item"] == item_id and body["rev"] == rev]
    waits = [event for event, body in revision if body["kind"] == "wait"]
    if not waits:
        return None
    if len(waits) != 1:
        raise ValueError("work revision has multiple wait events")
    event = waits[0]
    wait = loads_finite(event["body"]["body"])
    kind = observation.get("kind")
    encoded = canonical(wait)
    if kind == "proposal_merged":
        matches = canonical(observation.get("wait")) == encoded
    else:
        matches = observation.get("wait_digest") == digest(encoded)
    if not matches:
        return None

    view = thread["item"]
    superseded = rev < view["rev"]
    if superseded:
        # A wait overlay may omit the holder; prove it from the replayed state at that revision.
        states = [body for _, body in revision if body["kind"] in ("item", "transition")]
        if len(states) != 1 or states[0].get("holder") != holder:
            return None
    else:
        if view.get("status") not in ("blocked", "doing") or view.get("holder") != holder:
            return None
        if not isinstance(view.get("wait"), dict) or canonical(view["wait"]) != encoded:
            raise ValueError("current work view differs from its selected wait event")

    return event, superseded


def process_ack(store: QueueStore, ack_id: str, *, wait_event_lookup: Callable[[str], dict | None]) -> str:
    """Retire a result and ack as host; return 'removed' or 'recovered'.

    Work refs pin the bound tombstone for replay, not the result body.

    A single host consumer must serialize these removals. The lookup returns
    the exact wait event only after fully validated replay establishes its
    holder as role:worker (even if the event omits holder), or None when it
    cannot. It need not be the current wait. There is no work-status access
    here. Missing or invalid evidence raises before either removal.
    """
    if not isinstance(ack_id, str) or not _ID.fullmatch(ack_id) or not callable(wait_event_lookup):
        raise ValueError("expected an exact acknowledgement id and replay lookup")
    ack = _read_exact(store, ACK_QUEUE, ack_id)
    _host_message(ack)
    body = ack["body"]
    if (ack["deliver_at"] is not None or not isinstance(body, dict) or set(body) != _ACK_FIELDS
            or body["source_queue"] != QUEUE or body["principal"] != _HOLDER):
        raise ValueError("invalid wait result acknowledgement fields")
    source_id = body["source_id"]
    if (not isinstance(source_id, str) or not _ID.fullmatch(source_id) or ack["refs"] != [source_id]
            or any(not isinstance(body[key], str) or not _DIGEST.fullmatch(body[key])
                   for key in ("source_digest", "source_refs_digest", "ack_token"))):
        raise ValueError("invalid wait result acknowledgement references or digests")
    binding = Source(QUEUE, source_id, body["source_digest"], body["source_refs_digest"], ACK_QUEUE)
    token = binding.token(_ROLE)
    if body["ack_token"] != token or ack_id != token[:32]:
        raise ValueError("wait result acknowledgement id or token does not match")

    result = _read_exact(store, QUEUE, source_id)
    _check_source_binding(result, binding.body_digest, binding.refs_digest)
    outcome = "recovered"
    if "removed" not in result:
        _host_message(result)
        event_id = result["body"].get("wait_event") if isinstance(result["body"], dict) else None
        if not isinstance(event_id, str) or not _ID.fullmatch(event_id):
            raise ValueError("result has no exact wait event id")
        validate_result(result, wait_event_lookup(event_id), holder=body["principal"])
        store.remove(source_id, "host")
        outcome = "removed"
    store.remove(ack_id, "host")
    return outcome
