"""Build, replay and retire Stage-3 wait results without resolving waits."""
from __future__ import annotations

import datetime as dt
import re
from collections.abc import Callable

from mizu.fs import canonical, digest, loads_finite
from mizu.kernel import QueueStore
from mizu.kernel.queue_query import MAX_CURSOR_CHARS
from mizu.kernel.queues import INTEGER_LIMIT
from mizu.message_acks import Source

QUEUE = "work_wait_results"
ACK_QUEUE = "work_wait_result_acks"
_ROLE = "worker"
_HOLDER = f"role:{_ROLE}"
MAX_DETAIL = 131072
_ITEM = re.compile(r"wi_[0-9a-f]{32}")
_ID = re.compile(r"[0-9a-f]{32}")
_DIGEST = re.compile(r"[0-9a-f]{64}")
_RESULT_KINDS = {"ci": ("ci",), "publication_ci": ("publication_recorded", "ci"),
                 "proposal_merged": ("proposal_merged",)}
_PAGE_SIZE = 16
_MAX_PAGES = 16
_QUERY_FIELDS = frozenset({"seq", "queue", "id", "author", "removed", "message"})
_FIELDS = {"kind", "work_item", "wait_event", "wait_rev", "holder", "wait_digest",
           "source_digest", "observed_at", "detail"}
_ACK_FIELDS = {"source_queue", "source_id", "source_digest", "source_refs_digest", "ack_token", "principal"}
_MESSAGE_FIELDS = {"queue", "seq", "id", "author", "at", "deliver_at", "refs", "body"}


def _wait_binding(event: object, holder: str) -> tuple[dict, tuple[str, ...]]:
    body = event.get("body") if isinstance(event, dict) else None
    if (not isinstance(body, dict) or event.get("queue") != "work"
            or body.get("kind") != "wait" or not isinstance(body.get("body"), str)):
        raise ValueError("result requires an exact work wait event")
    item, event_id, rev = body.get("item"), event.get("id"), body.get("rev")
    if (not isinstance(item, str) or not _ITEM.fullmatch(item)
            or not isinstance(event_id, str) or not _ID.fullmatch(event_id)
            or type(rev) is not int or not 1 <= rev <= 256
            or body.get("status") not in {"blocked", "doing"}
            or holder != _HOLDER or body.get("holder", holder) != holder):
        raise ValueError("invalid work wait binding")
    try:
        wait = loads_finite(body["body"])
        wait_digest = digest(canonical(wait))
    except (ValueError, RecursionError):
        raise ValueError("invalid work wait JSON") from None
    wait_kind = wait.get("kind") if isinstance(wait, dict) else None
    if not isinstance(wait_kind, str) or wait_kind not in _RESULT_KINDS:
        raise ValueError("unsupported work wait kind for results")
    return ({"work_item": item, "wait_event": event_id, "wait_rev": rev,
             "holder": holder, "wait_digest": wait_digest}, _RESULT_KINDS[wait_kind])


def _binding(kind: str, event: object, holder: str) -> dict:
    binding, allowed = _wait_binding(event, holder)
    if kind not in allowed:
        raise ValueError("result kind does not match the work wait kind")
    return {"kind": kind, **binding}


def _timestamp(value: object) -> None:
    if (not isinstance(value, str) or len(value) > 64
            or dt.datetime.fromisoformat(value).tzinfo is None):
        raise ValueError("expected a bounded, timezone-aware ISO timestamp")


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
    body = _binding(kind, wait_event, holder)
    _timestamp(observed_at)
    try:
        text = canonical(detail).decode("utf-8")
    except (TypeError, ValueError, RecursionError):
        raise ValueError("result detail is not JSON") from None
    decoded, source_digest = _decode_detail(text)
    if decoded != detail:
        raise ValueError("result detail is not lossless JSON")
    body.update(observed_at=observed_at, source_digest=source_digest, detail=text)
    return {"id": _result_id(body), "body": body, "refs": [body["wait_event"]]}


def validate_result(row: object, wait_event: dict, *, holder: str) -> dict:
    """Check an authenticated queue read against the replayed wait; return decoded detail.

    The caller establishes the event and holder by replay. A caller using this
    result to resolve a wait must also establish that the wait is current. This
    checks the envelope and bindings, not source truth.
    """
    if not isinstance(row, dict) or row.get("queue") != QUEUE or row.get("author") != "host":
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
    binding, _ = _wait_binding(wait_event, holder)
    query = {"scope": {"field": "body.wait_event", "value": binding["wait_event"]},
             "select": sorted(_QUERY_FIELDS), "limit": _PAGE_SIZE, "count": True}
    args = {"queue": QUEUE, "query": query}
    cursor = view_at = None
    cursors, ids = set(), set()
    candidates = []
    previous_seq = INTEGER_LIMIT + 1
    for _ in range(_MAX_PAGES):
        page = queue_query(args if cursor is None else {**args, "cursor": cursor})
        if (not isinstance(page, dict) or not {"view_at", "next", "pending", "more", "count"} <= page.keys()
                or not isinstance(page.get("rows"), list) or len(page["rows"]) > _PAGE_SIZE):
            raise ValueError("malformed wait result query page")
        stamp = page["view_at"]
        _timestamp(stamp)
        if view_at is not None and stamp != view_at:
            raise ValueError("inconsistent wait result query view_at")
        view_at = stamp
        cursor = page["next"]
        if cursor is None:
            if page["pending"] is not False or page["more"] is not False:
                raise ValueError("wait result query history is incomplete")
        elif (not isinstance(cursor, str) or not cursor.strip() or len(cursor) > MAX_CURSOR_CHARS
              or cursor in cursors or page["pending"] is not True or page["more"] is not None
              or page["count"] is not None):
            raise ValueError("invalid wait result query continuation")
        cursors.add(cursor)

        for row in page["rows"]:
            if not isinstance(row, dict) or row.keys() != _QUERY_FIELDS or row["queue"] != QUEUE:
                raise ValueError("malformed wait result query row")
            seq, identifier, message = row["seq"], row["id"], row["message"]
            if (type(seq) is not int or not 1 <= seq < previous_seq
                    or not isinstance(identifier, str) or not _ID.fullmatch(identifier) or identifier in ids):
                raise ValueError("invalid wait result query order or identity")
            previous_seq = seq
            ids.add(identifier)
            if row["removed"] is True and message is None and row["author"] is None:
                continue  # An indexed tombstone is retired, not deliverable.
            if (row["removed"] is not False or row["author"] != "host"
                    or not isinstance(message, dict) or set(message) != {"body", "refs"}
                    or not isinstance(message["body"], dict) or type(message["body"].get("wait_rev")) is not int
                    or not isinstance(message["refs"], list)):
                raise ValueError("malformed or unavailable live wait result query row")
            if message["body"].get("wait_event") != binding["wait_event"]:
                raise ValueError("wait result query row is outside the exact wait event scope")
            candidates.append({"queue": QUEUE, "seq": seq, "id": identifier,
                               "author": row["author"], **message})

        if cursor is None:
            if type(page["count"]) is not int or page["count"] != len(ids):
                raise ValueError("wait result query count does not match its history")
            break
    else:
        raise ValueError(f"wait result query exceeds {_MAX_PAGES} pages")

    kinds, details = set(), []
    for candidate in candidates:
        detail = validate_result(candidate, wait_event, holder=holder)
        kind = candidate["body"]["kind"]
        if kind in kinds:
            raise ValueError(f"duplicate live wait result kind: {kind}")
        kinds.add(kind)
        details.append(detail)

    results = []
    for candidate, detail in zip(candidates, details, strict=True):
        delivery = message_read(candidate["id"])
        if (not isinstance(delivery, dict) or set(delivery) != _MESSAGE_FIELDS | {"ack_token"}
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


def _read_exact(store: QueueStore, queue: str, message_id: str) -> dict:
    row = store.message(message_id, "host")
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


def process_ack(store: QueueStore, ack_id: str, *, wait_event_lookup: Callable[[str], dict | None]) -> str:
    """Retire one ack and its result as host; return 'removed' or 'recovered'.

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
    if "removed" in result:
        fact = result["removed"]
        if (set(result) != {"queue", "seq", "id", "removed"} or not isinstance(fact, dict)
                or set(fact) != {"by", "at", "id"} or fact["id"] != source_id
                or fact["by"] not in ("host", "operator")):
            raise ValueError("invalid wait result tombstone")
        _timestamp(fact["at"])
        outcome = "recovered"
    else:
        _host_message(result)
        if (digest(canonical(result["body"])) != binding.body_digest
                or digest(canonical(result["refs"])) != binding.refs_digest):
            raise ValueError("acknowledgement does not bind the exact result body and refs")
        event_id = result["body"].get("wait_event") if isinstance(result["body"], dict) else None
        if not isinstance(event_id, str) or not _ID.fullmatch(event_id):
            raise ValueError("result has no exact wait event id")
        validate_result(result, wait_event_lookup(event_id), holder=body["principal"])
        store.remove(source_id, "host")
        outcome = "removed"
    store.remove(ack_id, "host")
    return outcome
