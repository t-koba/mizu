"""Build, validate and retire Stage-3 wait results without resolving waits."""
from __future__ import annotations

import datetime as dt
import re
from collections.abc import Callable

from mizu.fs import canonical, digest, loads_finite
from mizu.kernel import QueueStore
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
_WAIT_KINDS = {"ci": ("ci", "publication_ci"),
               "publication_recorded": ("publication_ci",),
               "proposal_merged": ("proposal_merged",)}
_FIELDS = {"kind", "work_item", "wait_event", "wait_rev", "holder", "wait_digest",
           "source_digest", "observed_at", "detail"}
_ACK_FIELDS = {"source_queue", "source_id", "source_digest", "source_refs_digest", "ack_token", "principal"}
_MESSAGE_FIELDS = {"queue", "seq", "id", "author", "at", "deliver_at", "refs", "body"}


def _binding(kind: str, event: object, holder: str) -> dict:
    body = event.get("body") if isinstance(event, dict) else None
    if (not isinstance(body, dict) or event.get("queue") != "work"
            or body.get("kind") != "wait" or not isinstance(body.get("body"), str)):
        raise ValueError("result requires an exact work wait event")
    item, event_id, rev = body.get("item"), event.get("id"), body.get("rev")
    if (not isinstance(item, str) or not _ITEM.fullmatch(item)
            or not isinstance(event_id, str) or not _ID.fullmatch(event_id)
            or type(rev) is not int or not 1 <= rev <= 256
            or holder != _HOLDER or body.get("holder", holder) != holder):
        raise ValueError("invalid work wait binding")
    try:
        wait = loads_finite(body["body"])
        wait_digest = digest(canonical(wait))
    except (ValueError, RecursionError):
        raise ValueError("invalid work wait JSON") from None
    if (not isinstance(kind, str) or kind not in _WAIT_KINDS
            or not isinstance(wait, dict) or wait.get("kind") not in _WAIT_KINDS[kind]):
        raise ValueError("result kind does not match the work wait kind")
    return {"kind": kind, "work_item": item, "wait_event": event_id, "wait_rev": rev,
            "holder": holder, "wait_digest": wait_digest}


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
