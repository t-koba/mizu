"""Build and check Stage-3 wait results; no I/O or source verification."""
from __future__ import annotations

import datetime as dt
import re

from mizu.fs import canonical, digest, loads_finite
from mizu.kernel.queues import PRINCIPAL

QUEUE = "work_wait_results"
MAX_DETAIL = 131072
_ITEM = re.compile(r"wi_[0-9a-f]{32}")
_EVENT = re.compile(r"[0-9a-f]{32}")
_WAIT_KINDS = {"ci": ("ci", "publication_ci"),
               "publication_recorded": ("publication_ci",),
               "proposal_merged": ("proposal_merged",)}
_FIELDS = {"kind", "work_item", "wait_event", "wait_rev", "holder", "wait_digest",
           "source_digest", "observed_at", "detail"}


def _binding(kind: str, event: object, holder: str) -> dict:
    body = event.get("body") if isinstance(event, dict) else None
    if (not isinstance(body, dict) or event.get("queue") != "work"
            or body.get("kind") != "wait" or not isinstance(body.get("body"), str)):
        raise ValueError("result requires an exact work wait event")
    item, event_id, rev = body.get("item"), event.get("id"), body.get("rev")
    if (not isinstance(item, str) or not _ITEM.fullmatch(item)
            or not isinstance(event_id, str) or not _EVENT.fullmatch(event_id)
            or type(rev) is not int or not 1 <= rev <= 256
            or not isinstance(holder, str) or not PRINCIPAL.fullmatch(holder)
            or holder != "role:worker" or body.get("holder", holder) != holder):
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


def _observed_at(value: object) -> None:
    if (not isinstance(value, str) or len(value) > 64
            or dt.datetime.fromisoformat(value).tzinfo is None):
        raise ValueError("observed_at must be a bounded, timezone-aware ISO timestamp")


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
    _observed_at(observed_at)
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

    The caller establishes that wait_event is the current wait and holder is its
    replayed holder. This checks the envelope and bindings, not source truth.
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
    _observed_at(body["observed_at"])
    detail, source_digest = _decode_detail(body["detail"])
    if body["source_digest"] != source_digest or row.get("id") != _result_id(body):
        raise ValueError("result source digest or deterministic id does not match")
    return detail
