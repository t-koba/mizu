"""Plan exact Stage-3 blocked-to-open writes, without reading or writing queues."""
from __future__ import annotations

from hashlib import sha256

from convert_work import ConversionError, ITEM_ID, MAX_REVISIONS, MESSAGE_ID, canonical

REQUESTS = "work_open_requests"
RESULTS = "work_open_results"
WORKER = "role:worker"


def check_request(row: object) -> dict:
    """Validate the live envelope from an authenticated, due point read."""
    refs = row.get("refs") if isinstance(row, dict) else None
    if (not isinstance(row, dict) or row.get("queue") != REQUESTS
            or row.get("author") != "operator" or row.get("removed", False) is not False
            or "replaced_by" in row or "replaces" in row or not _id(row.get("id"))
            or type(row.get("seq")) is not int or row["seq"] < 1
            or not isinstance(refs, list) or refs):
        raise ConversionError("open request is not an authenticated immutable operator message")
    body = row.get("body")
    if not isinstance(body, dict) or set(body) != {"item", "expected_rev", "reason"}:
        raise ConversionError("malformed open request body")
    item, rev, reason = body["item"], body["expected_rev"], body["reason"]
    if (not isinstance(item, str) or not ITEM_ID.fullmatch(item)
            or type(rev) is not int or not 1 <= rev < MAX_REVISIONS
            or not isinstance(reason, str) or not 1 <= len(reason) <= 4000 or not reason.strip()):
        raise ConversionError("invalid open request item, expected revision or reason")
    try:
        reason.encode("utf-8")
    except UnicodeError:
        raise ConversionError("open request reason is not UTF-8 text") from None
    return body


def _id(value: object) -> bool:
    return isinstance(value, str) and MESSAGE_ID.fullmatch(value) is not None


def _identity(domain: str, request_id: str) -> str:
    return sha256(canonical([domain, request_id])).hexdigest()[:32]


def result_id(request_id: str) -> str:
    return _identity("work-open-result-v1", request_id)


def _transition_id(request_id: str) -> str:
    return _identity("work-open-transition-v1", request_id)


def is_request_transition(row: dict, body: dict) -> bool:
    """Recognize the link shape; replay must still prove the request and work state."""
    refs = row.get("refs")
    return (row.get("author") == WORKER and body["kind"] == "transition"
            and body["status"] == "open" and not {"holder", "proof", "proof_bundle"} & body.keys()
            and isinstance(refs, list) and len(refs) == 2 and _id(refs[1]) and refs[0] != refs[1])


def transition_args(request: dict, current: dict, tail: str) -> dict:
    """Build the sole allowed work append at a matching blocked revision."""
    body = check_request(request)
    if (current["item"] != body["item"] or current["rev"] != body["expected_rev"]
            or current["status"] != "blocked" or not _id(tail) or tail == request["id"]):
        raise ConversionError("open request does not match the blocked work revision")
    return {"id": _transition_id(request["id"]), "refs": [tail, request["id"]], "body": {
        **{key: current[key] for key in ("title", "body", "scope") if key in current},
        "kind": "transition", "status": "open", "item": body["item"],
        "rev": current["rev"] + 1, "reason": body["reason"],
    }}


def _result(request_id: str, outcome: str, rev: int | None, transition: str | None = None) -> dict:
    body = {"request": request_id, "outcome": outcome}
    refs = [request_id]
    if rev is not None:
        body["observed_rev"] = rev
    if transition is not None:
        body["transition"] = transition
        refs.append(transition)
    return {"id": result_id(request_id), "body": body, "refs": refs}


def _check_result(result: dict, request_id: str, expected_rev: int, opened: dict | None) -> None:
    if (not isinstance(result, dict) or result.get("queue") != RESULTS
            or result.get("author") != WORKER or result.get("removed", False) is not False
            or "replaced_by" in result or "replaces" in result or not isinstance(result.get("body"), dict)):
        raise ConversionError("open result is not a live authenticated worker result")
    body = result["body"]
    rev = body.get("observed_rev")
    if "observed_rev" in body and type(rev) is not int:
        raise ConversionError("invalid open result revision")
    if opened is None:
        outcome = body.get("outcome")
        if not (outcome == "missing" and rev is None or rev is not None and (
                outcome == "stale" and 1 <= rev < MAX_REVISIONS and rev != expected_rev
                or outcome == "nonblocked" and rev == expected_rev
                or outcome == "exhausted" and rev == MAX_REVISIONS)):
            raise ConversionError("invalid open refusal result")
        opened = _result(request_id, outcome, rev)
    if any(result.get(key) != value for key, value in opened.items()):
        raise ConversionError("open result does not match its exact work/request binding")


def plan_open_request(request: dict, thread: dict | None, *, result: dict | None) -> tuple[dict | None, dict | None]:
    """Return (work append, result append), in order; a checked prior result emits neither.

    Under per-item serialization supply due authenticated rows, the complete
    validated ``project_thread`` for the request item (None only if absent),
    and its exact result (None only for an established unprocessed result
    slot). Unavailable evidence or a removed result is not absence. A prior
    transition may be followed by later work but must still be in the replayed
    chain. The caller confirms the work append before writing its result.
    """
    body = check_request(request)
    expected_rev, request_id = body["expected_rev"], request["id"]
    view = thread["item"] if thread is not None else None
    opened = None
    if view is not None:
        events = thread["events"]
        transition_id = _transition_id(request_id)
        if (view["item"] != body["item"] or not 1 <= len(events) <= 2 * MAX_REVISIONS):
            raise ConversionError("open request requires its bounded replayed work thread")
        for index, (row, event) in enumerate(events):
            if row["id"] != transition_id:
                continue
            # Complete replay has already proved the prior state, including scope and content.
            if (not index or not is_request_transition(row, event)
                    or row["refs"] != [events[index - 1][0]["id"], request_id]
                    or event["item"] != body["item"] or event["rev"] != expected_rev + 1
                    or event.get("reason") != body["reason"]):
                raise ConversionError("existing open transition does not match the request")
            opened = _result(request_id, "opened", expected_rev, row["id"])
            break
    if result is not None:
        _check_result(result, request_id, expected_rev, opened)
        return None, None
    if opened is not None:
        return None, opened
    if view is None:
        return None, _result(request_id, "missing", None)
    rev = view["rev"]
    if rev == MAX_REVISIONS or rev != expected_rev or view["status"] != "blocked":
        outcome = "exhausted" if rev == MAX_REVISIONS else "stale" if rev != expected_rev else "nonblocked"
        return None, _result(request_id, outcome, rev)
    tail = events[-1][0]
    if tail.get("author") != WORKER and thread["seal_event"] is None:
        raise ConversionError("open request cannot extend an unsealed archival work view")
    transition = transition_args(request, view, tail["id"])
    return transition, _result(request_id, "opened", rev, transition["id"])
