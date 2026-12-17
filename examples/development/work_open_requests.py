"""Plan exact Stage-3 blocked-to-open writes, without reading or writing queues."""
from __future__ import annotations

from hashlib import sha256

from work_records import (ConversionError, ITEM_ID, MAX_REVISIONS, MAX_TEXT,
                          MESSAGE_ID, canonical)
from work_transitions import WORKER, transition_body

REQUESTS = "work_open_requests"
RESULTS = "work_open_results"


def check_request_id(value: object) -> str:
    """Validate an explicit caller-chosen request/message id for byte-identical retries."""
    if not isinstance(value, str) or not _id(value):
        raise ConversionError("invalid open request id")
    return value


def request_body(item: object, expected_rev: object, reason: object) -> dict:
    """Build one validated request body without reading or writing queues."""
    if (not isinstance(item, str) or not ITEM_ID.fullmatch(item)
            or type(expected_rev) is not int or not 1 <= expected_rev < MAX_REVISIONS
            or not isinstance(reason, str) or not 1 <= len(reason) <= MAX_TEXT
            or not reason.strip()):
        raise ConversionError("invalid open request item, expected revision or reason")
    try:
        reason.encode("utf-8")
    except UnicodeError:
        raise ConversionError("open request reason is not UTF-8 text") from None
    return {"item": item, "expected_rev": expected_rev, "reason": reason}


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
    return request_body(body["item"], body["expected_rev"], body["reason"])


def _id(value: object) -> bool:
    return isinstance(value, str) and MESSAGE_ID.fullmatch(value) is not None


def _identity(domain: str, request_id: str) -> str:
    return sha256(canonical([domain, request_id])).hexdigest()[:32]


def result_id(request_id: str) -> str:
    return _identity("work-open-result-v1", request_id)


def transition_id(request_id: str) -> str:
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
    return {"id": transition_id(request["id"]), "refs": [tail, request["id"]],
            "body": transition_body(current, status="open", reason=body["reason"])}


def _result(request_id: str, item: str, expected_rev: int, outcome: str,
            rev: int | None, transition: str | None = None) -> dict:
    body = {"request": request_id, "item": item, "expected_rev": expected_rev,
            "outcome": outcome}
    refs = [request_id]
    if rev is not None:
        body["observed_rev"] = rev
    if transition is not None:
        body["transition"] = transition
        refs.append(transition)
    return {"id": result_id(request_id), "body": body, "refs": refs}


def _check_result_envelope(result: dict) -> None:
    if (not isinstance(result, dict) or result.get("queue") != RESULTS
            or result.get("author") != WORKER or result.get("removed", False) is not False
            or type(result.get("seq")) is not int or result["seq"] < 1
            or "replaced_by" in result or "replaces" in result or not isinstance(result.get("body"), dict)):
        raise ConversionError("open result is not a live authenticated worker result")


def _legacy_result(request_id: str, outcome: str, rev: int | None,
                   transition: str | None = None) -> dict:
    body = {"request": request_id, "outcome": outcome}
    refs = [request_id]
    if rev is not None:
        body["observed_rev"] = rev
    if transition is not None:
        body["transition"] = transition
        refs.append(transition)
    return {"id": result_id(request_id), "body": body, "refs": refs}


def _check_legacy_refusal(result: dict, request_id: str) -> None:
    """Validate a refusal after its old request body was already removed."""
    _check_result_envelope(result)
    body = result["body"]
    outcome, rev = body.get("outcome"), body.get("observed_rev")
    valid = (outcome == "missing" and "observed_rev" not in body
             or outcome in {"stale", "nonblocked"} and type(rev) is int
             and 1 <= rev < MAX_REVISIONS
             or outcome == "exhausted" and type(rev) is int and rev == MAX_REVISIONS)
    if not valid:
        raise ConversionError("legacy result is not an exact refusal")
    expected = _legacy_result(request_id, outcome, rev)
    if (result.get("id") != expected["id"] or body != expected["body"]
            or result.get("refs") != expected["refs"]):
        raise ConversionError("legacy refusal does not match its exact request")


def _check_result(result: dict, request_id: str, item: str, expected_rev: int,
                  opened: dict | None, thread: dict | None = None) -> None:
    """Match immutable results to the request and any supplied replayed thread."""
    _check_result_envelope(result)
    body = result["body"]
    # Queue rows are immutable: old bodies may omit this pair. Current writes
    # require it; legacy replay is safe only against the live request/thread.
    fields_present = ("item" in body, "expected_rev" in body)
    if fields_present not in {(False, False), (True, True)}:
        raise ConversionError("open result has a partial request binding")
    if fields_present == (True, True) and (
            not isinstance(body["item"], str) or not ITEM_ID.fullmatch(body["item"])
            or type(body["expected_rev"]) is not int
            or not 1 <= body["expected_rev"] < MAX_REVISIONS
            or body["item"] != item or body["expected_rev"] != expected_rev):
        raise ConversionError("open result does not match its exact work/request binding")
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
        if thread is not None and rev is not None:
            if not isinstance(thread, dict):
                raise ConversionError("open refusal needs its complete replayed work thread")
            view, events = thread.get("item"), thread.get("events")
            if (not isinstance(view, dict) or view.get("item") != item
                    or type(view.get("rev")) is not int
                    or not 1 <= view["rev"] <= MAX_REVISIONS
                    or not isinstance(events, list) or not 1 <= len(events) <= 2 * MAX_REVISIONS):
                raise ConversionError("open refusal needs its complete replayed work thread")
            revisions, statuses = set(), {}
            for entry in events:
                if (not isinstance(entry, tuple) or len(entry) != 2
                        or not isinstance(entry[1], dict)
                        or type(entry[1].get("rev")) is not int
                        or not 1 <= entry[1]["rev"] <= MAX_REVISIONS):
                    raise ConversionError("open refusal thread has malformed revision history")
                event_rev, status = entry[1]["rev"], entry[1].get("status")
                revisions.add(event_rev)
                if status is not None:
                    if not isinstance(status, str):
                        raise ConversionError("open refusal thread has malformed revision state")
                    statuses[event_rev] = status
            if rev not in revisions or view["rev"] not in revisions or rev > view["rev"]:
                raise ConversionError("open refusal revision is absent from the replayed work thread")
            if outcome == "nonblocked" and statuses.get(rev) in {None, "blocked"}:
                raise ConversionError("nonblocked refusal contradicts the replayed work thread")
        opened = _result(request_id, item, expected_rev, outcome, rev)
    legacy = _legacy_result(request_id, opened["body"]["outcome"],
                            opened["body"].get("observed_rev"),
                            opened["body"].get("transition"))
    if not any((result.get("id") == candidate["id"]
                and body == candidate["body"] and result.get("refs") == candidate["refs"])
               for candidate in (opened, legacy)):
        raise ConversionError("open result does not match its exact work/request binding")


def plan_request_retirement(request: dict, result: dict, thread: dict | None,
                            referrers: list[dict], *, refs_complete: bool) -> tuple[str, ...]:
    """Return the safe operator-removal order for one handled refusal.

    Supply the exact request or operator tombstone, the live worker result, the
    complete work thread while the request is live, and every incoming
    reference row from a complete scan. A legacy result is checked against its
    request while live; after request removal, its authenticated refusal body
    and the complete reference scan must show no work-event ref. Remove the
    request first; if interrupted, the result-only step can then resume safely.
    """
    if refs_complete is not True or not isinstance(referrers, list):
        raise ConversionError("request retirement needs a complete incoming-reference scan")
    if not isinstance(result, dict) or not isinstance(result.get("body"), dict):
        raise ConversionError("request retirement needs the live refusal result")
    result_body = result["body"]
    request_id = result_body.get("request")
    if not _id(request_id):
        raise ConversionError("request retirement has a malformed request binding")
    if (not isinstance(request, dict) or request.get("queue") != REQUESTS
            or request.get("id") != request_id or type(request.get("seq")) is not int
            or request["seq"] < 1):
        raise ConversionError("request retirement needs its exact request row")
    if result_body.get("outcome") not in {"missing", "stale", "nonblocked", "exhausted"}:
        raise ConversionError("only a refusal result can retire its request")

    fields_present = ("item" in result_body, "expected_rev" in result_body)
    removed = request.get("removed", False)
    if removed is False:
        request_body = check_request(request)
        item, expected_rev = request_body["item"], request_body["expected_rev"]
        if fields_present == (True, True) and (
                result_body["item"] != item or result_body["expected_rev"] != expected_rev):
            raise ConversionError("refusal result does not match its exact request")
        if fields_present not in {(False, False), (True, True)}:
            raise ConversionError("refusal result has a partial request binding")
        _check_result(result, request_id, item, expected_rev, None, thread=thread)
        request_removal = request_id
    else:
        if (not isinstance(removed, dict) or removed.get("by") != "operator"
                or removed.get("id") != request_id or not isinstance(removed.get("at"), str)
                or request.get("body") is not None):
            raise ConversionError("request tombstone is not an exact operator retirement")
        if fields_present == (True, True):
            item, expected_rev = result_body["item"], result_body["expected_rev"]
            if (not isinstance(item, str) or not ITEM_ID.fullmatch(item)
                    or type(expected_rev) is not int or not 1 <= expected_rev < MAX_REVISIONS):
                raise ConversionError("request retirement has malformed refusal binding")
            _check_result(result, request_id, item, expected_rev, None, thread=thread)
        elif fields_present == (False, False):
            _check_legacy_refusal(result, request_id)
        else:
            raise ConversionError("refusal result has a partial request binding")
        request_removal = None

    result_refs = 0
    for referrer in referrers:
        if (not isinstance(referrer, dict) or not _id(referrer.get("id"))
                or not isinstance(referrer.get("queue"), str)
                or not isinstance(referrer.get("refs"), list)
                or any(not _id(ref) for ref in referrer["refs"])
                or request_id not in referrer["refs"]):
            raise ConversionError("incoming request-reference scan has a malformed row")
        if referrer["queue"] == "work":
            raise ConversionError("successful work transition still references the request")
        if referrer["queue"] != RESULTS or referrer["id"] != result["id"]:
            raise ConversionError("incoming request-reference scan has an unexpected row")
        if (referrer.get("seq") != result.get("seq") or referrer.get("author") != result.get("author")
                or referrer.get("body") != result.get("body") or referrer.get("refs") != result.get("refs")
                or referrer.get("removed", False) is not False):
            raise ConversionError("incoming request-reference row differs from the exact result")
        result_refs += 1
    if result_refs != 1:
        raise ConversionError("incoming request-reference scan does not prove the exact result")

    if request_removal is not None:
        if thread is None:
            if result_body["outcome"] != "missing":
                raise ConversionError("refusal item thread is unavailable")
        else:
            if not isinstance(thread, dict):
                raise ConversionError("refusal item thread is unavailable")
            view, events = thread.get("item"), thread.get("events")
            if (not isinstance(view, dict) or view.get("item") != item
                    or type(view.get("rev")) is not int
                    or not 1 <= view["rev"] <= MAX_REVISIONS
                    or not isinstance(events, list) or not 1 <= len(events) <= 2 * MAX_REVISIONS
                    or result_body["outcome"] == "missing"):
                raise ConversionError("refusal item thread is inconsistent or incomplete")
            for event in events:
                if (not isinstance(event, tuple) or len(event) != 2
                        or not isinstance(event[0], dict) or not isinstance(event[1], dict)
                        or not _id(event[0].get("id")) or not isinstance(event[0].get("refs"), list)
                        or any(not _id(ref) for ref in event[0]["refs"])):
                    raise ConversionError("refusal item thread has malformed event refs")
                if request_id in event[0]["refs"]:
                    raise ConversionError("successful work transition still references the request")

    if request_removal is None:
        return (result["id"],)
    return (request_removal, result["id"])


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
        expected_id = transition_id(request_id)
        if (view["item"] != body["item"] or not 1 <= len(events) <= 2 * MAX_REVISIONS):
            raise ConversionError("open request requires its bounded replayed work thread")
        for index, (row, event) in enumerate(events):
            if row["id"] != expected_id:
                continue
            # Complete replay has already proved the prior state, including scope and content.
            if (not index or not is_request_transition(row, event)
                    or row["refs"] != [events[index - 1][0]["id"], request_id]
                    or event["item"] != body["item"] or event["rev"] != expected_rev + 1
                    or event.get("reason") != body["reason"]):
                raise ConversionError("existing open transition does not match the request")
            opened = _result(request_id, body["item"], expected_rev, "opened", expected_rev,
                              row["id"])
            break
    if result is not None:
        _check_result(result, request_id, body["item"], expected_rev, opened, thread=thread)
        return None, None
    if opened is not None:
        return None, opened
    if view is None:
        return None, _result(request_id, body["item"], expected_rev, "missing", None)
    rev = view["rev"]
    if rev == MAX_REVISIONS or rev != expected_rev or view["status"] != "blocked":
        outcome = "exhausted" if rev == MAX_REVISIONS else "stale" if rev != expected_rev else "nonblocked"
        return None, _result(request_id, body["item"], expected_rev, outcome, rev)
    import work_view

    tail = work_view.appendable_tail(thread)
    transition = transition_args(request, view, tail["id"])
    return transition, _result(request_id, body["item"], expected_rev, "opened", rev,
                               transition["id"])
