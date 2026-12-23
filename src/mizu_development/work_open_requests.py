"""Plan exact Stage-3 blocked-to-open writes, without reading or writing queues."""
from __future__ import annotations

from hashlib import sha256

from mizu_development import work_records
from mizu_development.work_records import (ConversionError, DIGEST, ITEM_ID, MAX_TEXT,
                          MESSAGE_ID, canonical, timestamp)
from mizu_development.work_transitions import WORKER, transition_body

REQUESTS = "work_open_requests"
RESULTS = "work_open_results"
MIGRATION = "work-open-results-v2.json"
COMPLETE = canonical({"version": 2, "phase": "complete"})


def check_queues(actual, declared):
    if any(actual[name] != declared[name] for name in (REQUESTS, RESULTS)):
        raise ConversionError("install current open request and result queues")


def check_request_id(value: object) -> str:
    """Validate an explicit caller-chosen request/message id for byte-identical retries."""
    if not isinstance(value, str) or not _id(value):
        raise ConversionError("invalid open request id")
    return value


def check_binding(item: object, expected_rev: object) -> None:
    if (not isinstance(item, str) or not ITEM_ID.fullmatch(item)
            or type(expected_rev) is not int or not 1 <= expected_rev < work_records.MAX_REVISIONS):
        raise ConversionError("invalid open request item or expected revision")


def request_body(item: object, expected_rev: object, reason: object) -> dict:
    """Build one validated request body without reading or writing queues."""
    check_binding(item, expected_rev)
    if not isinstance(reason, str) or not 1 <= len(reason) <= MAX_TEXT or not reason.strip():
        raise ConversionError("invalid open request reason")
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
    return _identity("work-open-result-v2", request_id)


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
    body = {"version": 2, "binding_state": "bound",
            "request": request_id, "item": item, "expected_rev": expected_rev,
            "outcome": outcome}
    refs = [request_id]
    if rev is not None:
        body["observed_rev"] = rev
    if transition is not None:
        body["transition"] = transition
        refs.append(transition)
    return {"id": result_id(request_id), "body": body, "refs": refs}


def _check_exact(result: dict, expected: dict) -> None:
    body = dict(expected["body"])
    if result.get("author") == "operator":
        source = result.get("replaces")
        digest = result["body"].get("source_digest")
        if (not _id(source) or source != _identity("work-open-result-v1", expected["body"]["request"])
                or not isinstance(digest, str) or not DIGEST.fullmatch(digest)):
            raise ConversionError("invalid operator migration evidence")
        body.update(source_id=source, source_digest=digest)
    elif (result.get("author") != WORKER or "replaces" in result
          or body["binding_state"] != "bound"):
        raise ConversionError("invalid open result writer")
    if (result.get("queue") != RESULTS or result.get("removed", False) is not False
            or type(result.get("seq")) is not int or result["seq"] < 1
            or "replaced_by" in result or result.get("id") != expected["id"]
            or result.get("refs") != expected["refs"] or canonical(result["body"]) != canonical(body)):
        raise ConversionError("open result does not match its exact work/request binding")


def check_refusal(body: dict, expected_rev: int | None) -> None:
    outcome, rev = body.get("outcome"), body.get("observed_rev")
    if not (outcome == "missing" and "observed_rev" not in body or type(rev) is int and (
            outcome == "stale" and 1 <= rev < work_records.MAX_REVISIONS and rev != expected_rev
            or outcome == "nonblocked" and 1 <= rev < work_records.MAX_REVISIONS and expected_rev in (None, rev)
            or outcome == "exhausted" and rev == work_records.MAX_REVISIONS)):
        raise ConversionError("invalid open refusal result")


def _check_unavailable(result: dict, request_id: str) -> None:
    body = result["body"]
    check_refusal(body, None)
    expected = {"version": 2, "binding_state": "unavailable", "request": request_id,
                "outcome": body["outcome"]}
    if "observed_rev" in body:
        expected["observed_rev"] = body["observed_rev"]
    _check_exact(result, {"id": result_id(request_id), "refs": [], "body": expected})


def _check_result(result: dict, request_id: str, item: str, expected_rev: int,
                  opened: dict | None, thread: dict | None = None, *,
                  unreferenced_migration: bool = False) -> None:
    """Match immutable results to the request and any supplied replayed thread."""
    if not isinstance(result, dict) or not isinstance(result.get("body"), dict):
        raise ConversionError("invalid open result")
    body = result["body"]
    rev = body.get("observed_rev")
    if opened is None:
        check_refusal(body, expected_rev)
        outcome = body["outcome"]
        if thread is not None and rev is not None:
            if not isinstance(thread, dict):
                raise ConversionError("open refusal needs its complete replayed work thread")
            view, events = thread.get("item"), thread.get("events")
            if (not isinstance(view, dict) or view.get("item") != item
                    or type(view.get("rev")) is not int
                    or not 1 <= view["rev"] <= work_records.MAX_REVISIONS
                    or not isinstance(events, list) or not 1 <= len(events) <= 2 * work_records.MAX_REVISIONS):
                raise ConversionError("open refusal needs its complete replayed work thread")
            revisions, statuses = set(), {}
            for entry in events:
                if (not isinstance(entry, tuple) or len(entry) != 2
                        or not isinstance(entry[1], dict)
                        or type(entry[1].get("rev")) is not int
                        or not 1 <= entry[1]["rev"] <= work_records.MAX_REVISIONS):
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
    if unreferenced_migration:
        if result.get("author") != "operator" or "replaces" not in result:
            raise ConversionError("unreferenced result is not a migration")
        opened = dict(opened, refs=[])
    _check_exact(result, opened)


def plan_request_retirement(request: dict, result: dict, thread: dict | None,
                            referrers: list[dict], *, refs_complete: bool) -> tuple[str, ...]:
    """Check the complete inbound scan and return request-first refusal removal order."""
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

    removed = request.get("removed", False)
    if removed is False:
        binding = check_request(request)
        request_removal = request_id
    else:
        if (not isinstance(removed, dict) or removed.get("by") != "operator"
                or removed.get("id") != request_id or set(removed) != {"id", "by", "at"}
                or set(request) != {"id", "seq", "queue", "removed"}):
            raise ConversionError("request tombstone is not an exact operator retirement")
        timestamp(removed["at"], "request retirement")
        if result_body.get("binding_state") == "unavailable":
            _check_unavailable(result, request_id)
            if referrers:
                raise ConversionError("retired request still has incoming references")
            return (result["id"],)
        binding = result_body
        check_binding(binding.get("item"), binding.get("expected_rev"))
        request_removal = None
    item = binding["item"]
    unreferenced_migration = (request_removal is None and result.get("author") == "operator"
                              and result.get("refs") == [])
    _check_result(result, request_id, item, binding["expected_rev"], None, thread=thread,
                  unreferenced_migration=unreferenced_migration)
    if unreferenced_migration:
        if referrers:
            raise ConversionError("retired request still has incoming references")
        return (result["id"],)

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
                or canonical(referrer.get("body")) != canonical(result_body)
                or referrer.get("replaces") != result.get("replaces") or referrer.get("refs") != result["refs"]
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
                    or not 1 <= view["rev"] <= work_records.MAX_REVISIONS
                    or not isinstance(events, list) or not 1 <= len(events) <= 2 * work_records.MAX_REVISIONS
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
        if (view["item"] != body["item"] or not 1 <= len(events) <= 2 * work_records.MAX_REVISIONS):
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
    if rev == work_records.MAX_REVISIONS or rev != expected_rev or view["status"] != "blocked":
        outcome = "exhausted" if rev == work_records.MAX_REVISIONS else "stale" if rev != expected_rev else "nonblocked"
        return None, _result(request_id, body["item"], expected_rev, outcome, rev)
    from mizu_development import work_view

    tail = work_view.appendable_tail(thread)
    transition = transition_args(request, view, tail["id"])
    return transition, _result(request_id, body["item"], expected_rev, "opened", rev,
                               transition["id"])
