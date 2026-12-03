"""Plan activation writes and validate advisory candidates via granted queue queries."""
from __future__ import annotations

import hashlib

from convert_work import (
    ConversionError, ITEM_ID, MAX_REVISIONS, MESSAGE_ID, canonical, inventory_version,
)
from mizu.kernel.queue_query import MAX_CURSOR_CHARS, MAX_ROWS
from work_view import CLOSED, MAX_PAGES, FactLookup, QueueQuery, checked_instant, project_thread

QUEUE = "work_catalog"
RETIREMENTS_QUEUE = "work_catalog_retirements"
WORKER = "role:worker"
FIELDS = {"kind", "item", "seed_event"}
RETIREMENT_FIELDS = {"kind", "item", "seed_event", "candidate", "completion"}


def _check_id(value, pattern, field):
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise ConversionError(f"invalid catalog {field}")


def catalog_id(item: str, seed_event: str, activation_rev: int = 1) -> str:
    """Use a distinct stable id for creation and each reopen (removed ids are reserved)."""
    _check_id(item, ITEM_ID, "item")
    _check_id(seed_event, MESSAGE_ID, "seed event")
    if type(activation_rev) is not int or not 1 <= activation_rev <= MAX_REVISIONS:
        raise ConversionError("invalid catalog activation revision")
    key = ["work-catalog-active-v1", item, seed_event, activation_rev]
    return hashlib.sha256(canonical(key)).hexdigest()[:32]


def retirement_id(item: str, seed_event: str, candidate: str, completion: str) -> str:
    """Bind one retirement receipt to its exact candidate and terminal completion."""
    _check_id(item, ITEM_ID, "retirement item")
    _check_id(seed_event, MESSAGE_ID, "retirement seed event")
    _check_id(candidate, MESSAGE_ID, "retirement candidate")
    _check_id(completion, MESSAGE_ID, "retirement completion")
    key = ["work-catalog-retirement-v1", item, seed_event, candidate, completion]
    return hashlib.sha256(canonical(key)).hexdigest()[:32]




def _indexed_rows(queue_query, queue: str, field: str, value: str, limit: int,
                  page_limit: int, label: str):
    """Yield one complete, consistently paged indexed query in descending order."""
    args = {"queue": queue, "query": {
        "scope": {"field": f"body.{field}", "value": value},
        "select": ["seq", "queue", "id", "author", "removed", "removed_by",
                   "removed_at", "deliver_at", "replaces", "replaced_by", "message"],
        "limit": limit,
    }}
    cursor = view_at = previous = None
    cursors = set()
    for _ in range(page_limit):
        page = queue_query(args if cursor is None else {**args, "cursor": cursor})
        if (not isinstance(page, dict) or not isinstance(page.get("rows"), list)
                or len(page["rows"]) > limit
                or not {"view_at", "next", "pending", "more"} <= page.keys()):
            raise ConversionError(f"malformed {label} query page")
        checked_instant(page["view_at"], f"{label} view")
        if view_at is not None and page["view_at"] != view_at:
            raise ConversionError(f"inconsistent {label} query view_at")
        view_at = page["view_at"]
        cursor = page["next"]
        if cursor is None:
            if page["pending"] is not False or page["more"] is not False:
                raise ConversionError(f"{label} query is not exhausted")
        elif (not isinstance(cursor, str) or len(cursor) > MAX_CURSOR_CHARS
              or not cursor.strip() or cursor in cursors
              or page["pending"] is not True or page["more"] is not None):
            raise ConversionError(f"invalid {label} query continuation")
        if cursor is not None:
            cursors.add(cursor)
        for row in page["rows"]:
            if not isinstance(row, dict) or row.get("queue") != queue:
                raise ConversionError(f"malformed {label} row")
            _check_id(row.get("id"), MESSAGE_ID, f"{label} id")
            seq = row.get("seq")
            if type(seq) is not int or seq < 1 or (previous is not None and seq >= previous):
                raise ConversionError(f"invalid {label} query sequence")
            previous = seq
            yield row
        if cursor is None:
            return
    raise ConversionError(f"{label} query exceeds {page_limit} pages")


def activation_writes(event: dict, *, seed_event: str | None = None) -> tuple[dict, dict]:
    """Plan catalog-first queue_write requests for a seed or a validated reopen.

    Pass the exact prepared work request. For a reopen, supply the original
    seed id after validating the terminal thread and removing any stale candidate.
    Do not send the second request unless the first returned the exact live row.
    """
    if not isinstance(event, dict) or not isinstance(event.get("body"), dict):
        raise ConversionError("catalog activation requires a work queue request")
    body = event["body"]
    refs = event.get("refs")
    if not isinstance(refs, list):
        raise ConversionError("catalog activation requires explicit work refs")
    for ref in refs:
        _check_id(ref, MESSAGE_ID, "work reference")
    rev = body.get("rev")
    _check_id(event.get("id"), MESSAGE_ID, "work event")
    if (event.get("queue") != "work" or body.get("status") != "open"
            or "deliver_at" in event or "replaces" in event):
        raise ConversionError("catalog activation requires an immediate open work event")
    if seed_event is None:
        if body.get("kind") != "item" or rev != 1 or refs:
            raise ConversionError("catalog creation requires an unreferenced revision-1 seed")
        if inventory_version(body, event["id"], refs):
            raise ConversionError("conversion inventory cannot seed live work")
        seed_event = event["id"]
    elif (body.get("kind") != "transition" or rev == 1 or not refs
          or seed_event == event["id"]):
        raise ConversionError("catalog reopening requires a referenced transition from done")
    item = body.get("item")
    _check_id(item, ITEM_ID, "item")
    candidate_id = catalog_id(item, seed_event, rev)
    if candidate_id in {event["id"], seed_event} or candidate_id in refs:
        raise ConversionError("catalog candidate id conflicts with its work event")
    return ({"queue": QUEUE, "id": candidate_id, "refs": [],
             "body": {"kind": "active", "item": item, "seed_event": seed_event}}, event)


def _retirement_receipt(queue_query, candidate_id: str, limit: int, page_limit: int, *,
                        required: bool = True) -> dict | None:
    """Fetch the exactly-one live retirement receipt indexed by candidate id.

    Fail closed on missing, removed, duplicate, malformed or incomplete receipt
    evidence. Reads are bounded by the caller's page size and page limit.
    """
    _check_id(candidate_id, MESSAGE_ID, "retirement candidate")
    found = []
    for row in _indexed_rows(queue_query, RETIREMENTS_QUEUE, "candidate", candidate_id,
                             limit, page_limit, "retirement"):
        identifier = row["id"]
        if row.get("removed") is True:
            raise ConversionError("retirement receipt is removed")
        if (row.get("removed") is not False or row.get("author") != WORKER
                or row.get("removed_by") is not None or row.get("removed_at") is not None
                or any(key not in row or row[key] is not None
                       for key in ("deliver_at", "replaces", "replaced_by"))):
            raise ConversionError("malformed or unauthorized retirement row")
        message = row.get("message")
        if not isinstance(message, dict) or set(message) != {"body", "refs"}:
            raise ConversionError("retirement receipt requires an exact body and refs")
        body = message["body"]
        if (not isinstance(body, dict) or set(body) != RETIREMENT_FIELDS
                or body["kind"] != "retirement"):
            raise ConversionError("malformed retirement receipt body")
        _check_id(body["item"], ITEM_ID, "retirement item")
        _check_id(body["seed_event"], MESSAGE_ID, "retirement seed event")
        _check_id(body["candidate"], MESSAGE_ID, "retirement candidate")
        _check_id(body["completion"], MESSAGE_ID, "retirement completion")
        if body["candidate"] != candidate_id:
            raise ConversionError("retirement receipt outside requested candidate")
        if message["refs"] != [body["candidate"], body["completion"]]:
            raise ConversionError("retirement refs must pin the exact candidate and completion")
        if identifier != retirement_id(body["item"], body["seed_event"],
                                       body["candidate"], body["completion"]):
            raise ConversionError("retirement id does not match its body and refs")
        if found:
            raise ConversionError("duplicate retirement receipt")
        found.append({"id": identifier, **body})
    if not found:
        if required:
            raise ConversionError("retirement receipt is missing for catalog tombstone")
        return None
    return found[0]


def _validate_retirement(queue_query, tombstone_id: str, receipt: dict, schema: dict,
                         snapshot_lookup=None, message_lookup=None) -> None:
    """Verify a retirement receipt's terminal completion belongs to its candidate generation.

    Replays the exact work thread, so a continued terminal qualifies only when its
    exact outgoing edge replays. Older generations stay verifiable after a valid
    done-to-open reopen because the generation interval is checked, not just the
    current head. Fail closed on any mismatch or incomplete thread.
    """
    if receipt.get("candidate") != tombstone_id:
        raise ConversionError("retirement candidate does not match catalog tombstone")
    item_id, seed, completion_id = receipt["item"], receipt["seed_event"], receipt["completion"]
    thread = project_thread(queue_query, item_id, schema, snapshot_lookup=snapshot_lookup,
                            message_lookup=message_lookup)
    if thread is None:
        raise ConversionError("dangling retirement receipt: work seed is missing")
    events = thread["events"]
    seed_row, seed_body = events[0]
    if ((seed_row["id"], seed_body["kind"], seed_body["rev"]) != (seed, "item", 1)
            or inventory_version(seed_body, seed, seed_row["refs"])):
        raise ConversionError("retirement seed does not match the selected work thread")
    match = None
    for row, body in events:
        if row["id"] == completion_id:
            match = (row, body)
            break
    if match is None:
        raise ConversionError("retirement completion is not in the work thread")
    _, body = match
    if body.get("item") != item_id or body.get("kind") != "completion":
        raise ConversionError("retirement completion does not match its work thread")
    if body.get("status") not in CLOSED:
        raise ConversionError("retirement completion is not terminal")
    generations = [1]
    previous = None
    for event_row, event_body in events:
        if (previous == "done" and event_row["author"] == WORKER
                and (event_body["kind"], event_body["status"]) == ("transition", "open")):
            generations.append(event_body["rev"])
        previous = event_body["status"]
    generation = None
    for index, activation_rev in enumerate(generations):
        if catalog_id(item_id, seed, activation_rev) == tombstone_id:
            generation = (index, activation_rev)
            break
    if generation is None:
        raise ConversionError("retirement candidate does not match the work activation")
    index, activation_rev = generation
    following = generations[index + 1] if index + 1 < len(generations) else None
    completion_rev = body["rev"]
    if type(completion_rev) is not int or not activation_rev <= completion_rev:
        raise ConversionError("retirement completion does not belong to candidate generation")
    if following is not None and not completion_rev < following:
        raise ConversionError("retirement completion does not belong to candidate generation")


def _candidates(queue_query, item, limit, page_limit):
    field, value = ("kind", "active") if item is None else ("item", item)
    items, ids, tombstones = set(), set(), set()
    for row in _indexed_rows(queue_query, QUEUE, field, value, limit, page_limit, "catalog"):
        identifier = row["id"]
        if row.get("removed") is True:
            if (row.get("author") is not None or row.get("removed_by") != WORKER
                    or row.get("removed_at") is None or row.get("message") is not None
                    or any(key not in row or row[key] is not None
                           for key in ("deliver_at", "replaces", "replaced_by"))):
                raise ConversionError("catalog tombstone lacks an authorized worker removal")
            checked_instant(row["removed_at"], "catalog removal time")
            if identifier in ids or identifier in tombstones:
                raise ConversionError("duplicate catalog candidate")
            tombstones.add(identifier)
            yield {"id": identifier, "tombstone": True}
            continue
        if (row.get("removed") is not False or row.get("author") != WORKER
                or row.get("removed_by") is not None or row.get("removed_at") is not None
                or any(key not in row or row[key] is not None
                       for key in ("deliver_at", "replaces", "replaced_by"))):
            raise ConversionError("malformed or unauthorized catalog row")
        message = row.get("message")
        if not isinstance(message, dict) or set(message) != {"body", "refs"} or message["refs"] != []:
            raise ConversionError("catalog candidate requires an exact body and empty refs")
        body = message["body"]
        if not isinstance(body, dict) or set(body) != FIELDS or body["kind"] != "active":
            raise ConversionError("malformed catalog candidate body")
        _check_id(body["item"], ITEM_ID, "item")
        _check_id(body["seed_event"], MESSAGE_ID, "seed event")
        if item is not None and body["item"] != item:
            raise ConversionError("catalog candidate outside requested item")
        if body["item"] in items or identifier in ids or identifier in tombstones:
            raise ConversionError("duplicate catalog candidate")
        items.add(body["item"])
        ids.add(identifier)
        yield {"id": identifier, **body}


def retirement_write(queue_query: QueueQuery, schema: dict, item: str, *,
                     limit: int = 64, page_limit: int = MAX_PAGES,
                     snapshot_lookup: FactLookup | None = None,
                     message_lookup: FactLookup | None = None) -> dict:
    """Plan or reuse one stable receipt for a freshly validated stale candidate.

    Re-reads the item catalog (including older tombstones) and its exact work
    thread, so only a currently stale candidate can be retired. Write the returned
    receipt exactly before queue_remove, and retry the exact id, body and refs on
    uncertainty; the queue accepts an exact retry and refuses changed content.
    """
    _check_id(item, ITEM_ID, "item")
    if type(limit) is not int or not 1 <= limit <= MAX_ROWS:
        raise ConversionError("invalid catalog page size")
    if type(page_limit) is not int or not 1 <= page_limit <= MAX_PAGES:
        raise ConversionError(f"catalog page limit must be 1-{MAX_PAGES}")
    catalog = project_catalog(queue_query, schema, item=item, limit=limit,
                              page_limit=page_limit, snapshot_lookup=snapshot_lookup,
                              message_lookup=message_lookup)
    if catalog["active"]:
        raise ConversionError("active item cannot be retired")
    if len(catalog["stale"]) != 1:
        raise ConversionError("exactly one stale catalog candidate is required for retirement")
    stale = catalog["stale"][0]
    if stale["item"] != item:
        raise ConversionError("catalog candidate outside requested item")
    candidate_id, seed = stale["id"], stale["seed_event"]
    existing = _retirement_receipt(queue_query, candidate_id, limit, page_limit, required=False)
    if existing is not None:
        if existing["item"] != item or existing["seed_event"] != seed:
            raise ConversionError("retirement receipt does not match the stale candidate")
        _validate_retirement(queue_query, candidate_id, existing, schema,
                             snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
        return {"queue": RETIREMENTS_QUEUE, "id": existing["id"],
                "refs": [existing["candidate"], existing["completion"]],
                "body": {key: existing[key] for key in
                         ("kind", "item", "seed_event", "candidate", "completion")}}
    completion_id = stale["completion_event"]
    _check_id(completion_id, MESSAGE_ID, "completion")
    identifier = retirement_id(item, seed, candidate_id, completion_id)
    return {"queue": RETIREMENTS_QUEUE, "id": identifier, "refs": [candidate_id, completion_id],
            "body": {"kind": "retirement", "item": item, "seed_event": seed,
                     "candidate": candidate_id, "completion": completion_id}}


def project_catalog(queue_query: QueueQuery, schema: dict, *, item: str | None = None,
                    limit: int = 64, page_limit: int = MAX_PAGES,
                    snapshot_lookup: FactLookup | None = None,
                    message_lookup: FactLookup | None = None) -> dict:
    """Read a bounded kind or item index and validate active and stale candidates.

    A missing candidate proves nothing about work history. No results are
    returned on partial queries or invalid work; this reader performs no writes.
    A catalog tombstone is ignored only after exactly one live retirement receipt
    justifies its candidate generation; otherwise the read fails closed.
    """
    if item is not None:
        _check_id(item, ITEM_ID, "item")
    if type(limit) is not int or not 1 <= limit <= MAX_ROWS:
        raise ConversionError("invalid catalog page size")
    if type(page_limit) is not int or not 1 <= page_limit <= MAX_PAGES:
        raise ConversionError(f"catalog page limit must be 1-{MAX_PAGES}")
    result = {"active": [], "stale": []}
    for candidate in _candidates(queue_query, item, limit, page_limit):
        if candidate.get("tombstone"):
            tombstone_id = candidate["id"]
            receipt = _retirement_receipt(queue_query, tombstone_id, limit, page_limit)
            _validate_retirement(queue_query, tombstone_id, receipt, schema,
                                 snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
            continue
        item_id, seed = candidate["item"], candidate["seed_event"]
        thread = project_thread(queue_query, item_id, schema, snapshot_lookup=snapshot_lookup,
                                message_lookup=message_lookup)
        if thread is None:
            raise ConversionError("dangling catalog candidate: work seed is missing")
        view, events = thread["item"], thread["events"]
        seed_row, seed_body = events[0]
        if ((seed_row["id"], seed_body["kind"], seed_body["rev"]) != (seed, "item", 1)
                or inventory_version(seed_body, seed, seed_row["refs"])):
            raise ConversionError("catalog seed does not match the selected work thread")
        rev, previous = 1, None
        for row, body in events:
            if (previous == "done" and row["author"] == WORKER
                    and (body["kind"], body["status"]) == ("transition", "open")):
                rev = body["rev"]
            previous = body["status"]
        status = view["status"]
        if candidate["id"] != catalog_id(item_id, seed, rev):
            if (status == "done" and view["rev"] < MAX_REVISIONS
                    and candidate["id"] == catalog_id(item_id, seed, view["rev"] + 1)):
                raise ConversionError("incomplete catalog reopen: retry the exact activation writes")
            raise ConversionError("catalog id does not match the work activation")
        entry = {**candidate, "view": view}
        bucket = "active"
        if status in CLOSED:
            tail_row, tail = events[-1]
            if (tail["kind"], tail["rev"], tail["status"]) != ("completion", view["rev"], status):
                raise ConversionError("terminal catalog candidate requires a validated completion")
            entry["completion_event"] = tail_row["id"]
            bucket = "stale"
        result[bucket].append(entry)
    return result
