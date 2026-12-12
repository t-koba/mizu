"""Plan activation writes and validate advisory candidates via granted queue queries."""
from __future__ import annotations

import base64
import hashlib
import json

from convert_work import (
    CHAIN_SEAL_REASON, WAIT_RESOLUTION_REASON, ConversionError, DIGEST, ITEM_ID, MAX_REOPEN_REV,
    MAX_REVISIONS, MAX_TEXT, MESSAGE_ID, canonical, chain_message_id, chain_message_id_v3,
    inventory_version, legacy_chain_message_id,
)
from mizu.kernel.queue_query import MAX_CURSOR_CHARS, MAX_ROWS
from mizu.kernel.queues import MAX_MESSAGE_BYTES
from work_view import (
    CLOSED, MAX_PAGES, FactLookup, QueueQuery, check_immutable_fields, check_transition_scope,
    checked_body, checked_instant, project_thread,
)

QUEUE = "work_catalog"
ACTIVATIONS_QUEUE = "work_catalog_activations"
ABORTS_QUEUE = "work_catalog_activation_aborts"
RETIREMENTS_QUEUE = "work_catalog_retirements"
WORKER = "role:worker"
FIELDS = {"kind", "item", "seed_event"}
CHUNK_CHARS = 192 * 1024
MAX_PARTS = 8
MAX_REQUEST_BYTES = MAX_MESSAGE_BYTES
ATTEMPT_FIELDS = ("item", "seed_event", "candidate", "event_id", "count", "digest")
ABORT_FIELDS = {"kind", *ATTEMPT_FIELDS}
ACTIVATION_CHUNK_FIELDS = ABORT_FIELDS | {"part", "chunk"}
WORK_REQUEST_FIELDS = {"queue", "id", "refs", "body"}
RETIREMENT_FIELDS = {"kind", "item", "seed_event", "candidate", "completion"}
_LIVE = {"op": "eq", "field": "removed", "value": False}
_DIGEST_RE = DIGEST
ACTIVATION_METADATA_SELECT = [
    "seq", "queue", "id", "author", "removed", "removed_by", "removed_at",
    "deliver_at", "replaces", "replaced_by",
    "body.kind", "body.item", "body.seed_event", "body.candidate",
    "body.event_id", "body.part", "body.count", "body.digest",
]


def _check_id(value, pattern, field):
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise ConversionError(f"invalid catalog {field}")


def _check_digest(value, field):
    if not isinstance(value, str) or not _DIGEST_RE.fullmatch(value):
        raise ConversionError(f"invalid catalog {field}")


def _check_bounds(limit, page_limit):
    if type(limit) is not int or not 1 <= limit <= MAX_ROWS:
        raise ConversionError("invalid catalog page size")
    if type(page_limit) is not int or not 1 <= page_limit <= MAX_PAGES:
        raise ConversionError(f"catalog page limit must be 1-{MAX_PAGES}")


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
                  page_limit: int, label: str, *, where: dict | None = None,
                  select: list[str] | None = None):
    """Yield one complete, consistently paged indexed query in descending order.

    Consistency holds within this query only; separate catalog, activation,
    and work-thread queries are not one atomic snapshot.
    """
    chosen = list(select) if select is not None else [
        "seq", "queue", "id", "author", "removed", "removed_by",
        "removed_at", "deliver_at", "replaces", "replaced_by", "message",
    ]
    args = {"queue": queue, "query": {
        "scope": {"field": f"body.{field}", "value": value},
        "select": chosen,
        "limit": limit,
    }}
    if where is not None:
        args["query"]["where"] = where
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


def _candidate_write(item, seed, rev):
    return {"queue": QUEUE, "id": catalog_id(item, seed, rev), "refs": [],
            "body": {"kind": "active", "item": item, "seed_event": seed}}


def _attempt_id(domain, candidate, event_id, *suffix):
    _check_id(candidate, MESSAGE_ID, "activation candidate")
    _check_id(event_id, MESSAGE_ID, "activation event")
    return hashlib.sha256(canonical([domain, candidate, event_id, *suffix])).hexdigest()[:32]


def activation_abort_id(candidate: str, event_id: str) -> str:
    """Reserve the whole attempt, independent of request digest or part count."""
    return _attempt_id("work-catalog-activation-abort-v1", candidate, event_id)


def activation_chunk_id(candidate: str, event_id: str, part: int) -> str:
    """Bind each chunk to its attempt and part index."""
    if type(part) is not int or not 0 <= part < MAX_PARTS:
        raise ConversionError("invalid catalog activation part")
    return _attempt_id("work-catalog-activation-chunk-v2", candidate, event_id, part)


def _activation_writes(event, schema, *, seed_event=None):
    """Encode an exact request, independently of the current queue state."""
    if (not isinstance(schema, dict)
            or not isinstance(event, dict) or set(event) != WORK_REQUEST_FIELDS
            or not isinstance(event["body"], dict)
            or not all(isinstance(key, str) for key in event["body"])):
        raise ConversionError("catalog activation requires an exact work queue request and schema")
    body = checked_body(event, schema)
    for name, spec in schema.items():
        if spec.get("required") and name not in body:
            raise ConversionError("invalid field in catalog activation work body")
    refs = event["refs"]
    if not isinstance(refs, list):
        raise ConversionError("catalog activation requires explicit work refs")
    for ref in refs:
        _check_id(ref, MESSAGE_ID, "work reference")
    rev = body.get("rev")
    _check_id(event.get("id"), MESSAGE_ID, "work event")
    if (event.get("queue") != "work" or body.get("status") != "open"
            or body.get("holder") is not None):
        raise ConversionError("catalog activation requires an immediate open work event")
    if seed_event is None:
        if body.get("kind") != "item" or rev != 1 or refs:
            raise ConversionError("catalog creation requires an unreferenced revision-1 seed")
        seed_event = event["id"]
    elif (body.get("kind") != "transition" or rev == 1 or len(refs) != 1
          or seed_event == event["id"] or event["id"] in refs):
        raise ConversionError("catalog reopening requires a referenced transition from done")
    if body["kind"] == "transition":
        reason = body.get("reason")
        if (type(rev) is not int or not 2 <= rev <= MAX_REOPEN_REV + 1
                or not isinstance(reason, str) or not reason.strip() or len(reason) > MAX_TEXT
                or "\x00" in reason or reason in {WAIT_RESOLUTION_REASON, CHAIN_SEAL_REASON}
                or body.get("snapshot") is not None or {"proof", "proof_bundle"} & body.keys()):
            raise ConversionError("catalog activation requires a valid reopen reason and open state")
    candidate = _candidate_write(body.get("item"), seed_event, rev)
    candidate_id = candidate["id"]
    if candidate_id in {event["id"], seed_event} or candidate_id in refs:
        raise ConversionError("catalog candidate id conflicts with its work event")
    try:
        raw = canonical(event)
    except (TypeError, ValueError, RecursionError, UnicodeError) as exc:
        raise ConversionError("catalog work request is not canonical JSON") from exc
    if len(raw) > MAX_REQUEST_BYTES:
        raise ConversionError("catalog work request exceeds the activation size bound")
    if inventory_version(body, event["id"], event["refs"]):
        raise ConversionError("conversion inventory cannot seed live work")
    if any(event["id"] == archived_id(body["item"], body["rev"], body["kind"])
           for archived_id in (chain_message_id, chain_message_id_v3, legacy_chain_message_id)):
        raise ConversionError("archival event id cannot activate live work")
    encoded = base64.b64encode(raw).decode("ascii")
    total = (len(encoded) + CHUNK_CHARS - 1) // CHUNK_CHARS if encoded else 1
    if total < 1 or total > MAX_PARTS:
        raise ConversionError("catalog work request exceeds the activation size bound")
    digest = hashlib.sha256(raw).hexdigest()
    item = candidate["body"]["item"]
    seed = candidate["body"]["seed_event"]
    event_id = event["id"]
    abort_id = activation_abort_id(candidate_id, event_id)
    reserved = {candidate_id, event_id, seed, *refs}
    if abort_id in reserved:
        raise ConversionError("catalog activation abort id conflicts with a work event or candidate")
    reserved.add(abort_id)
    chunks: list[dict] = []
    for part in range(total):
        piece = encoded[part * CHUNK_CHARS:(part + 1) * CHUNK_CHARS]
        if not 1 <= len(piece) <= CHUNK_CHARS or len(piece) % 4 != 0:
            raise ConversionError("catalog activation chunk exceeds its size bound")
        identifier = activation_chunk_id(candidate_id, event_id, part)
        if identifier in reserved:
            raise ConversionError("catalog activation intent id conflicts with a work event or candidate")
        chunks.append({"queue": ACTIVATIONS_QUEUE, "id": identifier, "refs": [],
                       "body": {"kind": "activation", "item": item, "seed_event": seed,
                                "candidate": candidate_id, "event_id": event_id,
                                "part": part, "count": total, "digest": digest, "chunk": piece}})
    if len({write["id"] for write in chunks}) != len(chunks):
        raise ConversionError("duplicate catalog activation intent")
    return tuple(chunks), candidate, event


def _activation_generations(events):
    """Derive the seed and generation boundaries from a validated replay."""
    seed_row, seed_body = events[0]
    seed = seed_row["id"]
    if inventory_version(seed_body, seed, seed_row["refs"]):
        raise ConversionError("conversion inventory cannot seed a catalog candidate")
    if (seed_body["kind"], seed_body["rev"]) != ("item", 1):
        raise ConversionError("catalog requires a revision-1 work seed")
    revisions, previous = [1], None
    for row, body in events:
        if (previous == "done" and row["author"] == WORKER
                and (body["kind"], body["status"]) == ("transition", "open")):
            revisions.append(body["rev"])
        previous = body["status"]
    return seed, revisions


def _check_live_row(row, label):
    if (row.get("removed") is not False or row.get("author") != WORKER
            or row.get("removed_by") is not None or row.get("removed_at") is not None
            or any(key not in row or row[key] is not None
                   for key in ("deliver_at", "replaces", "replaced_by"))):
        raise ConversionError(f"malformed or unauthorized {label} row")


def _live_message(row, label):
    _check_live_row(row, label)
    message = row.get("message")
    if not isinstance(message, dict) or set(message) != {"body", "refs"}:
        raise ConversionError(f"{label} requires an exact body and refs")
    return message


def _activation_fact(message_lookup, queue, identifier, label):
    """Point-read one deterministic id; only a confirmed absence returns None."""
    if message_lookup is None:
        raise ConversionError(f"catalog {label} lookup is unavailable")
    try:
        fact = message_lookup(identifier)
    except Exception:
        raise ConversionError(f"catalog {label} lookup is unavailable") from None
    if fact is None:
        return None
    if (not isinstance(fact, dict) or fact.get("queue") != queue or fact.get("id") != identifier
            or type(fact.get("seq")) is not int or fact["seq"] < 1):
        raise ConversionError(f"malformed or out-of-scope catalog {label} lookup result")
    if "removed" in fact:
        removal = fact["removed"]
        if (set(fact) != {"queue", "id", "seq", "removed"}
                or not isinstance(removal, dict) or set(removal) != {"id", "by", "at"}
                or removal["id"] != identifier or removal["by"] != WORKER):
            raise ConversionError(f"catalog {label} tombstone lacks an authorized worker removal")
        checked_instant(removal["at"], f"{label} removal time")
    return fact


def _attempt_metadata(body):
    metadata = {key: body.get(key) for key in ATTEMPT_FIELDS}
    _check_id(metadata["item"], ITEM_ID, "item")
    for key in ("seed_event", "candidate", "event_id"):
        _check_id(metadata[key], MESSAGE_ID, f"activation {key}")
    _check_digest(metadata["digest"], "activation digest")
    count = metadata["count"]
    if type(count) is not int or not 1 <= count <= MAX_PARTS:
        raise ConversionError("malformed catalog activation intent count")
    return metadata


def _expected_chunks(group):
    return {activation_chunk_id(group["candidate"], group["event_id"], part)
            for part in range(group["count"])}


def _attempt_tombstones(message_lookup, identifiers):
    """Distinguish retained removals from unwritten parts at exact missing chunk ids."""
    found = set()
    for identifier in sorted(identifiers):
        fact = _activation_fact(message_lookup, ACTIVATIONS_QUEUE, identifier, "activation chunk")
        if fact is None:
            continue
        if "removed" not in fact:
            raise ConversionError("live catalog activation chunk is missing from the indexed query")
        found.add(identifier)
    return found


def _activation_groups(queue_query, item, limit, page_limit, *, message_lookup,
                       payload=False, check_abort_tombstones=True):
    """Read at most one live attempt per item, selecting payload only for recovery.

    Point-read missing chunk ids and, unless already checked, the deterministic
    abort id for each observed attempt. Live discovery remains indexed.
    """
    field, value = ("kind", "activation") if item is None else ("item", item)
    groups, seen = {}, set()
    for row in _indexed_rows(queue_query, ACTIVATIONS_QUEUE, field, value, limit, page_limit,
                             "activation intent", where=_LIVE,
                             select=None if payload else ACTIVATION_METADATA_SELECT):
        identifier = row["id"]
        if identifier in seen:
            raise ConversionError("duplicate catalog activation intent")
        seen.add(identifier)
        if payload:
            message = _live_message(row, "activation intent")
            body = message["body"]
            if not isinstance(body, dict) or set(body) != ACTIVATION_CHUNK_FIELDS or message["refs"] != []:
                raise ConversionError("malformed catalog activation intent body or refs")
            piece = body["chunk"]
            if not isinstance(piece, str) or not 1 <= len(piece) <= CHUNK_CHARS or len(piece) % 4:
                raise ConversionError("catalog activation intent chunk exceeds its size bound or is missing")
            try:
                base64.b64decode(piece, validate=True)
            except (ValueError, UnicodeError) as exc:
                raise ConversionError("malformed catalog activation intent encoding") from exc
        else:
            _check_live_row(row, "activation intent")
            body = {key: row.get(f"body.{key}") for key in ("kind", "part", *ATTEMPT_FIELDS)}
        if body["kind"] != "activation":
            raise ConversionError("malformed catalog activation intent body or refs")
        metadata = _attempt_metadata(body)
        item_val = metadata["item"]
        part = body["part"]
        if type(part) is not int or not 0 <= part < MAX_PARTS:
            raise ConversionError("malformed catalog activation intent part")
        if not 0 <= part < metadata["count"]:
            raise ConversionError("catalog activation intent part outside its count")
        if item is not None and item_val != item:
            raise ConversionError("activation intent outside requested item")
        if identifier != activation_chunk_id(metadata["candidate"], metadata["event_id"], part):
            raise ConversionError("catalog activation intent does not match its id, body or exact work request")
        group = groups.setdefault(item_val, {**metadata, "parts": {}})
        if any(group[key] != metadata[key] for key in ATTEMPT_FIELDS):
            raise ConversionError("conflicting catalog activation intents for item")
        group["parts"][part] = row

    request_ids: set[str] = set()
    for group in groups.values():
        candidate, event_id, seed = (group[key] for key in ("candidate", "event_id", "seed_event"))
        expected = _expected_chunks(group)
        identities = {candidate, event_id, seed}
        abort_id = activation_abort_id(candidate, event_id)
        combined = expected | identities | {abort_id}
        if check_abort_tombstones and _abort_tombstoned(message_lookup, candidate, event_id):
            raise ConversionError("aborted catalog activation still has live chunks after receipt removal")
        if (candidate in {event_id, seed} or len(combined) != group["count"] + len(identities) + 1
                or request_ids & combined):
            raise ConversionError("conflicting request ids in catalog activation intents")
        request_ids.update(combined)
        live_ids = {row["id"] for row in group["parts"].values()}
        group["expected"] = expected
        missing = expected - live_ids
        group["tombstoned"] = _attempt_tombstones(message_lookup, missing)
        group["missing"] = missing - group["tombstoned"]
        group["complete"] = not missing
    return groups


def _decode_activation(entry, schema):
    ordered_rows = [entry["parts"][part] for part in range(entry["count"])]
    encoded = "".join(row["message"]["body"]["chunk"] for row in ordered_rows)
    try:
        raw = base64.b64decode(encoded, validate=True)
    except (ValueError, UnicodeError) as exc:
        raise ConversionError("malformed catalog activation intent encoding") from exc
    if hashlib.sha256(raw).hexdigest() != entry["digest"]:
        raise ConversionError("catalog activation intent does not match its id, body or exact work request")
    try:
        event = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise ConversionError("malformed catalog activation intent encoding") from exc
    seed = entry["seed_event"]
    is_seed = isinstance(event, dict) and event.get("id") == seed
    writes = _activation_writes(event, schema, seed_event=None if is_seed else seed)
    chunks, candidate, work = writes
    if (len(chunks) != len(ordered_rows) or candidate["id"] != entry["candidate"]
            or work["id"] != entry["event_id"] or any(
                write["id"] != row["id"] or write["body"] != row["message"]["body"]
                for write, row in zip(chunks, ordered_rows))):
        raise ConversionError("catalog activation intent does not match its id, body or exact work request")
    return writes


def _abort_request(group):
    return {"queue": ABORTS_QUEUE, "id": activation_abort_id(group["candidate"], group["event_id"]),
            "refs": [], "body": {"kind": "abort", **{key: group[key] for key in ATTEMPT_FIELDS}}}


def _abort_metadata(identifier, message, item):
    body = message["body"]
    if not isinstance(body, dict) or set(body) != ABORT_FIELDS or body["kind"] != "abort":
        raise ConversionError("malformed catalog activation abort receipt body")
    metadata = _attempt_metadata(body)
    if (metadata["count"] < 2 or (item is not None and metadata["item"] != item)
            or identifier != _abort_request(metadata)["id"] or message["refs"] != []):
        raise ConversionError("catalog activation abort receipt does not match its id, body or refs")
    return metadata


def _abort_receipts(queue_query, item, limit, page_limit):
    field, value = ("kind", "abort") if item is None else ("item", item)
    live, seen = {}, set()
    for row in _indexed_rows(queue_query, ABORTS_QUEUE, field, value, limit, page_limit,
                             "activation abort", where=_LIVE):
        identifier = row["id"]
        if identifier in seen:
            raise ConversionError("duplicate catalog activation abort receipt")
        seen.add(identifier)
        metadata = _abort_metadata(identifier, _live_message(row, "activation abort receipt"), item)
        item_val = metadata["item"]
        if item_val in live:
            raise ConversionError("conflicting catalog activation abort receipts for item")
        live[item_val] = metadata
    return live


def _abort_fact(message_lookup, abort_id):
    """Point-read one deterministic abort receipt, including retained removal."""
    fact = _activation_fact(message_lookup, ABORTS_QUEUE, abort_id, "activation abort")
    if fact is not None and "removed" not in fact:
        # Point reads omit absent replacement links, unlike the query projection.
        row = {"replaces": None, "replaced_by": None, **fact, "removed": False}
        _check_live_row(row, "activation abort receipt")
        checked_instant(fact.get("at"), "activation abort receipt time")
    return fact


def _abort_tombstoned(message_lookup, candidate, event_id):
    """Report whether the deterministic abort id is a retained removal."""
    abort_id = activation_abort_id(candidate, event_id)
    fact = _abort_fact(message_lookup, abort_id)
    return fact is not None and "removed" in fact


def _attempt_aborted(message_lookup, attempt):
    """Check one reserved receipt id, including retained removal evidence."""
    identifier = activation_abort_id(attempt["candidate"], attempt["event_id"])
    fact = _abort_fact(message_lookup, identifier)
    if fact is None:
        return False
    if "removed" in fact:
        return True
    metadata = _abort_metadata(identifier, {key: fact.get(key) for key in ("body", "refs")},
                               attempt["item"])
    if any(metadata[key] != attempt[key] for key in ("seed_event", "candidate", "event_id")):
        raise ConversionError("catalog activation abort receipt does not match its attempt")
    return True


def activation_writes(queue_query: QueueQuery, event: dict, schema: dict, *,
                      message_lookup: FactLookup | None = None,
                      seed_event: str | None = None, limit: int = 64,
                      page_limit: int = MAX_PAGES) -> tuple[tuple[dict, ...], dict, dict]:
    """Check an item's durable attempt state before planning ordered activation writes.

    The caller serializes the whole protocol. Supply the original seed for a
    reopen after validating the terminal thread and retiring its old candidate.
    Supply a trusted by-id reader returning a QueueStore.message view, or None
    only for confirmed absence of the requested id.
    """
    _check_bounds(limit, page_limit)
    writes = _activation_writes(event, schema, seed_event=seed_event)
    chunks, candidate, _ = writes
    item = candidate["body"]["item"]
    attempt = chunks[0]["body"]
    if _attempt_aborted(message_lookup, attempt):
        raise ConversionError("catalog activation attempt was aborted")
    if _abort_receipts(queue_query, item, limit, page_limit):
        raise ConversionError("finish catalog activation abort cleanup before starting a new attempt")
    # The exact attempt was checked by id; any other live attempt is rejected below.
    groups = _activation_groups(queue_query, item, limit, page_limit, message_lookup=message_lookup,
                                check_abort_tombstones=False)
    group = groups.get(item)
    if group is not None and any(group[key] != attempt[key] for key in ATTEMPT_FIELDS):
        raise ConversionError("conflicting catalog activation intent: recover or abort the existing attempt")
    if (group["tombstoned"] if group is not None else _attempt_tombstones(
            message_lookup, _expected_chunks(attempt))):
        raise ConversionError("catalog activation chunk ids have already been removed")
    return writes


def _retirement_receipt(queue_query, candidate_id: str, limit: int, page_limit: int) -> dict | None:
    """Fetch the exactly-one live retirement receipt indexed by candidate id.

    Return None only for a complete empty lookup. Removed, duplicate, malformed
    and incomplete evidence fail closed within the caller's query bounds.
    """
    _check_id(candidate_id, MESSAGE_ID, "retirement candidate")
    found = None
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
        if found is not None:
            raise ConversionError("duplicate retirement receipt")
        found = {"id": identifier, **body}
    return found


def _catalog_scope(item):
    return ("kind", "active") if item is None else ("item", item)


def _tombstone_receipt(queue_query, item, candidate_id, limit, page_limit):
    receipt = _retirement_receipt(queue_query, candidate_id, limit, page_limit)
    if receipt is None:
        # The proof lookup can expire both records after the first catalog
        # read. Only a fresh, exhausted lookup of this id can establish absence.
        field, value = _catalog_scope(item)
        for _ in _indexed_rows(queue_query, QUEUE, field, value, limit, page_limit,
                               "catalog recheck", where={"op": "eq", "field": "id", "value": candidate_id}):
            raise ConversionError("retirement receipt is missing for catalog tombstone")
    return receipt


def _validate_retirement(tombstone_id: str, receipt: dict, thread: dict | None) -> None:
    """Verify a retirement receipt's terminal completion belongs to its candidate generation.

    Use the validated replay, so a continued terminal qualifies only when its
    exact outgoing edge replays. Older generations stay verifiable after a valid
    done-to-open reopen because the generation interval is checked, not just the
    current head. Fail closed on any mismatch or incomplete thread.
    """
    if receipt.get("candidate") != tombstone_id:
        raise ConversionError("retirement candidate does not match catalog tombstone")
    item_id, seed, completion_id = receipt["item"], receipt["seed_event"], receipt["completion"]
    if thread is None:
        raise ConversionError("dangling retirement receipt: work seed is missing")
    events = thread["events"]
    replayed_seed, generations = _activation_generations(events)
    if thread["item"]["item"] != item_id or replayed_seed != seed:
        raise ConversionError("retirement seed does not match the selected work thread")
    match = None
    for index, (row, body) in enumerate(events):
        if row["id"] == completion_id:
            match = (index, row, body)
            break
    if match is None:
        raise ConversionError("retirement completion is not in the work thread")
    index, row, body = match
    following = events[index + 1][1] if index + 1 < len(events) else {}
    # Mirror replay's live inline completion: a terminal transition is a
    # completion only when it carries proof, or is the live worker's own drop.
    # A marked wait resolution is not a completion even when proof is present.
    has_proof = "proof" in body or "proof_bundle" in body
    marked_resolution = body.get("reason") == WAIT_RESOLUTION_REASON
    inline_drop = (body.get("status") == "dropped"
                   and row.get("author") == WORKER)
    inline_completion = (body.get("kind") == "transition"
                         and body.get("status") in ("done", "dropped")
                         and not marked_resolution
                         and (has_proof or inline_drop)
                         and (following.get("kind"), following.get("item"),
                              following.get("rev")) != ("completion", item_id,
                                                         body.get("rev")))
    if body.get("item") != item_id or (
            body.get("kind") != "completion" and not inline_completion):
        raise ConversionError("retirement completion does not match its work thread")
    if body.get("status") not in CLOSED:
        raise ConversionError("retirement completion is not terminal")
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


def _candidates(queue_query, item, limit, page_limit, *, live_only=False):
    field, value = _catalog_scope(item)
    items, ids, tombstones = set(), set(), set()
    for row in _indexed_rows(queue_query, QUEUE, field, value, limit, page_limit, "catalog",
                             where=_LIVE if live_only else None):
        identifier = row["id"]
        if row.get("removed") is True:
            if (live_only or row.get("author") is not None or row.get("removed_by") != WORKER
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


def existing_candidate_write(queue_query: QueueQuery, schema: dict, item: str, *,
                             limit: int = 64, page_limit: int = MAX_PAGES,
                             snapshot_lookup: FactLookup | None = None,
                             message_lookup: FactLookup | None = None) -> dict:
    """Plan one advisory candidate for already-active work, without writing it.

    Replay the exact indexed work thread and exhaust the scoped catalog query.
    Reuse an exact live candidate on retry; do not replace stale or unproven rows.
    The reads are bounded but not transactional; this is for cutover planning.
    """
    _check_id(item, ITEM_ID, "item")
    _check_bounds(limit, page_limit)
    work_ids = set()

    def observe_query(args):
        page = queue_query(args)
        # Include archival rows and tombstones even when replay selects a different chain.
        if args["queue"] == "work" and isinstance(page, dict) and isinstance(page.get("rows"), list):
            work_ids.update(row["id"] for row in page["rows"]
                            if isinstance(row, dict) and isinstance(row.get("id"), str))
        return page

    thread = project_thread(observe_query, item, schema, snapshot_lookup=snapshot_lookup,
                            message_lookup=message_lookup)
    if thread is None:
        raise ConversionError("catalog adoption requires an existing work thread")
    seed, generations = _activation_generations(thread["events"])
    if thread["item"]["status"] in CLOSED:
        raise ConversionError("closed work cannot be adopted into the active catalog")
    request = _candidate_write(item, seed, generations[-1])
    identifier = request["id"]
    if identifier in work_ids or any(identifier in row["refs"] for row, _ in thread["events"]):
        raise ConversionError("catalog candidate id conflicts with a work event or reference")
    # Finish paging before receipt housekeeping can change the catalog view.
    for candidate in list(_candidates(queue_query, item, limit, page_limit)):
        if candidate.get("tombstone"):
            tombstone_id = candidate["id"]
            receipt = _tombstone_receipt(queue_query, item, tombstone_id, limit, page_limit)
            if receipt is None:
                continue
            _validate_retirement(tombstone_id, receipt, thread)
            if tombstone_id == identifier:
                raise ConversionError("active catalog candidate id is already retired")
        elif candidate["seed_event"] != seed or candidate["id"] != identifier:
            raise ConversionError("catalog candidate does not match the current work activation")
    return request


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
    existing = _retirement_receipt(queue_query, candidate_id, limit, page_limit)
    if existing is not None:
        if existing["item"] != item or existing["seed_event"] != seed:
            raise ConversionError("retirement receipt does not match the stale candidate")
        thread = project_thread(queue_query, item, schema, snapshot_lookup=snapshot_lookup,
                                message_lookup=message_lookup)
        _validate_retirement(candidate_id, existing, thread)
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




def _hash_work_event(row, body) -> str:
    """Digest the exact canonical work request for intent comparison."""
    refs = row.get("refs")
    if not isinstance(refs, list):
        raise ConversionError("activation work event refs are malformed")
    event = {"queue": "work", "id": row["id"], "refs": list(refs), "body": body}
    try:
        raw = canonical(event)
    except (TypeError, ValueError, RecursionError, UnicodeError) as exc:
        raise ConversionError("catalog work request is not canonical JSON") from exc
    return hashlib.sha256(raw).hexdigest()


def _activation_thread_full(queue_query, item, schema, intent, **facts):
    """Replay the item and validate that the intent is either exact or appendable."""
    chunks, candidate, work = intent
    observed = False
    reserved = {write["id"] for write in chunks} | {
        candidate["id"], activation_abort_id(candidate["id"], work["id"]),
    }

    def observe_query(args):
        nonlocal observed
        query = args["query"]
        if args["queue"] != "work" or query["scope"]["value"] != item:
            return queue_query(args)
        metadata = ["removed_by", "removed_at", "deliver_at", "replaces", "replaced_by"]
        page = queue_query({**args, "query": {**query, "select": query["select"] + metadata}})
        if isinstance(page, dict) and isinstance(page.get("rows"), list):
            for row in page["rows"]:
                if not isinstance(row, dict):
                    continue
                identifier = row.get("id")
                message = row.get("message")
                refs = message.get("refs") if isinstance(message, dict) else None
                if (isinstance(identifier, str) and identifier in reserved
                        or isinstance(refs, list) and any(isinstance(ref, str) and ref in reserved
                                                         for ref in refs)):
                    raise ConversionError("activation intent or candidate conflicts with the work thread")
                if identifier == work["id"]:
                    if observed or _live_message(row, "activation work event") != {
                            "body": work["body"], "refs": work["refs"]}:
                        raise ConversionError("activation work event conflicts with its exact intent")
                    observed = True
        return page

    thread = project_thread(observe_query, item, schema, **facts)
    body = work["body"]
    if thread is not None:
        events = thread["events"]
        seed, generations = _activation_generations(events)
        if seed != candidate["body"]["seed_event"]:
            raise ConversionError("activation intent seed does not match the work thread")
        if observed:
            if body["rev"] != generations[-1] or not any(row["id"] == work["id"] for row, _ in events):
                raise ConversionError("exact activation work event is not a selected work activation")
            return thread, True
        view = thread["item"]
        if (body["kind"] == "transition" and view["status"] == "done"
                and view["kind"] == "completion" and view["rev"] <= MAX_REOPEN_REV
                and body["rev"] == view["rev"] + 1 and work["refs"] == [events[-1][0]["id"]]
                and isinstance(view.get("proof"), str) and isinstance(view.get("proof_bundle"), str)):
            check_immutable_fields(view, body, has_description=True)
            check_transition_scope(view, body, WORKER)
            return thread, False
    elif not observed and body["kind"] == "item":
        return None, False
    raise ConversionError("activation intent is incompatible with the selected work thread")


def _activation_thread_metadata(queue_query, item, schema, group, **facts):
    """Validate a metadata-only intent against the replayed work thread.

    Uses only the recorded event_id and full-request digest, never the stored
    payload, so global discovery stays page-bounded. Returns (thread, verified)
    where verified means the exact work event is present and matches.
    """
    candidate_id = group["candidate"]
    seed = group["seed_event"]
    event_id = group["event_id"]
    digest = group["digest"]
    reserved = group["expected"] | {candidate_id, activation_abort_id(candidate_id, event_id)}
    thread = project_thread(queue_query, item, schema, **facts)
    if thread is None:
        return None, False
    events = thread["events"]
    replayed_seed, generations = _activation_generations(events)
    if replayed_seed != seed:
        raise ConversionError("activation intent seed does not match the work thread")
    for row, _body in events:
        if row["id"] in reserved:
            raise ConversionError("activation intent or candidate conflicts with the work thread")
        refs = row.get("refs") or []
        if any(ref in reserved for ref in refs if isinstance(ref, str)):
            raise ConversionError("activation intent or candidate conflicts with the work thread")
    match = None
    for row, body in events:
        if row["id"] == event_id:
            match = (row, body)
            break
    if match is None:
        return thread, False
    row, body = match
    if _hash_work_event(row, body) != digest:
        raise ConversionError("activation work event conflicts with its exact intent")
    if body.get("rev") != generations[-1]:
        raise ConversionError("exact activation work event is not a selected work activation")
    return thread, True


def _validate_abort(queue_query, schema, attempt, group, *, candidates, occupied_items, **facts):
    """Require metadata agreement and prove neither activation write has happened."""
    item, seed, candidate, event_id = (attempt[key] for key in ("item", "seed_event", "candidate", "event_id"))
    if group is not None and (not group["missing"] or any(group[key] != attempt[key] for key in ATTEMPT_FIELDS)):
        raise ConversionError("catalog activation abort receipt conflicts with live intent metadata")
    if candidate in candidates or item in occupied_items:
        raise ConversionError("cannot abort catalog activation with an existing candidate")
    reserved = _expected_chunks(attempt) | {candidate, activation_abort_id(candidate, event_id)}

    def observe_query(args):
        page = queue_query(args)
        if (args["queue"] == "work" and args["query"]["scope"]["value"] == item
                and isinstance(page, dict) and isinstance(page.get("rows"), list)):
            for row in page["rows"]:
                if not isinstance(row, dict):
                    continue
                identifier = row.get("id")
                if identifier == event_id:
                    raise ConversionError("cannot abort catalog activation with an existing work event")
                message = row.get("message")
                refs = message.get("refs") if isinstance(message, dict) else None
                if (isinstance(identifier, str) and identifier in reserved
                        or isinstance(refs, list) and any(isinstance(ref, str) and ref in reserved for ref in refs)):
                    raise ConversionError("activation abort conflicts with the work thread")
        return page

    thread = project_thread(observe_query, item, schema, **facts)
    if thread is None:
        rev = 1 if event_id == seed else None
    else:
        view = thread["item"]
        replayed_seed, _ = _activation_generations(thread["events"])
        rev = view["rev"] + 1 if (event_id != seed and replayed_seed == seed and view["status"] == "done"
                                 and view["kind"] == "completion" and view["rev"] <= MAX_REOPEN_REV) else None
    if rev is None or candidate != catalog_id(item, seed, rev):
        raise ConversionError("catalog activation abort does not match the replayed work thread or candidate")
    return thread


def _candidate_presence(candidates):
    return {"candidates": {entry["id"] for entry in candidates},
            "occupied_items": {entry["item"] for entry in candidates if not entry.get("tombstone")}}


def _chunk_removals(group):
    return [{"id": row["id"]} for _, row in sorted(group["parts"].items())]


def _abort_cleanup(queue_query, schema, receipt, group, candidates, **facts):
    _validate_abort(queue_query, schema, receipt, group, **_candidate_presence(candidates), **facts)
    return {"writes": (), "remove": (_chunk_removals(group) if group is not None
                                     else [{"id": _abort_request(receipt)["id"]}])}


def abort_activation(queue_query: QueueQuery, schema: dict, item: str, *,
                     limit: int = 64, page_limit: int = MAX_PAGES,
                     snapshot_lookup: FactLookup | None = None,
                     message_lookup: FactLookup | None = None) -> dict:
    """Explicitly abandon a partial intent or resume its receipt-gated cleanup.

    The first plan returns only the receipt write. Re-query after an uncertain
    write or removal: only an exact live receipt permits chunk removal, and
    only an exhausted fresh read with no live chunks permits receipt removal.
    """
    _check_id(item, ITEM_ID, "item")
    _check_bounds(limit, page_limit)
    facts = {"snapshot_lookup": snapshot_lookup, "message_lookup": message_lookup}
    receipts = _abort_receipts(queue_query, item, limit, page_limit)
    groups = _activation_groups(queue_query, item, limit, page_limit,
                                message_lookup=message_lookup)
    group = groups.get(item)
    candidates = list(_candidates(queue_query, item, limit, page_limit))
    if item in receipts:
        return _abort_cleanup(queue_query, schema, receipts[item], group, candidates, **facts)
    if group is None or not group["missing"] or group["tombstoned"]:
        raise ConversionError("catalog activation abort requires a partial intent with unwritten chunks")
    _validate_abort(queue_query, schema, group, None, **_candidate_presence(candidates), **facts)
    return {"writes": (_abort_request(group),), "remove": None}


def _catalog_evidence(queue_query, schema, item, limit, page_limit, *, live_only, **facts):
    if type(live_only) is not bool or (live_only and item is not None):
        raise ConversionError("live-only discovery requires global scope")
    if item is not None:
        _check_id(item, ITEM_ID, "item")
    _check_bounds(limit, page_limit)
    candidates = list(_candidates(queue_query, item, limit, page_limit, live_only=live_only))
    receipts = _abort_receipts(queue_query, item, limit, page_limit)
    by_item = _activation_groups(queue_query, item, limit, page_limit,
                                 message_lookup=facts.get("message_lookup"))
    presence = _candidate_presence(candidates)
    if live_only:
        # A retained removal still conflicts with a pending activation or abort.
        # Check only ids absent from the live index, never unrelated history.
        pending = {row["candidate"] for rows in (by_item, receipts) for row in rows.values()}
        for identifier in sorted(pending - presence["candidates"]):
            if _activation_fact(facts.get("message_lookup"), QUEUE, identifier, "candidate") is not None:
                raise ConversionError("pending activation conflicts with catalog candidate history")
    # Group compact proofs, not full histories. A reopened item and all
    # its retired generations must agree with the same validated replay.
    retired = {}
    intent_candidates = {group["candidate"] for group in by_item.values()
                         if group["item"] not in receipts}
    for candidate in candidates:
        if not candidate.get("tombstone"):
            continue
        tombstone_id = candidate["id"]
        if tombstone_id in intent_candidates:
            raise ConversionError("activation intent names a retired catalog candidate")
        receipt = _tombstone_receipt(queue_query, item, tombstone_id, limit, page_limit)
        if receipt is not None:
            if item is not None and receipt["item"] != item:
                raise ConversionError("catalog tombstone outside requested item")
            retired.setdefault(receipt["item"], []).append((tombstone_id, receipt))

    def check_retirements(item_id, thread):
        for identifier, proof in retired.pop(item_id, ()):
            _validate_retirement(identifier, proof, thread)

    for item_id, receipt in receipts.items():
        thread = _validate_abort(queue_query, schema, receipt, by_item.pop(item_id, None), **presence, **facts)
        check_retirements(item_id, thread)
        yield None, None, {**receipt, "aborted": True}, False
    for candidate in candidates:
        if candidate.get("tombstone"):
            continue
        item_id = candidate["item"]
        group = by_item.pop(item_id, None)
        if group is None:
            thread = project_thread(queue_query, item_id, schema, **facts)
            if thread is not None:
                abort_ids = {activation_abort_id(candidate["id"], row["id"])
                             for row, body in thread["events"] if body["status"] == "open"}
                for abort_id in sorted(abort_ids):
                    abort_fact = _abort_fact(facts.get("message_lookup"), abort_id)
                    if abort_fact is not None and "removed" in abort_fact:
                        raise ConversionError("aborted catalog activation conflicts with the work thread")
            verified = False
        else:
            if (candidate["id"] != group["candidate"] or item_id != group["item"]
                    or candidate["seed_event"] != group["seed_event"]):
                raise ConversionError("activation intent conflicts with the live catalog candidate")
            thread, verified = _activation_thread_metadata(queue_query, item_id, schema, group, **facts)
        check_retirements(item_id, thread)
        yield candidate, thread, group, verified
    for item_id, group in by_item.items():
        thread, verified = _activation_thread_metadata(queue_query, item_id, schema, group, **facts)
        check_retirements(item_id, thread)
        yield None, thread, group, verified
    for item_id in list(retired):
        check_retirements(item_id, project_thread(queue_query, item_id, schema, **facts))


def recover_activation(queue_query: QueueQuery, schema: dict, item: str, *,
                       limit: int = 64, page_limit: int = MAX_PAGES,
                       snapshot_lookup: FactLookup | None = None,
                       message_lookup: FactLookup | None = None,
                       committed_only: bool = False) -> dict | None:
    """Recover exact activation writes or resume cleanup for one serialized item.

    A live abort receipt permits only staged removals, never activation writes.
    Otherwise recover the exact ordered writes or, after verifying the exact work
    event, a missing candidate if needed and the remaining chunk removals.
    With committed_only, refuse aborts and uncommitted plans.
    Return None when neither a live intent nor abort receipt remains.
    """
    _check_id(item, ITEM_ID, "item")
    _check_bounds(limit, page_limit)
    facts = {"snapshot_lookup": snapshot_lookup, "message_lookup": message_lookup}
    receipts = _abort_receipts(queue_query, item, limit, page_limit)
    receipt = receipts.get(item)
    groups = _activation_groups(queue_query, item, limit, page_limit, payload=receipt is None,
                                message_lookup=message_lookup)
    group = groups.get(item)
    candidates = list(_candidates(queue_query, item, limit, page_limit))
    if receipt is not None:
        if committed_only:
            raise ConversionError("activation abort requires separate cleanup")
        return _abort_cleanup(queue_query, schema, receipt, group, candidates, **facts)
    live_candidate = None
    for entry in candidates:
        if entry.get("tombstone"):
            retirement = _tombstone_receipt(queue_query, item, entry["id"], limit, page_limit)
            if retirement is not None:
                if retirement["item"] != item:
                    raise ConversionError("catalog tombstone outside requested item")
                thread = project_thread(queue_query, retirement["item"], schema, **facts)
                _validate_retirement(entry["id"], retirement, thread)
            if group is not None and entry["id"] == group["candidate"]:
                raise ConversionError("activation intent names a retired catalog candidate")
        else:
            live_candidate = entry
    if group is None:
        return None
    if group["missing"]:
        raise ConversionError("incomplete catalog activation intent is missing chunks")
    if group["complete"]:
        chunks, candidate, work = _decode_activation(group, schema)
        _, verified = _activation_thread_full(queue_query, item, schema, (chunks, candidate, work), **facts)
    else:
        thread, verified = _activation_thread_metadata(queue_query, item, schema, group, **facts)
        if not verified:
            raise ConversionError("incomplete catalog activation intent is missing chunks")
        _, generations = _activation_generations(thread["events"])
        candidate = _candidate_write(item, group["seed_event"], generations[-1])
        if candidate["id"] != group["candidate"]:
            raise ConversionError("catalog id does not match the exact work activation")
    if live_candidate is not None and live_candidate != {"id": candidate["id"], **candidate["body"]}:
        raise ConversionError("activation intent conflicts with the live catalog candidate")
    if not verified:
        if committed_only:
            raise ConversionError("activation work has not committed")
        return {"writes": (*chunks, candidate, work), "remove": None}
    return {"writes": (candidate,) if live_candidate is None else (), "remove": _chunk_removals(group)}


def project_catalog(queue_query: QueueQuery, schema: dict, *, item: str | None = None,
                    limit: int = 64, page_limit: int = MAX_PAGES,
                    snapshot_lookup: FactLookup | None = None,
                    message_lookup: FactLookup | None = None,
                    include_tail_event: bool = False, live_only: bool = False) -> dict:
    """List verified candidates and separately report observed activation gaps.

    Missing work or an orphan intent is never active. Corrupt, conflicting and
    unexhausted evidence fails closed; these separate reads perform no writes.
    Each indexed query is consistently paged/bounded, but the separate
    catalog, activation, and exact work-thread observations are not one atomic
    snapshot and can span concurrent changes; evidence can become stale or
    omit a newly completed candidate, so rerun before acting. The result's
    ``item_filter`` distinguishes global discovery from a complete per-item
    view. Global discovery uses only small intent metadata, never chunk
    payloads. Global live_only skips retirement audit, not live closed candidates.
    Optionally include the exact replayed tail ID for each candidate.
    """
    result = {"active": [], "stale": [], "incomplete": []}
    for candidate, thread, group, verified in _catalog_evidence(
            queue_query, schema, item, limit, page_limit, live_only=live_only,
            snapshot_lookup=snapshot_lookup, message_lookup=message_lookup):
        if candidate is None or thread is None or (group is not None and not verified):
            reason = "missing_work"
            if candidate is None:
                if group is None:
                    raise ConversionError("catalog evidence is missing its intent")
                candidate = {"id": group["candidate"], "item": group["item"],
                             "seed_event": group["seed_event"]}
                reason = "abort_cleanup" if group.get("aborted") else "missing_candidate"
            if group is None and not any(
                    candidate["id"] == catalog_id(candidate["item"], candidate["seed_event"], rev)
                    for rev in range(1, MAX_REVISIONS + 1)):
                raise ConversionError("catalog id does not match any activation of the missing work seed")
            recoverable = group is not None and (group.get("aborted") or group["complete"] or verified)
            result["incomplete"].append({**candidate, "reason": reason, "recoverable": recoverable})
            continue
        item_id, seed = candidate["item"], candidate["seed_event"]
        view, events = thread["item"], thread["events"]
        replayed_seed, generations = _activation_generations(events)
        if replayed_seed != seed:
            raise ConversionError("catalog seed does not match the selected work thread")
        status = view["status"]
        if candidate["id"] != catalog_id(item_id, seed, generations[-1]):
            if (status == "done" and view["rev"] < MAX_REVISIONS
                    and candidate["id"] == catalog_id(item_id, seed, view["rev"] + 1)):
                raise ConversionError("incomplete catalog reopen: retry the exact activation writes")
            raise ConversionError("catalog id does not match the work activation")
        entry = {**candidate, "view": view}
        if include_tail_event:
            entry["tail_event"] = events[-1][0]["id"]
        bucket = "active"
        if status in CLOSED:
            tail_row, tail = events[-1]
            inline_completion = (tail["kind"] == "transition"
                                 and tail["rev"] == view["rev"]
                                 and tail["status"] == status
                                 and view.get("kind") == "completion")
            if (not inline_completion
                    and (tail["kind"], tail["rev"], tail["status"])
                    != ("completion", view["rev"], status)):
                raise ConversionError("terminal catalog candidate requires a validated completion")
            entry["completion_event"] = tail_row["id"]
            bucket = "stale"
        result[bucket].append(entry)
    return {**result, "coverage_incomplete": bool(result["incomplete"]),
            "item_filter": item}
