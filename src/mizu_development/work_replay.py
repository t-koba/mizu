"""Replay and validation of the work ledger from recorded queue rows.

Library side of the work view: reading the bounded global work history and
replaying it into item views. No CLI, rendering or discovery policy lives here.
"""
from __future__ import annotations

from bisect import bisect_left
from collections.abc import Callable, Iterable
import datetime as dt
import hashlib
import json
import sys

from mizu.fs import is_digest
from mizu.kernel.queue_query import MAX_CURSOR_CHARS, MAX_ROWS
from mizu_development import work_lineage, work_open_requests, work_records
from mizu_development.work_records import (
    ConversionError, MAX_EVENT_BYTES, MAX_REOPEN_REV, MAX_TEXT,
    MESSAGE_ID, WAIT_RESOLUTION_REASON, bounded, canonical,
    checked_completion_policy, declaration, declared, delivery_field,
    is_item_id, origin_field, queue_scope_digest, reject_constant, scope_field,
    smoke_refs_field, timestamp, validate,
)

from .work_wait_results import validate_resolution_result


QUEUE = "work"

PAGE_LIMIT = 512

MAX_PAGES = 64

KINDS = frozenset({"item", "transition", "wait", "completion"})

TERMINAL = frozenset({"done", "dropped"})  # States that can prove object_resolved.

CONTINUED = "continued"

CLOSED = TERMINAL | {CONTINUED}

FactLookup = Callable[[str], dict | None]

QueueQuery = Callable[[dict], dict]

StateEvents = dict[str, tuple[dict, dict]]

def check_row(row: object, index: int, *, require_author: bool = False) -> dict:
    """Check one kernel row's shape before its body is interpreted."""
    if not isinstance(row, dict):
        raise ConversionError(f"queue row {index} is not an object")
    if row.get("removed", False) is not False or row.get("queue", QUEUE) != QUEUE:
        raise ConversionError(f"queue row {index} is removed or is not a work row")
    if type(row.get("seq")) is not int or row["seq"] < 1:
        raise ConversionError(f"queue row {index} has an invalid sequence")
    identifier = row.get("id")
    if not isinstance(identifier, str) or not MESSAGE_ID.fullmatch(identifier):
        raise ConversionError(f"queue row {index} has an invalid message id")
    if not isinstance(row.get("body"), dict):
        raise ConversionError(f"queue row {index} has a non-object body")
    author = row.get("author")
    if author is not None and (not isinstance(author, str) or not author):
        raise ConversionError(f"queue row {index} has an invalid author")
    if require_author and author is None:
        raise ConversionError(f"queue row {index} has no authenticated author")
    return row

MAX_QUERY_PAGES_PER_BUDGET = PAGE_LIMIT

def _query_row(raw: object, index: int, *, require_queue: bool = False) -> dict:
    """Validate one raw work query row and return its checked kernel row."""
    if not isinstance(raw, dict):
        raise ConversionError("work query row is not an object")
    message = raw.get("message")
    removed = raw.get("removed")
    if removed is not False or message is None:
        raise ConversionError("work query row is removed, null or missing its removal flag")
    if not isinstance(message, dict) or set(message) != {"body", "refs"}:
        raise ConversionError("malformed work query message")
    refs = message["refs"]
    if (not isinstance(refs, list) or any(
            not isinstance(ref, str) or not MESSAGE_ID.fullmatch(ref) for ref in refs)):
        raise ConversionError("malformed work query message refs")
    return check_row({"seq": raw.get("seq"), "id": raw.get("id"),
                      "author": raw.get("author"), "at": raw.get("at"),
                      "queue": raw.get("queue") if require_queue else raw.get("queue", QUEUE),
                      "removed": removed, **message}, index, require_author=True)

def read_global_messages(queue_query: QueueQuery, pages: int = MAX_PAGES) -> list[dict]:
    """Replay the bounded global work history without recording delivery.

    ``pages`` is a positive row budget; its ``pages * 512`` query-page bound
    must fit ``sys.maxsize``. The CLI defaults to 64, and explicit full-history
    requests may be larger; catalog, catalog-summary and global-delivery-audit stay at 1-64.
    Each budget page covers at most 512 work rows and allows at most 512
    ``query_queue`` pages
    of up to 64 rows, so byte-limited responses may be short without shrinking
    the row budget; the request ceiling is derived from its 512-row maximum.
    Rows arrive newest-first from the non-consuming query and are replayed
    oldest-first. Removed, null, malformed or incomplete evidence refuses the
    entire output.
    """
    max_budget = sys.maxsize // MAX_QUERY_PAGES_PER_BUDGET
    if type(pages) is not int or not 1 <= pages <= max_budget:
        raise ConversionError(f"work queue exceeds {pages} pages")
    args = {"queue": QUEUE, "query": {
        "select": ["seq", "queue", "id", "author", "at", "removed", "message"],
        "limit": MAX_ROWS,
    }}
    collected: dict[int, dict] = {}
    query_pages = pages * MAX_QUERY_PAGES_PER_BUDGET
    limit_message = f"work queue exceeds {pages} pages"
    rows = _query_result_rows(
        _query_pages(queue_query, args, query_pages, limit_message=limit_message),
        query_pages, limit_message=limit_message)
    for raw in rows:
        row = _query_row(raw, len(collected))
        if row["seq"] in collected:
            raise ConversionError("duplicate work query sequence")
        collected[row["seq"]] = row
        if len(collected) > pages * PAGE_LIMIT:
            raise ConversionError(f"work queue exceeds {pages} pages")
    return [collected[seq] for seq in sorted(collected)]

def check_transition_scope(current: dict, body: dict, author: str | None = None) -> None:
    """Match descriptive scope rules; scope carries no authority."""
    previous = current.get("scope")
    following = body.get("scope")
    if body["status"] == CONTINUED and previous != following:
        raise ConversionError("continued transition cannot introduce or change scope")
    if current["status"] == "done" and body["status"] == "open" and previous != following:
        raise ConversionError("completion reopen cannot change scope")

DELIVERY_SCHEMA_VERSION = 1

def _parse_delivery(body: dict) -> tuple[bool, dict | None]:
    """Parse the explicit delivery representation on one transition body."""
    has_schema = "delivery_schema" in body
    has_delivery = "delivery" in body
    if not has_schema and not has_delivery:
        return (False, None)
    if not (has_schema and has_delivery):
        raise ConversionError("work delivery representation requires both delivery_schema and delivery")
    if type(body["delivery_schema"]) is not int or body["delivery_schema"] != DELIVERY_SCHEMA_VERSION:
        raise ConversionError("work delivery schema is invalid")
    payload = body["delivery"]
    if not isinstance(payload, str):
        raise ConversionError("work delivery is not a string")
    try:
        value = json.loads(payload, parse_constant=reject_constant)
        encoded = canonical(value).decode("utf-8")
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ConversionError("malformed work delivery: " + bounded(exc)) from exc
    if encoded != payload:
        raise ConversionError("work delivery is not canonical JSON")
    if value is None:
        return (True, None)
    delivery_field(value)
    return (True, value)

def delivery_value(body: dict) -> dict | None:
    """Decode the current delivery projection; only an item seed is unbound."""
    represented, value = _parse_delivery(body)
    if not represented and body.get("kind") != "item":
        raise ConversionError("work state is missing its delivery schema")
    if represented and body.get("kind") == "item":
        raise ConversionError("work item seed carries a delivery schema")
    return value

def _current_delivery(current: dict) -> dict | None:
    """Decode a predecessor's delivery projection; only an item seed is unbound."""
    if "delivery_schema" in current or "delivery" in current:
        return _parse_delivery(current)[1]
    if current.get("kind") == "item":
        return None
    raise ConversionError("work predecessor is missing its delivery schema")

def checked_delivery_binding(current: dict, body: dict, *, snapshot_lookup,
                             is_reopening: bool = False) -> dict | None:
    """Validate the required current delivery projection against its predecessor."""
    body_repr, decoded = _parse_delivery(body)
    if body.get("kind") != "transition" or not body_repr:
        raise ConversionError("work transition is missing its delivery schema")
    current_decoded = _current_delivery(current)
    if decoded is None:
        if current_decoded is not None and not is_reopening:
            raise ConversionError("work delivery cannot be cleared without a completion reopen")
        return None
    if decoded["binding_rev"] > body["rev"]:
        raise ConversionError("work delivery binding revision mismatch")
    binding = decoded != current_decoded
    if binding:
        if not (current.get("status") == "doing" and body["status"] == "doing"):
            raise ConversionError("delivery binding requires doing-to-doing")
        expected_digest = queue_scope_digest(body.get("scope"))
        if decoded["scope_digest"] != expected_digest:
            raise ConversionError("work delivery scope digest mismatch")
        if decoded["binding_rev"] != body["rev"]:
            raise ConversionError("work delivery binding revision mismatch")
    if snapshot_lookup is None:
        raise ConversionError("delivery snapshot fact source is unavailable")
    binding_record = lookup_fact(snapshot_lookup, decoded["snapshot_id"], "delivery")
    if (binding_record.get("id") != decoded["snapshot_id"]
            or binding_record.get("code_digest") != decoded["code_digest"]):
        raise ConversionError("delivery snapshot binding mismatch")
    return decoded

def checked_completion_delivery(current: dict, bundle: dict | None) -> None:
    """Match the exact current completion delivery to its transition."""
    current_repr = "delivery_schema" in current or "delivery" in current
    bundle_has = isinstance(bundle, dict) and (
        "delivery" in bundle or "delivery_schema" in bundle)
    if current.get("status") == "done":
        if not current_repr or not isinstance(bundle, dict) or not {
                "delivery_schema", "delivery"}.issubset(bundle):
            raise ConversionError("completion delivery schema is missing or invalid")
    if not bundle_has:
        return
    if not current_repr:
        raise ConversionError("completion transition is missing its delivery schema")
    if (type(bundle.get("delivery_schema")) is not int
            or bundle["delivery_schema"] != DELIVERY_SCHEMA_VERSION
            or "delivery" not in bundle):
        raise ConversionError("completion delivery schema is missing or invalid")
    if bundle["delivery"] is not None:
        delivery_field(bundle["delivery"])
    _, current_decoded = _parse_delivery(current)
    if bundle["delivery"] != current_decoded:
        raise ConversionError("completion delivery does not match its transition")

def check_transition_effect(current: dict, body: dict, *, replacement_wait: bool = False) -> None:
    """Reject no-op transitions while accounting for separately validated effects."""
    body_repr, body_decoded = _parse_delivery(body)
    if body.get("kind") != "transition" or not body_repr:
        raise ConversionError("work transition is missing its delivery schema")
    current_decoded = _current_delivery(current)
    if body["status"] != current["status"]:
        return
    if replacement_wait:
        return
    if body["status"] == "doing":
        if body_decoded != current_decoded:
            return
        if current.get("wait") and "wait" not in body:
            return
    fields = ("title", "body", "scope", "holder", "smoke_refs", "snapshot",
              "checks", "proof", "proof_bundle")
    defaults = {"smoke_refs": [], "checks": []}
    if any(body.get(name, defaults.get(name)) != current.get(name, defaults.get(name))
           for name in fields):
        return
    raise ConversionError("same-status work transition has no effective state change")

def check_event_scope(current: dict, body: dict, kind: str) -> None:
    """A wait overlay or completion cannot rewrite the transition scope."""
    if "scope" in body and body["scope"] != current.get("scope"):
        raise ConversionError(f"work {kind} changes transition scope")

def check_live_seed(row: dict, body: dict) -> None:
    """Require the live writer's initial state to match source creation."""
    if (row.get("author") == "role:worker"
            and (body["status"] != "open" or body.get("holder") is not None)):
        raise ConversionError("live work seed must start open and unheld")

def check_live_transition(current: dict, row: dict, body: dict,
                          wait_resolution: dict | None = None) -> None:
    """Tie a live holder projection to the source transition's actor rule."""
    author = row.get("author")
    if author != "role:worker":
        return
    if ("smoke_refs" in current and "smoke_refs" not in body
            or wait_resolution is not None and body.get("smoke_refs") != current.get("smoke_refs")):
        raise ConversionError("live transition lost or resolution changed item smoke references")
    if (current["status"] == "open"
            and current.get("holder") not in (None, author)):
        raise ConversionError("live transition does not own held-open work")
    status = body["status"]
    expected = (current.get("holder") if wait_resolution is not None else
                author if status == "doing" else
                (current.get("holder") or author) if status == "blocked" else None)
    if body.get("holder") != expected:
        raise ConversionError("live work transition holder does not match its source transition")

def check_live_wait_holder(current: dict, row: dict, body: dict) -> None:
    """A live wait overlay may describe, but never change, the holder."""
    if (row.get("author") == "role:worker" and "holder" in body
            and body["holder"] != current.get("holder")):
        raise ConversionError("live work wait changes holder state")

def check_immutable_fields(current: dict, body: dict, *, has_description: bool,
                           allow_content_revision: bool = False) -> None:
    """Preserve source fields except on an explicitly allowed live revision."""
    if not allow_content_revision and body["title"] != current["title"]:
        raise ConversionError("work message changes the immutable title")
    if "origin" in body and ("origin" not in current or body["origin"] != current["origin"]):
        raise ConversionError("work message changes the immutable origin")
    if (has_description and not allow_content_revision
            and (("body" in current) != ("body" in body)
                 or body.get("body") != current.get("body"))):
        raise ConversionError("work message changes the immutable description")

def check_origin_field(body: dict) -> None:
    """Validate the canonical queue encoding of one optional source origin.

    The stored origin is null or a 1-512-character nonblank string without
    NUL; legacy JSON-object origins are refused by ``origin_field``.
    """
    if "origin" not in body:
        return
    payload = body["origin"]
    try:
        value = json.loads(payload, parse_constant=reject_constant)
        encoded = canonical(value).decode("utf-8")
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ConversionError("work-item origin is not canonical JSON: " + bounded(exc)) from exc
    if encoded != payload:
        raise ConversionError("work-item origin is not canonical JSON")
    origin_field(value)

def checked_body(row: dict, schema: dict) -> dict:
    """Validate a declared body; the schema owns every value bound."""
    body = row["body"]
    unknown = set(body) - set(schema)
    if unknown:
        raise ConversionError("undeclared work fields: " + ", ".join(sorted(unknown)))
    for name in sorted(body):
        validate(body[name], declared(schema, name), name)
    check_origin_field(body)
    if "scope" in body:
        scope_field(body["scope"])
    if body.get("kind") not in KINDS:
        raise ConversionError("unknown work message kind")
    if "smoke_refs" in body:
        if body["kind"] not in {"item", "transition"}:
            raise ConversionError("work smoke_refs are only valid on item or transition messages")
        smoke_refs_field(body["smoke_refs"], "work message smoke_refs")
    if "delivery_schema" in body or "delivery" in body:
        if body["kind"] != "transition":
            raise ConversionError("work delivery is only valid on transition messages")
    if "wait" in body:
        if body.get("kind") != "transition" or body.get("status") not in {"doing", "blocked"}:
            raise ConversionError("work inline wait is only valid on doing or blocked transitions")
        parsed_wait(body["wait"], schema)
    if not is_item_id(body.get("item")):
        raise ConversionError("malformed work item id")
    if type(body.get("rev")) is not int or body["rev"] < 1:
        raise ConversionError("malformed work message revision")
    if "title" not in body or "status" not in body:
        raise ConversionError("work message lacks title or status")
    if body["status"] == CONTINUED:
        if row.get("author") != "role:worker" or body["kind"] not in {"transition", "completion"}:
            raise ConversionError("continued requires a worker-authored transition and completion")
        if {"proof", "proof_bundle", "completion_policy", "completion_evidence", "completion_rule"} & body.keys():
            raise ConversionError("continued events cannot carry completion proof fields")
    return body

def follows_live_predecessor(row: dict, body: dict, previous: str) -> bool:
    refs = row.get("refs", [])
    # Additional refs are only candidates here; replay proves their bindings.
    return refs == [previous] or (
        work_open_requests.is_request_transition(row, body) and refs[0] == previous
    ) or (
        row.get("author") == "role:worker" and body["kind"] == "transition"
        and body.get("reason") == WAIT_RESOLUTION_REASON and isinstance(refs, list)
        and len(refs) == 2 and refs.count(previous) == 1
    )

def validate_native_events(events: list[tuple[dict, dict]]) -> None:
    """Require ordinary work messages to form one predecessor-linked thread."""
    previous = None
    for row, body in events:
        if body["kind"] == "item":
            if previous is not None:
                raise ConversionError("duplicate work item seed")
            if body["rev"] != 1:
                raise ConversionError("work item seed is not at revision 1")
        else:
            if previous is None:
                raise ConversionError("native work event has no seed")
            if not follows_live_predecessor(row, body, previous):
                raise ConversionError(
                    "native work event refs do not follow the previous event "
                    f"(id {row['id']} at seq {row['seq']})")
        previous = row["id"]

def parsed_wait(payload: object, schema: dict) -> dict:
    """Decode a declared wait body into its bounded object."""
    if not isinstance(payload, str):
        raise ConversionError("work wait body is not a string")
    try:
        wait = json.loads(payload, parse_constant=reject_constant)
        size = len(canonical(wait)) - 1  # canonical framing adds one LF
    except (ValueError, TypeError, RecursionError) as exc:
        raise ConversionError("malformed work wait: " + bounded(exc)) from exc
    if not isinstance(wait, dict):
        raise ConversionError("work wait is not an object")
    if size > declared(schema, "body").get("max", 32768):
        raise ConversionError("work wait exceeds its declared bound")
    if "smoke_refs" in wait:
        smoke_refs_field(wait["smoke_refs"], "work wait smoke_refs")
    return wait

def checked_proof_bundle(body: dict) -> dict | None:
    """Bind the declared proof digest to the exact canonical bundle it carries."""
    has_proof, has_bundle = "proof" in body, "proof_bundle" in body
    if has_proof and not has_bundle:
        raise ConversionError("work proof bundle is missing")
    if has_bundle and not has_proof:
        raise ConversionError("orphan work proof bundle without a proof digest")
    if not has_proof:
        return None
    payload = body["proof_bundle"]
    if not isinstance(payload, str):
        raise ConversionError("work proof bundle is not a string")
    try:
        size = len(payload.encode("utf-8"))
        bundle = json.loads(payload, parse_constant=reject_constant)
        encoded = canonical(bundle)
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ConversionError("malformed work proof bundle: " + bounded(exc)) from exc
    if size > MAX_EVENT_BYTES:
        raise ConversionError("work proof bundle exceeds its byte bound")
    if not isinstance(bundle, dict) or encoded.decode("utf-8") != payload:
        raise ConversionError("work proof bundle is not canonical JSON")
    if hashlib.sha256(encoded).hexdigest() != body["proof"]:
        raise ConversionError("work proof bundle does not match its digest")
    return bundle

def checked_completion_bundle(body: dict, **selection) -> dict | None:
    """Check the recorded format, without re-verifying the underlying result."""
    bundle = checked_proof_bundle(body)
    checked_completion_policy(body["status"], bundle, **selection)
    return bundle

def lookup_fact(lookup: FactLookup | None, key: str, kind: str) -> dict:
    """Read a trusted exact-key fact without exposing source errors."""
    if lookup is None:
        raise ConversionError(f"{kind} resolution fact source is unavailable")
    try:
        fact = lookup(key)
    except Exception:
        raise ConversionError(f"{kind} resolution fact source is unavailable") from None
    if not isinstance(fact, dict):
        raise ConversionError(f"{kind} resolution fact is missing")
    return fact

def checked_instant(value, source: str) -> dt.datetime:
    """Parse one bounded, timezone-aware kernel timestamp or fail closed."""
    try:
        return timestamp(value, source)
    except ConversionError:
        raise ConversionError(f"{source} timestamp is unavailable") from None

def terminal_digest_of(view: dict) -> str:
    """Hash terminal state without queue timestamps, keeping proof digests stable."""
    metadata = {"created_at", "updated_at"}
    return hashlib.sha256(canonical({name: value for name, value in view.items()
                                    if name not in metadata})).hexdigest()

def supersession_evidence(snapshot_lookup, blocked, wait, event):
    """Read the publisher decision and exact receipt, never a caller projection."""
    delivery = delivery_value(blocked)
    if not delivery or blocked["status"] != "blocked" or wait["kind"] != "publication_ci":
        raise ConversionError("publication supersession requires a delivered block")
    try:
        evidence = snapshot_lookup.supersession(blocked, wait, event)
    except Exception:
        raise ConversionError("publication supersession unavailable") from None
    if (not isinstance(evidence, dict) or set(evidence) != {
            "snapshot_id", "code_digest", "publication_id", "receipt_digest", "source_digest"}
            or not all(is_digest(value) for value in evidence.values())
            or evidence["code_digest"] in (wait["code_digest"], delivery["code_digest"])):
        raise ConversionError("publication does not supersede wait and delivery")
    return evidence

def checked_wait_resolution(current: dict, row: dict, body: dict,
                            verify_resolution=None, *, wait_event: dict | None = None) -> dict | None:
    """Verify one wait resolution's exact binding and bounded evidence bundle."""
    has_proof = "proof" in body or "proof_bundle" in body
    marked = body.get("reason") == WAIT_RESOLUTION_REASON
    if not marked:
        return None
    if not has_proof:
        raise ConversionError("wait resolution proof bundle is missing")
    bundle = checked_proof_bundle(body)
    wait = current.get("wait")
    evidence = bundle.get("evidence") if isinstance(bundle, dict) else None
    if (not isinstance(bundle, dict)
            or set(bundle) != {"wait_rev", "wait_digest", "evidence"}
            or type(bundle["wait_rev"]) is not int
            or bundle["wait_rev"] != current["rev"]
            or not isinstance(wait, dict)
            or bundle["wait_digest"] != hashlib.sha256(canonical(wait)).hexdigest()
            or not isinstance(evidence, dict) or not evidence
            or current["status"] != "blocked" or body["status"] != "open"
            or current.get("holder") is None
            or body.get("holder") != current["holder"]
            or body.get("scope") != current.get("scope")):
        raise ConversionError("wait resolution is not bound to the held blocked state")
    if row.get("author") == "role:worker":
        if current.get("holder") != row["author"]:
            raise ConversionError("live wait resolution was not authored by its holder")
        if verify_resolution is None:
            raise ConversionError("live wait resolution verifier is unavailable")
        if wait.get("kind") == "publication_ci" and "source_digest" in evidence:
            if (not wait_event or row.get("refs") != [wait_event["id"]] or "wait" in body
                    or body.get("snapshot") != evidence.get("snapshot_id")
                    or body.get("publication_id") != evidence.get("publication_id")
                    or any(body.get(k) != current.get(k) for k in ("delivery", "smoke_refs"))):
                raise ConversionError("publication supersession binding mismatch")
        verify_resolution(current, bundle, row, wait_event)
    return bundle

def check_wait_result_resolution(wait: dict, bundle: dict, wait_event: dict | None,
                                 resolution_row: dict, *,
                                 message_lookup: FactLookup | None) -> None:
    """Validate one receipt resolution against its exact trusted host result.

    Shared by replay and the live writer: the evidence projection, the
    deterministic ``[wait_event, result]`` refs and the trusted host result
    identity, body binding and availability are all checked. Anything
    missing or mismatched fails closed; caller evidence is never trusted.
    """
    evidence = bundle.get("evidence") if isinstance(bundle, dict) else None
    kind = wait.get("kind") if isinstance(wait, dict) else None
    refs = resolution_row.get("refs", []) if isinstance(resolution_row, dict) else []
    result_id = evidence.get("result_id") if isinstance(evidence, dict) else None
    if (not isinstance(evidence, dict)
            or set(evidence) != {"result_id", "observed_at", "detail"}
            or not isinstance(result_id, str)
            or not MESSAGE_ID.fullmatch(result_id) or wait_event is None
            or not isinstance(wait_event, dict)
            or refs != [wait_event.get("id"), result_id]):
        raise ConversionError(
            "wait-result resolution lacks its matching result reference")
    result = lookup_fact(message_lookup, result_id, "wait-result")
    try:
        validate_resolution_result(result, wait_event,
                                   holder=resolution_row.get("author"),
                                   wait_kind=kind, bundle=bundle,
                                   resolution_at=resolution_row.get("at"))
    except (TypeError, ValueError, RecursionError) as exc:
        raise ConversionError(
            "invalid wait-result resolution: " + bounded(exc)) from exc

def check_open_request(current: dict, row: dict, body: dict, previous: str,
                       message_lookup: FactLookup | None) -> None:
    request_id = row["refs"][1]
    request = lookup_fact(message_lookup, request_id, "open-request")
    expected = work_open_requests.transition_args(request, current, previous)
    if (request.get("id") != request_id or row["id"] != expected["id"]
            or row["refs"] != expected["refs"] or body != expected["body"]):
        raise ConversionError("open request does not bind the exact work transition")
    deliver_at = request.get("deliver_at")
    if deliver_at is not None:
        due = checked_instant(deliver_at, "open request delivery")
        if due > checked_instant(row.get("at"), "open request transition"):
            raise ConversionError("open request was not due at the transition")

def apply_completion(current: dict | None, row: dict, body: dict, **selection) -> dict:
    """Validate and apply a terminal transition or receipt."""
    if current is None:
        raise ConversionError("work completion has no state")
    check_immutable_fields(current, body, has_description=True)
    check_event_scope(current, body, "completion")
    if row.get("author") == "role:worker" and body.get("holder") is not None:
        raise ConversionError("live work completion cannot claim a holder")
    if body["rev"] != current["rev"]:
        raise ConversionError("work completion revision mismatch")
    if body["status"] not in CLOSED:
        raise ConversionError("work completion status is not terminal")
    if current.get("kind") == "completion":
        raise ConversionError("duplicate work completion")
    if current["status"] in CLOSED:
        if body["status"] != current["status"]:
            raise ConversionError("work completion disagrees with terminal state")
        for name in ("title", "body", "scope", "reason", "holder"):
            if name in body and body[name] != current.get(name):
                raise ConversionError("work completion rewrites terminal transition state")
        for name in ("snapshot", "checks"):
            if name in current:
                if name not in body:
                    raise ConversionError("work completion omits terminal transition field")
                if body[name] != current[name]:
                    raise ConversionError("work completion rewrites terminal transition state")
    else:
        retirement_fields = {"holder", "snapshot", "checks", "proof", "proof_bundle"}
        reason = body.get("reason")
        retirement = (
            current["status"] in {"open", "doing", "blocked"}
            and current["rev"] == work_records.MAX_REVISIONS
            and body["status"] == "dropped"
            and isinstance(reason, str) and bool(reason.strip())
            and reason.strip() == reason
            and not retirement_fields.intersection(body)
        )
        if not retirement:
            raise ConversionError("work completion has no terminal state transition")
    proof_bundle = checked_completion_bundle(body, **selection)
    delivery_state = body if body.get("kind") == "transition" else current
    checked_completion_delivery(delivery_state, proof_bundle)
    updated = dict(current)
    updated["kind"] = "completion"
    updated["status"] = body["status"]
    for name in ("title", "body", "scope", "reason"):
        if name in body:
            updated[name] = body[name]
    for name in ("holder", "snapshot", "checks", "proof", "proof_bundle"):
        if name in body:
            updated[name] = body[name]
        else:
            updated.pop(name, None)
    updated.pop("wait", None)
    return updated

def replay_item(events: list[tuple[dict, dict]], schema: dict, *,
                verify_resolution=None, message_lookup: FactLookup | None = None,
                snapshot_lookup: FactLookup | None = None, state_timeline: list | None = None) -> dict:
    """Replay a thread, optionally indexing its state at each event for object proofs."""
    current = None
    blocked_wait_pending = False
    closing_receipt_pending = False
    previous_status = None
    wait_event = None
    blocked_since = None
    doing_since = None
    for index, (row, body) in enumerate(events):
        kind, rev = body["kind"], body["rev"]
        if closing_receipt_pending and kind != "completion":
            raise ConversionError("terminal transition is missing its immediate completion")
        if blocked_wait_pending and kind != "wait":
            raise ConversionError("blocked work state is missing its same-revision wait")
        if kind == "item":
            if current is not None:
                raise ConversionError("duplicate work item seed")
            if rev != 1:
                raise ConversionError("work item seed is not at revision 1")
            check_live_seed(row, body)
            current = dict(body)
            if row.get("author") == "role:worker" and (created_at := row.get("at")) is not None:
                checked_instant(created_at, "work seed created_at")
                current["created_at"] = created_at
            blocked_wait_pending = current["status"] == "blocked"
            blocked_since = row.get("at") if blocked_wait_pending else None
            wait_event = None
        elif kind == "transition":
            if current is None:
                raise ConversionError("work transition has no seed")
            if current["status"] == CONTINUED:
                raise ConversionError("continued work cannot transition again")
            if rev != current["rev"] + 1:
                raise ConversionError("work transition revision gap")
            allow_content_revision = (
                row.get("author") == "role:worker"
                and current["status"] not in CLOSED
                and body["status"] not in CLOSED
            )
            check_immutable_fields(current, body, has_description=True,
                                   allow_content_revision=allow_content_revision)
            check_transition_scope(current, body, row.get("author"))
            if work_open_requests.is_request_transition(row, body):
                if not index:
                    raise ConversionError("open request transition has no preceding work event")
                check_open_request(current, row, body, events[index - 1][0]["id"], message_lookup)
                resolution = None  # The operator's verbatim reason is not a proof marker.
            else:
                resolution = checked_wait_resolution(current, row, body, verify_resolution,
                                                     wait_event=wait_event)
            has_proof = "proof" in body or "proof_bundle" in body
            inline_drop = (resolution is None and body["status"] == "dropped"
                           and row.get("author") == "role:worker")
            inline_completion = (resolution is None and body["status"] in TERMINAL
                                 and (has_proof or inline_drop))
            if has_proof and resolution is None and not inline_completion:
                raise ConversionError("work transition carries completion proof fields")
            previous_status = current["status"]
            reopening = previous_status == "done" and body["status"] == "open"
            if previous_status == "dropped" and body["status"] != "done":
                raise ConversionError("dropped work can only be corrected to done")
            if previous_status == "done" and not reopening:
                raise ConversionError("completed work requires an audited reopen transition")
            if reopening:
                if body.get("holder") is not None or body.get("snapshot") is not None:
                    raise ConversionError("completion reopen retains holder or snapshot state")
                if current["rev"] > MAX_REOPEN_REV:
                    raise ConversionError("completion reopen exceeds revision headroom")
                if (current.get("kind") != "completion"
                        or not isinstance(current.get("proof"), str)
                        or not isinstance(current.get("proof_bundle"), str)):
                    raise ConversionError("completion reopen has no proved prior completion")
                reason = body.get("reason")
                if (not isinstance(reason, str) or not 1 <= len(reason) <= MAX_TEXT
                        or not reason.strip() or "\x00" in reason):
                    raise ConversionError("completion reopen reason is invalid")
                try:
                    reason_digest = hashlib.sha256(canonical(reason)).hexdigest()
                except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
                    raise ConversionError("completion reopen reason cannot be encoded: "
                                          + bounded(exc)) from exc
                if row.get("author") != "role:worker":
                    raise ConversionError("completion reopen requires a live worker author")
                marker = {"challenged_rev": current["rev"],
                          "challenger": "worker", "reason_digest": reason_digest}
            checked_delivery_binding(current, body, snapshot_lookup=snapshot_lookup,
                                       is_reopening=reopening)
            check_live_transition(current, row, body, resolution)
            replacement = dict(body)
            for name in ("origin", "created_at"):
                if name in current:
                    replacement[name] = current[name]
            if reopening:
                replacement["reopen"] = marker
            if resolution is not None:
                for name in ("reason", "proof", "proof_bundle"):
                    replacement.pop(name, None)
                if "source_digest" in resolution["evidence"]:
                    # Retention pins belong to the event, not the reopened work.
                    replacement.pop("snapshot", None)
                    replacement.pop("publication_id", None)
                replacement["wait_resolution"] = resolution
            inline_wait = (parsed_wait(body.get("wait"), schema)
                           if "wait" in body else None)
            next_body = events[index + 1][1] if index + 1 < len(events) else None
            replacement_wait = (inline_wait is not None
                                and inline_wait != current.get("wait"))
            if (not replacement_wait and body["status"] == "blocked"
                    and isinstance(next_body, dict)
                    and next_body.get("kind") == "wait"
                    and next_body.get("item") == body["item"]
                    and next_body.get("rev") == body["rev"]
                    and next_body.get("status") == "blocked"):
                next_wait = parsed_wait(next_body.get("body"), schema)
                replacement_wait = next_wait != current.get("wait")
            check_transition_effect(current, replacement, replacement_wait=replacement_wait)
            current = replacement
            if inline_completion:
                current = apply_completion(current, row, body, previous_status=previous_status)
                blocked_wait_pending = False
                closing_receipt_pending = False
                wait_event = None
            else:
                if inline_wait is not None:
                    check_live_wait_holder(current, row, body)
                    current = {**current, "wait": inline_wait}
                    wait_event = row
                else:
                    wait_event = None
                blocked_wait_pending = current["status"] == "blocked" and inline_wait is None
                closing_receipt_pending = current["status"] in CLOSED
        elif kind == "wait":
            if current is None:
                raise ConversionError("work wait has no state")
            if current["status"] not in {"blocked", "doing"}:
                raise ConversionError("work wait state is neither blocked nor doing")
            if wait_event is not None:
                raise ConversionError("duplicate work wait for revision")
            check_immutable_fields(current, body, has_description=False)
            check_event_scope(current, body, "wait")
            check_live_wait_holder(current, row, body)
            if rev != current["rev"]:
                raise ConversionError("work wait revision mismatch")
            if body["status"] != current["status"]:
                raise ConversionError("work wait disagrees with the current status")
            current = {**current, "wait": parsed_wait(body.get("body"), schema)}
            blocked_wait_pending = False
            wait_event = row
        else:
            current = apply_completion(current, row, body, previous_status=previous_status)
            closing_receipt_pending = False
        # Only an explicit open revision ends the episode: doing and
        # immediate reblocking keep its start, and terminal state retains it.
        if current["status"] == "open":
            blocked_since = None
        elif current["status"] == "blocked":
            blocked_since = blocked_since or row.get("at")
        # The doing episode starts at the first doing event and survives
        # doing-to-doing (a delivery binding); any other status ends it.
        doing_since = (doing_since or row.get("at")) if current["status"] == "doing" else None
        if row.get("at") is not None:
            # The queue row is the only timestamp authority; bodies cannot
            # carry it, so the view takes the latest applied event's time.
            current = {**current, "updated_at": row["at"]}
        if state_timeline is not None:
            # A provisional transition cannot prove closure before its receipt.
            status = current["status"]
            digest = terminal_digest_of(current) if status in TERMINAL and current["kind"] == "completion" else None
            state_timeline.append((row["seq"], rev, status, digest))

    if blocked_wait_pending:
        raise ConversionError("blocked work state is missing its same-revision wait")
    if closing_receipt_pending:
        raise ConversionError("terminal transition is missing its immediate completion")
    if current is None:
        raise ConversionError("work candidate has no state")
    if blocked_since is not None:
        current = {**current, "blocked_since": blocked_since}
    if doing_since is not None:
        current = {**current, "doing_since": doing_since}
    return current

def project(messages, schema=None, *, snapshot_lookup: FactLookup | None = None,
            message_lookup: FactLookup | None = None,
            queue_query: QueueQuery | None = None) -> list[dict]:
    """Replay work history with optional trusted exact-id lookups.

    The snapshot lookup returns a retained binding (``id``, ``code_digest``);
    the message lookup returns an authenticated, readable queue message envelope
    including its kernel ``at`` and optional ``deliver_at`` timestamps. For an
    operator open request, an authenticated work event ref proves prior
    existence; an explicit ``deliver_at`` is checked against the work event's
    ``at``. Request timestamps do not prove commit order. Both lookups
    return None or raise when they cannot establish the fact. These inputs
    must come from trusted storage or results, not from the worker's proof.
    Object evidence requires the target's complete work thread in ``messages``:
    the exact ``rev``/``state``/``digest`` terminal projection that is the
    target's last validated state before the resolution sequence, proven
    complete before that sequence by a fully replayed target history. A prior
    terminal later reopened before the resolution does not prove it; an
    immutable terminal proof stays valid when the target reopens only after
    the resolution. Incomplete, active or missing targets do not.
    Validation uses bounded per-item state timelines and never rescans
    history per claim. Continued transitions
    additionally need indexed outgoing evidence from ``queue_query`` with both
    endpoints in ``messages``.
    """
    views, events, _ = _replay(messages, declaration() if schema is None else schema,
                               snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
    _require_continuations(events, queue_query, lambda _, event: events.get(event))
    return views

def _replay(messages, schema: dict, *, snapshot_lookup: FactLookup | None,
            message_lookup: FactLookup | None) -> tuple[list[dict], StateEvents, dict]:
    """Validate the lifecycle first, then let the reader prove continuation edges."""
    seen: set[str] = set()
    live_events: dict[str, list[tuple[dict, dict]]] = {}
    for index, raw in enumerate(messages):
        row = check_row(raw, index)
        message_id = row["id"]
        if message_id in seen:
            raise ConversionError("duplicate work message id")
        seen.add(message_id)
        body = checked_body(row, schema)
        # Only pure replay callers may omit the authenticated author.
        if row.get("author") not in (None, "role:worker"):
            raise ConversionError("work message author does not match its live writer policy")
        live_events.setdefault(body["item"], []).append((row, body))
    # Validate claims after all their targets have replayed.
    object_claims: list[tuple[int, dict]] = []

    def verify_resolution(current, bundle, resolution_row, wait_event):
        wait = current["wait"]
        evidence = bundle["evidence"]
        kind = wait.get("kind")
        refs = resolution_row.get("refs", [])
        if kind == "publication_ci" and "source_digest" in evidence:
            if evidence != supersession_evidence(snapshot_lookup, wait_event["body"], wait, wait_event["id"]):
                raise ConversionError("publication supersession proof mismatch")
            return
        if kind in ("ci", "publication_ci", "proposal_merged"):
            check_wait_result_resolution(wait, bundle, wait_event, resolution_row,
                                         message_lookup=message_lookup)
            return
        if len(refs) != 1:
            raise ConversionError("only a wait-result resolution may carry a second ref")
        if kind == "code_change":
            baseline = wait.get("digest")
            if (set(evidence) != {"snapshot_id", "code_digest"}
                    or not all(is_digest(value) for value in evidence.values())
                    or not is_digest(baseline) or evidence["code_digest"] == baseline):
                raise ConversionError("code-change resolution does not identify changed code")
            snapshot_id = evidence["snapshot_id"]
            binding = lookup_fact(snapshot_lookup, snapshot_id, "code-change")
            if binding.get("id") != snapshot_id or binding.get("code_digest") != evidence["code_digest"]:
                raise ConversionError("code-change resolution snapshot binding mismatch")
        elif kind == "object_resolved":
            target = evidence.get("event")
            if (set(evidence) != {"event", "digest", "rev", "state"}
                    or not is_item_id(target)
                    or wait.get("subject") != {"type": "work_item", "id": target}
                    or not is_digest(evidence["digest"])
                    or type(evidence["rev"]) is not int
                    or not 1 <= evidence["rev"] <= work_records.MAX_REVISIONS
                    or evidence["state"] not in ("done", "dropped")):
                raise ConversionError("object resolution lacks its matching terminal reference")
            object_claims.append((resolution_row["seq"], evidence))
        else:
            raise ConversionError("unsupported live wait resolution kind")

    states: dict[str, dict] = {}
    state_events: StateEvents = {}
    timeline_index: dict[str, list] = {}
    for item, events in live_events.items():
        events.sort(key=lambda event: event[0]["seq"])
        validate_native_events(events)
        timeline_index[item] = []
        states[item] = replay_item(events, schema, verify_resolution=verify_resolution,
                                   message_lookup=message_lookup, snapshot_lookup=snapshot_lookup,
                                   state_timeline=timeline_index[item])
        state_events.update((row["id"], (row, body)) for row, body in events if body["kind"] != "wait")

    # Only the last state before the resolution can prove the claim. A later
    # reopen does not invalidate that immutable proof.
    for seq, evidence in object_claims:
        target = evidence["event"]
        key = (evidence["rev"], evidence["state"], evidence["digest"])
        timeline = timeline_index.get(target, [])
        previous = bisect_left(timeline, (seq,)) - 1
        if previous < 0 or timeline[previous][1:] != key:
            raise ConversionError("object resolution lacks matching earlier terminal work evidence")
    return [states[item] for item in sorted(states)], state_events, live_events

def _check_page_continuation(page: dict, label: str, *,
                             seen: set | None = None) -> str | None:
    """Validate one kernel page continuation and return it."""
    nxt = page["next"]
    if nxt is None:
        if page.get("pending") is not False or page.get("more") is not False:
            raise ConversionError(f"{label} page is not exhausted")
    elif (not isinstance(nxt, str) or not 1 <= len(nxt) <= MAX_CURSOR_CHARS
          or not nxt.strip() or (seen is not None and nxt in seen)
          or page.get("pending") is not True or page.get("more") is not None):
        raise ConversionError(f"invalid {label} continuation")
    return nxt

def _query_pages(queue_query: QueueQuery, args: dict, page_limit: int = MAX_PAGES, *,
                 limit_message: str | None = None) -> Iterable[tuple[str | None, dict]]:
    if type(page_limit) is not int or not 1 <= page_limit <= sys.maxsize:
        raise ConversionError("invalid work query page limit")
    cursor = None
    for _ in range(page_limit):
        page = queue_query(args if cursor is None else {**args, "cursor": cursor})
        yield cursor, page
        cursor = page["next"]  # The consumer validates the page before advancing.
        if cursor is None:
            return
    raise ConversionError(limit_message or f"work query exceeds {page_limit} pages")

def _query_result_rows(pages: Iterable[tuple[str | None, dict]],
                       page_limit: int = MAX_PAGES, *,
                       limit_message: str | None = None) -> Iterable[object]:
    """Yield rows only through a bounded, coherent cursor chain."""
    if type(page_limit) is not int or not 1 <= page_limit <= sys.maxsize:
        raise ConversionError("invalid work query page limit")
    expected = view_at = None
    used_cursors = set()
    for page_number, (cursor, page) in enumerate(pages, 1):
        if page_number > page_limit:
            raise ConversionError(limit_message or f"work query exceeds {page_limit} pages")
        if cursor != expected or cursor in used_cursors:
            raise ConversionError("broken work query cursor chain")
        used_cursors.add(cursor)
        if (not isinstance(page, dict) or not isinstance(page.get("rows"), list)
                or len(page["rows"]) > MAX_ROWS or "next" not in page or "more" not in page):
            raise ConversionError("malformed work query page")
        stamp = page.get("view_at")
        timestamp(stamp, "work query view_at")
        if view_at is not None and stamp != view_at:
            raise ConversionError("inconsistent work query view_at")
        view_at = stamp
        expected = _check_page_continuation(page, "work query", seen=used_cursors)

        yield from page["rows"]

    if view_at is None or expected is not None:
        raise ConversionError("work query history is incomplete")

def _validate_lineage_edges(edges, lookup_event, *, source_item=None, source_event=None):
    for edge in edges:
        if source_item is not None and edge["source_item"] != source_item:
            raise ConversionError("lineage source item does not match the continued item")
        if source_event is not None and edge["source_event"] != source_event:
            raise ConversionError("lineage source event does not match the continued event")
        for end in ("source", "target"):
            endpoint, event, rev = (edge[f"{end}_{field}"] for field in ("item", "event", "rev"))
            match = lookup_event(endpoint, event)
            if match is None:
                raise ConversionError(f"lineage {end} event has no validated work state")
            row, body = match
            if (row["id"] != event or body["item"] != endpoint or body["rev"] != rev
                    or row.get("author") != "role:worker"):
                raise ConversionError(f"lineage {end} event does not match its authenticated work state")
            if end == "source" and (row["author"], body["kind"], body["status"]) != (
                    "role:worker", "transition", CONTINUED):
                raise ConversionError("lineage source event is not a worker continued transition")

def _lineage_source_event(queue_query, lookup_event, item, event) -> dict:
    """Prove a continuation using the source-event index, not sibling scans."""
    try:
        page = work_lineage.project_source_event(queue_query, event)
    except ValueError as exc:
        raise ConversionError(str(exc)) from exc
    _validate_lineage_edges(page["edges"], lookup_event,
                            source_item=item, source_event=event)
    return page

def _require_continuations(events: StateEvents, queue_query: QueueQuery | None, lookup_event,
                          *, witnessed=()) -> None:
    """Prove each exact continuation through its indexed source-event edge."""
    for event, (_, body) in events.items():
        if body["status"] != CONTINUED or body["kind"] != "transition" or event in witnessed:
            continue
        if queue_query is None:
            raise ConversionError("continued work requires a lineage query")
        page = _lineage_source_event(queue_query, lookup_event, body["item"], event)
        if not page["edges"]:
            raise ConversionError("continued work has no outgoing edge for its transition")
