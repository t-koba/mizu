"""Project receipt-backed observations to the native work-wait result queue."""
from __future__ import annotations

from bisect import insort
import contextlib
import datetime as dt
import stat
from collections.abc import Callable, Mapping
from functools import partial

from mizu_development import lifecycle, work_records
from mizu_development.work_records import DIGEST as _DIGEST, ITEM_ID as _ITEM, MESSAGE_ID as _ID
from mizu_development import vcs
from mizu_development import vcs_responses
from mizu_development import ci_waits, proposal_waits
from mizu.shared_records import complete_selected, validate_selected
from mizu.errors import Denied, LimitExceeded, MizuError
from .work_rows import timestamp_order

from mizu.fs import ID, canonical, digest, identifier, loads_finite, lock, mkdir, now, shared_lock, touch_directory
from mizu.kernel import QueueStore
from mizu.kernel.queue_query import MAX_CURSOR_CHARS
from mizu.kernel.queues import INTEGER_LIMIT
from mizu.message_acks import Source
from mizu_development.publication import KEY_INDEX_DIR, KEY_INDEX_FILE, Publication
from .vcs import SHA

QUEUE = "work_wait_results"
ACK_QUEUE = "work_wait_result_acks"
MAX_DETAIL = 131072
_RESULT_KINDS = {"ci": ("ci", "ci_cancelled"),
                 "publication_ci": ("publication_recorded", "publication_outcome", "ci"),
                 "proposal_merged": ("proposal_merged",)}
_PAGE_SIZE = 16
_MAX_PAGES = 16
_QUERY_FIELDS = frozenset({"seq", "queue", "id", "author", "removed", "message"})
_ACK_QUERY_FIELDS = _QUERY_FIELDS | {"at", "deliver_at"}
_RESULT_TYPES = {
    "kind": "string", "work_item": "string", "wait_event": "id",
    "wait_rev": "integer", "holder": "principal", "wait_digest": "digest",
    "source_digest": "digest", "observed_at": "instant", "detail": "string",
}
_ACK_FIELDS = {"source_queue", "source_id", "source_digest", "source_refs_digest", "ack_token", "principal"}
_MESSAGE_FIELDS = {"queue", "seq", "id", "author", "at", "deliver_at", "refs", "body"}


def _role(principal):
    if not isinstance(principal, str) or not principal.startswith("role:") or not ID.fullmatch(principal[5:]):
        raise ValueError("wait result requires an exact holder principal")
    return principal[5:]


def queue_role(queues):
    """One durable result stream has one recipient; all others use direct delivery."""
    from .work_history import HISTORY_QUEUE
    queue = queues.get(QUEUE) if HISTORY_QUEUE in queues else None
    if queue is None:
        return None
    if len(queue.wake) != 1:
        raise ValueError("wait results require one wake role")
    return _role(queue.wake[0])


def validate_queues(queues, roles):
    """Require a complete route whenever the deployment can register waits."""
    from mizu.errors import ConfigError
    from mizu.kernel.queues import allows

    from .progress import manages_work
    if QUEUE not in queues and ACK_QUEUE not in queues and not any(map(manages_work, roles.values())):
        return
    results, acks = queues.get(QUEUE), queues.get(ACK_QUEUE)
    try:
        role = queue_role(queues)
    except ValueError as exc:
        raise ConfigError(f"work_wait_results: {exc}") from exc
    if (not results or not acks or results.ack_queue != ACK_QUEUE or not results.until_ack
            or role not in roles or {p for p in results.read if p.startswith("role:")} != set(results.wake)
            or any(q.write != ("host",) or q.generic_write or q.replace or not q.removal_binding
                   or q.retain_days or q.retain_last is not None or not allows(q.remove, "host")
                   for q in (results, acks))
            or "wait_event" not in results.query_live_indexes or "source_id" not in acks.query_indexes):
        raise ConfigError("work_tools require immutable, until-ack work_wait_results and its host acknowledgement queue")
    if not acks.fields or acks.fields["source_queue"].values != (QUEUE,):
        raise ConfigError("work_wait_result_acks must bind only work_wait_results")
    fields = results.fields
    if {name: field.type for name, field in fields.items() if field.required} != _RESULT_TYPES:
        raise ConfigError("work_wait_results schema does not match the receipt-backed result contract")
    kinds = {kind for group in _RESULT_KINDS.values() for kind in group}
    if (set(fields["kind"].values) != kinds or fields["work_item"].values or fields["detail"].values
            or fields["detail"].max is None or fields["detail"].max < MAX_DETAIL):
        raise ConfigError("work_wait_results kind or detail bounds do not match the result contract")
    try:
        fields["kind"].validate(max(kinds, key=len))
        fields["work_item"].validate("wi_" + "0" * 32)
        fields["wait_rev"].validate(1)
        fields["wait_rev"].validate(work_records.MAX_REVISIONS)
    except Denied as exc:
        raise ConfigError(f"work_wait_results cannot represent a producer value: {exc}") from exc


def watch_path(root, queues, role):
    """Queue recipients watch messages instead of direct source observations."""
    from .progress import manages_work
    if manages_work(role) and role.name != queue_role(queues):
        return root / "waits"
    return None


def hint(root):
    """Best-effort platform hint after a durable write, never admission evidence."""
    from .work_history import _directory
    with contextlib.suppress(OSError, NotImplementedError, Denied):
        directory = root / "waits"
        _directory(directory)
        mkdir(directory)
        touch_directory(directory)


SHARED = {"ci": ci_waits, "proposal": proposal_waits}
_WAIT_FAMILY = {**dict.fromkeys(ci_waits.KINDS, "ci"), proposal_waits.KIND: "proposal"}


def direct_pages(store, role, families, *, limit, freeze, probe=False):
    """Select one bounded oldest-first page per source from one holder scan.

    Only dispatch may advance the wait index or persist envelopes. Probe
    failures are local to the affected waiter, not to the history scan.
    """
    identifier(role)
    if type(limit) is not int or not 1 <= limit <= 100:
        raise Denied("Invalid wait delivery limit")
    kinds = tuple(k for k, family in _WAIT_FAMILY.items() if family in families)
    stores = {family: SHARED[family].shared_store(store) for family in families}
    selected = {family: [] for family in families}
    with (lock if freeze else shared_lock)(store.root / "locks" / "records.lock"):
        keys = ci_waits._receipt_keys(store) if "ci" in families else None
        items = store.receipt_wait_items(wait_kinds=kinds, holder=role) if freeze else None
        if items is None:
            items = store.current_items(statuses=lifecycle.HOLDING, holder=role, wait_kinds=kinds)
        for item in items:
            family = _WAIT_FAMILY.get((item.get("wait") or {}).get("kind"))
            if family not in stores or item["holder"] != role or item["status"] not in lifecycle.HOLDING:
                continue
            try:
                if family == "ci":
                    candidates = ci_waits.delivery_candidates(store, item, sync=freeze, receipt_keys=keys)
                else:
                    candidates = (proposal_waits.evidence(store, item),)
                for position, observed in enumerate(candidates):
                    if observed is None:
                        continue
                    envelope, computed = observed
                    # Both routes proved the exact retained source under this lock.
                    if computed is not None and stores[family]._receipt_matches(role, envelope["id"], computed):
                        continue
                    # Source order keeps a publication notice ahead of its result.
                    order = timestamp_order(item["updated_at"]), item["id"], position
                    page = selected[family]
                    insort(page, (order, envelope), key=lambda row: row[0])
                    if len(page) > limit:
                        page.pop()
            except (Denied, LimitExceeded, OSError, ValueError):
                if family == "proposal" and not probe:
                    raise  # The envelope itself is the only merge evidence.
        pages = {}
        for family, shared in stores.items():
            writer = SHARED[family].WRITER if freeze else None
            pages[family] = shared.delivery_page(role, [row[1] for row in selected[family]], writer=writer)
        return pages


def shared_events(project, role, *, limit):
    store = project.work_items
    if role == queue_role(store.queues):
        return []
    pages = direct_pages(store, role, SHARED, limit=limit, freeze=False, probe=True)
    return [event for page, _ in pages.values() for event in page]


def freeze_shared(project, role, *, limit):
    store = project.work_items
    if role == queue_role(store.queues):
        return [], {}
    pages = direct_pages(store, role, SHARED, limit=limit, freeze=True)
    return ([event for page, _ in pages.values() for event in page],
            {family: entries for family, (_, entries) in pages.items() if entries})


def validate_selection(context, family, tokens):
    shared = SHARED[family].shared_store(context.project.work_items)
    validate_selected(context, shared, context.wait_manifests.get(family, ()), tokens, family)


def complete(context, family, finished):
    shared = SHARED[family].shared_store(context.project.work_items)
    return complete_selected(context, finished, shared, context.wait_manifests.get(family, ()), family)


def _wait_binding(event: object, holder: str) -> tuple[dict, dict]:
    if (not isinstance(event, dict) or event.get("queue") != "work_history"
            or event.get("removed", False) is not False):
        raise ValueError("result requires an exact work wait event")
    from .work_history import history_id

    record = event.get("record")
    body = event.get("body")
    if (set(event) != _MESSAGE_FIELDS | {"record"} or event.get("author") != "host"
            or not isinstance(body, dict) or not isinstance(record, dict)):
        raise ValueError("result requires an exact host work-history event")
    _timestamp(event.get("at"))
    if event.get("deliver_at") is not None:
        raise ValueError("work-history wait event cannot be delayed")
    item, ordinal = body.get("item"), body.get("ordinal")
    rev = record.get("rev")
    wait = record.get("wait")
    if (not isinstance(item, str) or not _ITEM.fullmatch(item)
            or type(ordinal) is not int or not 1 <= ordinal <= work_records.MAX_REVISIONS
            or event.get("id") != history_id(item, ordinal)
            or record.get("id") != item or rev != ordinal
            or type(rev) is not int or record.get("status") not in ("blocked", "doing")
            or record.get("holder") != _role(holder)
            or not isinstance(wait, dict) or wait.get("kind") not in _RESULT_KINDS):
        raise ValueError("invalid native work-history wait binding")
    return ({"work_item": item, "wait_event": event["id"], "wait_rev": rev,
             "holder": holder, "wait_digest": digest(canonical(wait))}, wait)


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
    if not isinstance(body, dict) or set(body) != _RESULT_TYPES.keys():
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


def _ack_expected(candidate: object) -> dict:
    """Derive the exact acknowledgement body from one live result candidate."""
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
    source = Source(QUEUE, candidate["id"], body_digest, refs_digest, ACK_QUEUE)
    holder = candidate["body"].get("holder")
    return source.body(holder, source.token(_role(holder)))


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
    ``mizu.message_acks.Source(..., ACK_QUEUE).token(role)``, row id equal
    to ``token[:32]`` and the bound holder principal. More than one live row
    for the same candidate is refused. This performs no deliveries, writes,
    removals or acknowledgements; ``None`` is only the absence of a live
    receipt in this view, never proof of historical non-acknowledgement.
    No partial result is returned.
    """
    expected = _ack_expected(candidate)
    candidate_id = candidate["id"]
    rows = _query_indexed_rows(
        queue_query, ACK_QUEUE, "body.source_id", candidate_id, _ACK_QUERY_FIELDS,
        "wait result acknowledgement")
    ack_rows = []
    for row in rows:
        message = row["message"]
        if row["removed"] is not False:
            raise ValueError("removed wait result acknowledgement query row")
        _timestamp(row["at"])
        if (row["author"] != "host" or row["deliver_at"] is not None
                or row["id"] != expected["ack_token"][:32]
                or message != {"body": expected, "refs": [candidate_id]}):
            raise ValueError("wait result acknowledgement does not match the exact result")
        ack_rows.append({"queue": ACK_QUEUE, "seq": row["seq"], "id": row["id"],
                         "author": row["author"], "at": row["at"], **message})
    if len(ack_rows) > 1:
        raise ValueError("duplicate live wait result acknowledgement")
    return ack_rows[0] if ack_rows else None


def read_current_results(queue_query: Callable[[dict], dict], message_read: Callable[[str], dict | None],
                         wait_event: dict, *, holder: str) -> list[tuple[dict, dict]]:
    """Return (delivered message with original ack_token, decoded detail) pairs.

    Use authorized readers and the exact current wait and holder established
    by complete work_history replay. The result index cannot establish currency.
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
                          digest(canonical(delivery["refs"])), ACK_QUEUE).token(_role(holder))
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
    if result["id"] != evidence["result_id"] and wait_kind == "publication_ci":
        outcome = build_result("publication_outcome", wait_event, holder=holder,
                               observed_at=evidence["observed_at"], detail=evidence["detail"])
        if outcome["id"] == evidence["result_id"]:
            result = outcome
    if result["id"] != evidence["result_id"]:
        raise ValueError("deterministic id does not match the terminal wait result")
    body = result["body"]
    if body["wait_rev"] != bundle["wait_rev"] or body["wait_digest"] != bundle["wait_digest"]:
        raise ValueError("proof does not bind the exact work wait event")
    if result["id"] != evidence["result_id"] or row.get("id") != result["id"]:
        raise ValueError("deterministic id does not match the terminal wait result")
    deliver_at = _check_source_binding(row, digest(canonical(body)), digest(canonical(result["refs"])))
    resolution_instant = _timestamp(resolution_at)
    if deliver_at is not None and _timestamp(deliver_at) >= resolution_instant:
        raise ValueError("wait result was not available by the resolution event time")


def _source(observation: dict, binding: dict, wait: dict) -> dict:
    payload = observation
    subject = {"work_item": binding["work_item"], "rev": binding["wait_rev"], "holder": _role(binding["holder"])}
    kind = payload["kind"]
    proposal = kind == "proposal_merged"
    trust = {"publication_recorded": "publication-record",
             "publication_outcome": "host-record"}.get(kind, "external-untrusted")
    if (type(payload.get("rev")) is not int or any(payload.get(k) != v for k, v in subject.items())
            or payload.get("trust") != trust):
        raise ValueError("observation differs from work wait subject or source trust")
    if kind == "ci_cancelled":
        item = {"id": subject["work_item"], "rev": subject["rev"], "holder": subject["holder"], "wait": wait}
        rows = vcs_responses.parse_status_checks({"checks": payload.get("checks")})
        if len(rows) != 1 or ci_waits.cancellation_notice(item, rows[0]) != payload:
            raise ValueError("cancellation notice does not bind an exact cancelled check")
        return payload
    wait_digest = binding["wait_digest"]
    # Proposal delivery binds the entire wait rather than sending its digest.
    if payload.get("wait_digest", wait_digest if proposal else None) != wait_digest:
        raise ValueError("observation does not bind the canonical work wait")
    if proposal and (payload.get("state") != "merged" or "observed_at" in payload
                     or canonical(payload.get("wait")) != canonical(wait)):
        raise ValueError("proposal merge does not bind the complete work wait")
    if kind == "publication_outcome" and (
            wait.get("kind") != "publication_ci"
            or any(payload.get(key) != wait.get(key) for key in ("snapshot_id", "code_digest"))
            or not isinstance(payload.get("source_record"), str)
            or not _DIGEST.fullmatch(payload["source_record"].rsplit("/", 1)[-1])
            or not isinstance(payload.get("source_digest"), str)
            or not _DIGEST.fullmatch(payload["source_digest"])
            or not isinstance(payload.get("outcome"), dict)):
        raise ValueError("publisher outcome does not bind its exact publication wait")

    ci_kinds = {"ci", "publication_recorded", "publication_outcome"}
    if kind in ci_kinds:
        ci_waits._validate_record(subject, payload)
        if kind == "ci" and (not isinstance(payload.get("evidence_digest"), str)
                              or not _DIGEST.fullmatch(payload["evidence_digest"])):
            raise ValueError("CI result has no validated source evidence digest")
        return payload
    if kind == "proposal_merged":
        proposal_waits._validate(subject, payload)
        return payload
    raise ValueError("unsupported direct wait observation")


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
    if kind == "publication_outcome":
        if wait.get("kind") != "publication_ci" or any(
                payload.get(key) != wait.get(key) for key in ("snapshot_id", "code_digest")):
            raise ValueError("publisher outcome differs from its exact publication wait")
        return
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
        head, base = (vcs_responses._check_endpoint(wait.get(key)) for key in ("head", "base"))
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

    ci_waits._check_names(wait.get("checks"))
    # Terminal observations come only from ci_waits._evidence, which binds
    # the checks, request ledger and conclusion to this exact wait digest.
    # Rejudging from check rows alone would lose failed workflow outcomes.
    if kind == "publication_recorded" and {"checks", "conclusion", "snapshot_relation"} & payload.keys():
        raise ValueError("publication notice cannot report CI results")


def _verify_observation(wait_event: dict, observation: dict, holder: str,
                        receipt_lookup: Callable) -> tuple[dict, dict]:
    binding, wait = _wait_binding(wait_event, holder)
    kind = observation.get("kind") if isinstance(observation, dict) else None
    if kind not in _RESULT_KINDS[wait["kind"]]:
        raise ValueError("observation kind does not match the work wait kind")
    result = _result_args({"kind": kind, **binding}, observation)
    payload = _source(observation, binding, wait)
    _verify_receipt(payload, wait, receipt_lookup)
    if kind not in ("proposal_merged", "ci_cancelled"):
        _timestamp(payload.get("observed_at"))
    return result, payload


def _verify_stored_result(row: dict, result: dict, payload: dict, wait_event: dict,
                          holder: str) -> dict:
    """Verify a live result or its exact post-ack tombstone."""
    kind = result["body"]["kind"]
    if "removed" in row:
        binding = _tombstone(row)
        expected = {"author": "host", "refs_digest": digest(canonical(result["refs"])),
                    "deliver_at": None}
        if "observed_at" in payload:
            result["body"]["observed_at"] = payload["observed_at"]
            expected["body_digest"] = digest(canonical(result["body"]))
        if any(binding[key] != value for key, value in expected.items()):
            raise ValueError("removed result tombstone differs from the exact wait binding")
        return row
    _host_message(row)
    validate_result(row, wait_event, holder=holder)
    if (row["deliver_at"] is not None or row["body"]["kind"] != kind
            or row["body"]["detail"] != result["body"]["detail"]):
        raise ValueError("stored result differs from the exact observation")
    return row


def _append_observation(store: QueueStore, wait_event: dict, observation: dict, *, holder: str,
                        receipt_lookup: Callable[[str], Mapping],
                        clock: Callable[[], str]) -> tuple[dict, bool]:
    """Return the verified result and whether this call appended it."""
    result, payload = _verify_observation(wait_event, observation, holder, receipt_lookup)
    kind = result["body"]["kind"]
    identifier = result["id"]
    row = _read_exact(store, QUEUE, identifier, missing_ok=True)
    appended = False
    if row is None:
        stamp = payload["observed_at"] if "observed_at" in payload else clock()
        _timestamp(stamp)
        result["body"]["observed_at"] = stamp
        try:
            store.append(QUEUE, actor="host", **result)
        except (MizuError, OSError):
            row = _read_exact(store, QUEUE, identifier, missing_ok=True)
            if row is None:
                raise
        else:
            appended = True
            # The append may return an operation receipt if removal won the race.
            row = _read_exact(store, QUEUE, identifier)
    return _verify_stored_result(row, result, payload, wait_event, holder), appended


def has_durable_result(project, item: dict, observation: dict) -> bool:
    """Return whether the exact current queue observation already has a result.

    Used by proposal polling before it rewrites queue-only source evidence.
    Both live results and retained acknowledgement tombstones prove durability;
    a conflicting result fails closed instead of suppressing the source.
    """
    if not isinstance(observation, dict) or observation.get("kind") != "proposal_merged":
        raise ValueError("durable proposal result requires its exact merge observation")
    role = queue_role(project.kernel_queues.queues)
    if not role or item.get("holder") != role:
        raise ValueError("wait is not routed to the result queue")
    holder = f"role:{role}"
    event = _native_history_event(project, item["id"], item)
    result = _result_args(_binding("proposal_merged", event, holder), observation)
    row = _read_exact(project.kernel_queues, QUEUE, result["id"], missing_ok=True)
    if row is None:
        return False
    _verify_stored_result(row, result, observation, event, holder)
    return True


def _native_history_event(project, item_id: str, record: dict) -> dict:
    """Bind an expanded, validated work-history revision to its stored queue row."""
    from .work_history import history_id

    revision = record.get("rev")
    if type(revision) is not int or not 1 <= revision <= work_records.MAX_REVISIONS:
        raise ValueError("invalid native work-history revision")
    identifier = history_id(item_id, revision)
    row = project.kernel_queues.message(identifier, "host")
    if (row.get("queue") != "work_history" or row.get("id") != identifier
            or row.get("author") != "host" or row.get("removed", False) is not False
            or not isinstance(row.get("body"), dict)
            or row["body"].get("item") != item_id or row["body"].get("ordinal") != revision):
        raise ValueError("native work-history message differs from its validated revision")
    return {**row, "record": record}


def _append_current_observations(project, item: dict, observations: tuple[dict, ...], *,
                                receipt_lookup: Callable[[str], Mapping],
                                clock: Callable[[], str], limit: int,
                                on_error: Callable[[], None] | None) -> list[dict]:
    """Append pre-read observations only while their exact native wait is current."""
    from mizu.fs import record_lock

    work_store = project.work_items
    role = queue_role(project.kernel_queues.queues)
    holder = f"role:{role}"
    item_id, revision = item.get("id"), item.get("rev")
    if not isinstance(item_id, str) or not _ITEM.fullmatch(item_id):
        raise ValueError("wait result has no exact work-item id")
    if type(revision) is not int or not 1 <= revision <= work_records.MAX_REVISIONS:
        raise ValueError("wait result has no exact work revision")
    rows = []
    with record_lock(project.root):
        with work_store.committing([item_id]):
            records = list(work_store.history(item_id))
            matches = [record for record in records if record.get("rev") == revision]
            if len(matches) != 1:
                raise ValueError("wait revision is not present in validated work history")
            record = matches[0]
            event = _native_history_event(project, item_id, record)
            binding, _ = _wait_binding(event, holder)
            current = work_store._head_record(item_id, verify_snapshots=True)
            if (current.get("rev") != revision or current.get("status") not in ("blocked", "doing")
                    or current.get("holder") != role or current.get("wait") is None
                    or digest(canonical(current["wait"])) != binding["wait_digest"]):
                return rows
            for observation in observations:
                try:
                    if observation["kind"] == "ci_cancelled" and ci_waits._read(work_store, current) is not None:
                        continue  # Terminal evidence won the race before append.
                    row, appended = _append_observation(
                        project.kernel_queues, event, observation, holder=holder,
                        receipt_lookup=receipt_lookup, clock=clock)
                    if (observation.get("kind") == "proposal_merged" and isinstance(row, dict)
                            and row.get("queue") == QUEUE):
                        proposal_waits.retire_source(work_store, item)
                except (MizuError, OSError, ValueError, TypeError, RecursionError):
                    if on_error is not None:
                        on_error()
                    continue
                if appended and isinstance(row, dict) and "removed" not in row:
                    rows.append(row)
                    if len(rows) >= limit:
                        break
    return rows


def _proposal_observation(store, item: dict) -> dict | None:
    wait = item["wait"]
    proposal_waits.normalize(store, wait, stored=True)
    retained = proposal_waits.evidence(store, item)
    if retained is None:
        return None
    envelope, _ = retained
    payload = envelope["payload"]
    if (payload.get("state") != "merged"
            or any(payload["wait"].get(key) != wait[key] for key in ("head", "base"))):
        return None
    return payload


def _direct_wait_items(store, role):
    kinds = tuple(_WAIT_FAMILY)
    indexed = store.receipt_wait_items(wait_kinds=kinds, holder=role)
    if indexed is not None:
        return indexed
    return sorted(store.current_items(statuses=lifecycle.HOLDING, wait_kinds=kinds, holder=role),
                  key=lambda item: (timestamp_order(item["updated_at"]), item["id"]))


def _mirror_direct_waits(project, *, limit, receipt_lookup, clock, on_error, items=None):
    role = queue_role(project.kernel_queues.queues)
    if role is None:
        return []
    store = project.work_items
    if items is None:
        try:
            items = _direct_wait_items(store, role)
        except (MizuError, OSError, ValueError, TypeError, RecursionError):
            if on_error is not None:
                on_error()
            return []
    receipt_keys = None
    receipt_keys_read = False

    def read_receipt_keys():
        nonlocal receipt_keys, receipt_keys_read
        if receipt_keys_read:
            return receipt_keys
        receipt_keys_read = True
        try:
            receipt_keys = ci_waits._receipt_keys(store)
        except (MizuError, OSError, ValueError, TypeError, RecursionError):
            if on_error is not None:
                on_error()
        return receipt_keys

    def ci_cancellation(item):
        source = ci_waits._notice_observation(store, item)
        return source[0]["payload"] if source is not None else None

    rows = []
    for item in items:
        if item.get("holder") != role:
            continue
        wait_kind = (item.get("wait") or {}).get("kind")
        builders = []
        keys = read_receipt_keys() if wait_kind in ci_waits.KINDS else None
        if wait_kind == "ci":
            builders.append(ci_cancellation)
        if wait_kind == "publication_ci" and keys is not None:
            builders.append(lambda record, keys=keys: ci_waits.publication_notice(
                store, record, receipt_keys=keys))
        if wait_kind in ci_waits.KINDS and keys is not None:
            builders.append(lambda record, keys=keys: ci_waits._evidence(
                store, record, sync=False, receipt_keys=keys))
        elif wait_kind == proposal_waits.KIND:
            builders.append(lambda record: _proposal_observation(store, record))
        if not builders:
            continue
        observations = []
        for build in builders:
            try:
                observation = build(item)
            except (MizuError, OSError, ValueError, TypeError, RecursionError):
                if on_error is not None:
                    on_error()
                continue
            if observation is not None:
                observations.append(observation)
        if not observations:
            continue
        try:
            rows.extend(_append_current_observations(
                project, item, tuple(observations), receipt_lookup=receipt_lookup,
                clock=clock, limit=limit - len(rows), on_error=on_error))
        except (MizuError, OSError, ValueError, TypeError, RecursionError):
            if on_error is not None:
                on_error()
            continue
        if len(rows) >= limit:
            break
    return rows


def mirror_page(project, *, cursor=None, limit: int = 10,
                clock: Callable[[], str] = now,
                on_error: Callable[[], None] | None = None) -> dict:
    """Produce from one bounded current-wait page and return its resume point.

    A full result batch keeps this page's cursor so existing deterministic
    results can be skipped on retry before later candidates advance. Index
    pages are bound to one exact work-history head; a changed input generation
    must reopen at the first page.
    """
    from . import work_current_view

    role = queue_role(project.kernel_queues.queues)
    if role is None:
        return {"rows": [], "next_cursor": None, "ready": True, "done": True}
    page = work_current_view.receipt_wait_page(project.work_items, cursor=cursor, limit=limit)
    if not page["ready"]:
        return {"rows": [], "next_cursor": page["next_cursor"], "ready": False, "done": False}
    items = []
    for indexed in page["items"]:
        if indexed["holder"] != role:
            continue
        item = project.work_items.current(indexed["item"])
        wait = item.get("wait") or {}
        if (item.get("status") in lifecycle.HOLDING
                and item.get("rev") == indexed["rev"]
                and item.get("holder") == indexed["holder"]
                and wait.get("kind") == indexed["kind"]
                and digest(canonical(wait)) == indexed["wait_digest"]):
            items.append(item)
    receipt_lookup = partial(Publication.read_receipt, project.root)
    rows = _mirror_direct_waits(project, limit=limit,
                                receipt_lookup=receipt_lookup, clock=clock,
                                on_error=on_error, items=items)
    # If the append budget filled, revisit this page next tick: a wait can have
    # more than one independent direct observation, and later rows may remain.
    next_cursor = cursor if len(rows) >= limit else page["next_cursor"]
    return {"rows": rows, "next_cursor": next_cursor, "ready": True,
            "done": next_cursor is None and len(rows) < limit}


def _source_path_stamp(path, *, directory: bool):
    """Return a conservative change hint for an append-only evidence path."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if directory != stat.S_ISDIR(info.st_mode) or (not directory and not stat.S_ISREG(info.st_mode)):
        raise OSError("wait-result evidence path has the wrong type")
    return [info.st_dev, info.st_ino, info.st_mode, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns]


def input_generation(project) -> str | None:
    """Cheap change hint for durable wait inputs; ``None`` disables skipping.

    Work-history sequence is authoritative for changed waits. The remaining
    paths contain append-only source evidence or explicit host wake hints, so
    their filesystem identities are only cache invalidation hints; any unsafe
    or unreadable path makes the caller scan rather than trust a cache hit.
    """
    try:
        root = project.root
        work = project.work_items
        paths = ((work.root / "evidence" / "ci-waits", True),
                 (work.root / "shared-records" / "ci-wait", True),
                 (work.root / "shared-records" / "proposal-wait", True),
                 (root / "waits", True),
                 (root / "evidence" / "publications", True),
                 (root / "evidence" / KEY_INDEX_DIR / KEY_INDEX_FILE, False))
        stamp = [queue_role(work.queues), work.change_head()]
        stamp.extend(_source_path_stamp(path, directory=directory)
                     for path, directory in paths)
        return digest(canonical(stamp))
    except (MizuError, OSError, ValueError, TypeError, RecursionError):
        return None


def mirror_pending(project, *, limit: int = 10, clock: Callable[[], str] = now,
                   on_error: Callable[[], None] | None = None) -> list[dict]:
    """Produce queued wait results directly from native history and host evidence.

    The current work-history index only locates candidates. Each append replays
    the exact history row, rechecks that the revision/wait is still current,
    then validates its CI/publication receipt or complete proposal observation.
    Retained cancellation and merge observations are host evidence, not
    SharedRecords deliveries to the queue holder.
    """
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("invalid receipt-backed queue result limit")
    if on_error is not None and not callable(on_error):
        raise ValueError("mirror error reporter must be callable")
    receipt_lookup = partial(Publication.read_receipt, project.root)
    return _mirror_direct_waits(project, limit=limit,
                                receipt_lookup=receipt_lookup, clock=clock, on_error=on_error)


def replay_wait_event(project, result: dict) -> dict:
    """Return the exact native work-history wait revision for a live result."""
    if (not isinstance(result, dict) or result.get("queue") != QUEUE
            or result.get("author") != "host" or result.get("removed", False) is not False
            or not isinstance(result.get("body"), dict)):
        raise ValueError("expected a live host wait result")
    body = result["body"]
    holder = body.get("holder")
    if (_role(holder) != queue_role(project.kernel_queues.queues) or result.get("refs") != [body.get("wait_event")]
            or not isinstance(body.get("work_item"), str) or not _ITEM.fullmatch(body["work_item"])):
        raise ValueError("result has no exact queue holder wait binding")
    records = list(project.work_items.history(body["work_item"]))
    matches = [record for record in records if record.get("rev") == body.get("wait_rev")]
    if len(matches) != 1:
        raise ValueError("result wait revision is not established by retained work history")
    event = _native_history_event(project, body["work_item"], matches[0])
    validate_result(result, event, holder=holder)
    return event


def settle_ack(project, source: Source, role: str, token: str) -> bool:
    """Only an exact wait receipt can retire result evidence."""
    store = project.kernel_queues
    if source.ack_queue != ACK_QUEUE or role != queue_role(store.queues):
        raise Denied("Only the result queue holder can acknowledge a wait")
    try:
        result = store.message(source.id, "host")
    except Denied:
        result = None
    # Establish native history before appending. The immutable revision can
    # serve both attempts: process_ack rechecks the exact source on each.
    event = event_id = None
    if result is not None and "removed" not in result:
        event = replay_wait_event(project, result)
        event_id = result["body"]["wait_event"]
    settle = partial(process_ack, store, token[:32], source=source,
                     wait_event_lookup=lambda selected: event if selected == event_id else None)
    if settle() is not None:
        return True
    applied = source.append(store, role, token)
    # Even an unavailable source may have been retired by a concurrent retry.
    if settle() is not None:
        return True
    if applied:
        raise Denied("Work wait result acknowledgement did not settle")
    return False


def process_ack(store: QueueStore, ack_id: str, *, wait_event_lookup: Callable[[str], dict | None],
                source: Source | None = None) -> str | None:
    """Retire an acknowledged result and its receipt; exact retries are safe.

    The result is removed before its acknowledgement. A retry therefore accepts
    the source's bound tombstone. When both messages are already removed, the
    caller's frozen :class:`Source` binding proves the deterministic receipt
    and result identities without requiring their deleted bodies.
    """
    if not isinstance(ack_id, str) or not _ID.fullmatch(ack_id) or not callable(wait_event_lookup):
        raise ValueError("expected an exact acknowledgement id and replay lookup")
    role = queue_role(store.queues)
    if role is None:
        raise ValueError("wait results have no queue route")
    holder = f"role:{role}"
    ack = _read_exact(store, ACK_QUEUE, ack_id, missing_ok=True)
    if ack is None:
        return None
    if "removed" in ack:
        if not isinstance(source, Source) or source.queue != QUEUE or source.ack_queue != ACK_QUEUE:
            raise ValueError("removed acknowledgement needs its frozen result binding")
        token = source.token(role)
        if ack_id != token[:32]:
            raise ValueError("acknowledgement id differs from frozen result binding")
        expected_body = source.body(holder, token)
        expected = {"author": "host", "body_digest": digest(canonical(expected_body)),
                    "refs_digest": digest(canonical([source.id])), "deliver_at": None}
        if _tombstone(ack) != expected:
            raise ValueError("acknowledgement tombstone differs from frozen result binding")
        result = _read_exact(store, QUEUE, source.id)
        _check_source_binding(result, source.body_digest, source.refs_digest)
        if "removed" not in result:
            store.remove(source.id, "host")
        return "recovered"

    _host_message(ack)
    body = ack["body"]
    if (ack["deliver_at"] is not None or not isinstance(body, dict) or set(body) != _ACK_FIELDS
            or body["source_queue"] != QUEUE or body["principal"] != holder):
        raise ValueError("invalid wait result acknowledgement fields")
    source_id = body["source_id"]
    if (not isinstance(source_id, str) or not _ID.fullmatch(source_id) or ack["refs"] != [source_id]
            or any(not isinstance(body[key], str) or not _DIGEST.fullmatch(body[key])
                   for key in ("source_digest", "source_refs_digest", "ack_token"))):
        raise ValueError("invalid wait result acknowledgement references or digests")
    binding = Source(QUEUE, source_id, body["source_digest"], body["source_refs_digest"], ACK_QUEUE)
    token = binding.token(role)
    if body["ack_token"] != token or ack_id != token[:32] or (source is not None and source != binding):
        raise ValueError("wait result acknowledgement id, token or frozen source does not match")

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
