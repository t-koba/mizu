"""Read-only diagnosis of a blocked outside-fact wait against its named queue."""
from __future__ import annotations

import hashlib
from collections.abc import Mapping

from convert_work import ConversionError
from work_object_waits import exact_work_reader
import work_view

_LIVE_AUTHORS = frozenset({"host", "operator"})
_SELECT = ["seq", "id", "queue", "author", "at", "deliver_at", "removed",
           "body.body", "body.outside_fact_digest"]


def _wait_observation(wait: object) -> tuple[str, str]:
    if not isinstance(wait, dict) or wait.get("kind") != "outside_fact":
        raise ConversionError("outside-fact waiter requires an exact outside_fact wait")
    queue = wait.get("queue")
    observation = wait.get("observation")
    if not isinstance(queue, str) or not queue:
        raise ConversionError("outside-fact wait has a malformed queue")
    if not isinstance(observation, str) or not observation.strip() or "\x00" in observation:
        raise ConversionError("outside-fact wait has a malformed observation")
    return queue, observation


def _observation_digest(observation: str) -> str:
    """SHA-256 of the exact UTF-8 observation bytes as a fixed-size index key."""
    return hashlib.sha256(observation.encode("utf-8")).hexdigest()


def outside_fact_queue_supported(queue_declarations: Mapping | None, queue: object) -> bool:
    """Report whether ``queue`` declares outside-fact index support.

    A queue is supported only when its declaration carries a ``body``
    string field, an ``outside_fact_digest`` digest field, and an
    ``outside_fact_digest`` query index. Any missing declaration,
    unconfigured queue name, or non-mapping declaration table is
    unsupported.
    """
    declaration = queue_declarations.get(queue) if isinstance(queue_declarations, Mapping) else None
    fields = getattr(declaration, "fields", None)
    return (isinstance(fields, Mapping)
            and getattr(fields.get("body"), "type", None) == "string"
            and getattr(fields.get("outside_fact_digest"), "type", None) == "digest"
            and "outside_fact_digest" in getattr(declaration, "query_indexes", ()))


def observe_outside_fact(queue_query: work_view.QueueQuery, waiter_id: str, schema: dict,
                         queue_declarations: Mapping, *,
                         snapshot_lookup: work_view.FactLookup | None = None,
                         message_lookup: work_view.FactLookup | None = None) -> dict:
    """Report one due live match for a validated blocked outside-fact waiter.

    Uses only bounded exact index reads: the work-item index for the waiter
    and the wait's named queue exact ``body.outside_fact_digest`` index for the
    observation digest. The digest is SHA-256 of the exact UTF-8
    ``observation`` text. Rows are verified against the verbatim ``body.body``
    text after lookup; a row whose digest is missing or mismatched, or whose
    body differs, is skipped as ``unknown``. A missing digest never proves
    source-wide absence.
    Returns ``due`` with a ``candidate`` id only when exactly one due live
    ``host``/``operator`` message matches verbatim; otherwise ``unknown``.
    The candidate is diagnostic only, not truth or resolution proof. Reads are
    non-consuming and not atomic across queues. Invalid or unavailable replay
    evidence raises ConversionError; query-level absence never proves the
    source lacks the fact. The optional trusted authorized read-only
    ``snapshot_lookup``/``message_lookup`` closures replay prior resolutions
    in the waiter thread; an unavailable lookup fails closed.
    """
    read_item = exact_work_reader(queue_query)
    waiter = work_view.project_thread(read_item, waiter_id, schema,
                                      snapshot_lookup=snapshot_lookup,
                                      message_lookup=message_lookup)
    if waiter is None:
        raise ConversionError("outside-fact waiter thread absent")
    item = waiter["item"]
    if item["status"] != "blocked":
        raise ConversionError("outside-fact waiter is not blocked")
    return observe_outside_fact_wait(queue_query, item.get("wait"), queue_declarations)


def observe_outside_fact_wait(queue_query: work_view.QueueQuery, wait: object,
                              queue_declarations: Mapping) -> dict:
    """Observe one already validated wait without rereading its work thread."""
    queue, observation = _wait_observation(wait)
    if not outside_fact_queue_supported(queue_declarations, queue):
        return {"status": "unknown", "reason": "unsupported_queue"}
    digest = _observation_digest(observation)
    args = {"queue": queue, "query": {
        "scope": {"field": "body.outside_fact_digest", "value": digest},
        "select": list(_SELECT),
        "limit": work_view.MAX_ROWS,
    }}
    try:
        pages = work_view._query_pages(queue_query, args)
        rows = list(work_view._query_result_rows(pages))
    except ConversionError:
        raise
    except Exception as exc:
        raise ConversionError("outside-fact observation query unavailable") from exc
    candidates: list[str] = []
    for raw in rows:
        if not isinstance(raw, dict) or set(raw) != set(_SELECT):
            raise ConversionError("malformed outside-fact observation row")
        if raw.get("queue") != queue or raw.get("removed") is not False:
            continue
        if raw.get("body.outside_fact_digest") != digest:
            continue
        if raw.get("body.body") != observation:
            continue
        author = raw.get("author")
        identifier = raw.get("id")
        seq = raw.get("seq")
        if author not in _LIVE_AUTHORS:
            continue
        if (not isinstance(identifier, str) or work_view.MESSAGE_ID.fullmatch(identifier) is None
                or type(seq) is not int or seq < 1):
            continue
        try:
            work_view.timestamp(raw.get("at"), "outside-fact message")
        except ConversionError:
            continue
        if identifier in candidates:
            raise ConversionError("duplicate outside-fact observation row")
        candidates.append(identifier)
    if len(candidates) == 1:
        return {"status": "due", "reason": "single_due_match", "candidate": candidates[0]}
    if len(candidates) > 1:
        return {"status": "unknown", "reason": "ambiguous_match"}
    return {"status": "unknown", "reason": "no_live_match"}
