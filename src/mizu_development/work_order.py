"""Writer's explicit work order: bounded CAS plan messages on a declared queue.

The plan records only the writer's ordered unique actionable work-item IDs
plus a bounded short rationale and the exact semantic input generation
reviewed. WorkItems stays authoritative for status, scope and evidence; no
field here duplicates them. Development policy captures the generation
once per opening so later arrivals are never treated as reviewed.
A change in the configured actionable-input set -- including a queue message
disappearing after acknowledgement -- is a semantic input-set change and
may legitimately make the next unit's order review_due; there is no
requirement to preserve current status across acknowledgements and no
ack-stable historical scan. A stored generation that differs from the
opening one reads ``review_due``; an empty queue reads ``absent``; an
undeclared queue or unreadable message reads ``unavailable`` (fail closed,
never empty/current). A valid plan only changes what the writer sees;
ready-work, admission and selection are untouched.

The plan is a message on the ``work_order`` queue: the host appends it under
the records lock, which also serializes the revision CAS, and the queue is
count-retained to the newest message. The queue declaration, not this
module, owns the store.
"""
from __future__ import annotations

import datetime
import json
import re

from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import canonical, identifier, now, path_present
from . import work_review
from .work_history import _queue_read_stable
from .work_queue_store import QueueWorkStore
from .creation import ITEM_ID

#: Ordered plan IDs are bounded by the fixed maximum work-item page size.
MAX_WORK_ORDER_ITEMS = 100
#: Separate bounded rationale cap (short, operator-readable).
MAX_RATIONALE_CHARS = 1024
#: Stored record byte ceiling (envelope plus rationale, no item bodies).
MAX_WORK_ORDER_BYTES = 8192
#: Read statuses exposed in prompts and operator status.
STATUSES = frozenset({"absent", "current", "review_due", "unavailable"})
#: The queue holding the current plan and its count-retained predecessors.
QUEUE = "work_order"
#: The declared body field carrying one canonical plan record.
PLAN = "plan"

_RECORD_FIELDS = frozenset({"rev", "generation", "items", "rationale", "actor",
                           "updated_at", "run"})
_FAILURES = (OSError, ValueError, TypeError, KeyError, UnicodeError, RecursionError,
             Busy, Denied, LimitExceeded)


def _validate_items(items) -> list:
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_WORK_ORDER_ITEMS:
        raise Denied("Work order must list 1-100 work-item IDs")
    seen = set()
    for entry in items:
        if not isinstance(entry, str) or ITEM_ID.fullmatch(entry) is None:
            raise Denied("Invalid work-order item ID")
        if entry in seen:
            raise Denied("Duplicate work-order item ID")
        seen.add(entry)
    return list(items)


def _validate_rationale(value) -> str:
    if (not isinstance(value, str) or not 1 <= len(value) <= MAX_RATIONALE_CHARS
            or not value.strip() or "\x00" in value):
        raise Denied("Work-order rationale must be 1-1024 nonblank characters")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise Denied("Work-order rationale must be valid UTF-8") from exc
    return value


def _validate_rev(value) -> int:
    if type(value) is not int or value < 0:
        raise Denied("Work-order revision must be a non-negative integer")
    return value


def _validate_run(value) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{32}", value) is None:
        raise Denied("Invalid work-order run ID")
    return value


def _validate_record(record: dict, head: int) -> dict:
    if (not isinstance(record, dict) or set(record) != _RECORD_FIELDS
            or type(record["rev"]) is not int or record["rev"] != head):
        raise Denied("Invalid work-order record")
    _validate_run(record["run"])
    identifier(record["actor"])
    _validate_items(record["items"])
    _validate_rationale(record["rationale"])
    work_review.validate_generation(record["generation"])
    updated_at = record["updated_at"]
    if not isinstance(updated_at, str):
        raise Denied("Invalid work-order timestamp")
    try:
        parsed = datetime.datetime.fromisoformat(updated_at)
    except ValueError as exc:
        raise Denied("Invalid work-order timestamp") from exc
    if parsed.tzinfo is None:
        raise Denied("Invalid work-order timestamp")
    if len(canonical(record)) > MAX_WORK_ORDER_BYTES:
        raise Denied("Work-order record exceeds bound")
    return record


def _read_stored(project) -> dict:
    """Bind the current plan to the host append at its absolute revision."""
    try:
        declaration = project.config.queues.get(QUEUE)
        if declaration is None or declaration.write != ("host",):
            raise Denied("Work order requires a host-only writer")
        store = project.kernel_queues
        if store._grant(QUEUE, "host", write=False) != declaration:
            raise Denied("Work-order declaration changed")
        with _queue_read_stable(project.root):
            history = store._history(QUEUE)
            head = 0 if history is None else history[0]
            if not head:
                # A lost head must not reset CAS to zero over retained plans.
                if history is not None:
                    next(store._retained_rows(QUEUE, *history), None)
                return {"status": "absent", "rev": 0, "record": None}
            if path_present(store._body_path(QUEUE, head + 1)):
                raise Denied("Work-order head trails retained messages")
            row = store._retained_row(QUEUE, head)
        if (row["author"] != "host" or row["refs"] or row["deliver_at"] is not None
                or "replaces" in row or set(row["body"]) != {PLAN}):
            raise Denied("Invalid work-order message")
        body = declaration.validate_body(row["body"])
        raw = body.get(PLAN)
        if not isinstance(raw, str):
            raise Denied("Invalid work-order record")
        record = json.loads(raw)
        if not isinstance(record, dict) or canonical(record).decode("utf-8") != raw:
            raise Denied("Noncanonical work-order record")
        record = _validate_record(record, head)
        return {"status": "current", "rev": record["rev"], "record": record}
    except _FAILURES:
        return {"status": "unavailable", "rev": None, "record": None}


def _unavailable():
    return {"status": "unavailable", "rev": None, "generation": None}


def _projection(record, generation):
    """Expose only display fields from the validated, byte-bounded record."""
    return {"status": "current" if record["generation"] == generation else "review_due",
            "rev": record["rev"], "generation": record["generation"],
            "items": list(record["items"]), "rationale": record["rationale"],
            "actor": record["actor"], "updated_at": record["updated_at"]}


def projection_for(context) -> dict | None:
    """Read the latest plan against the frozen inputs, not later arrivals."""
    try:
        if "work_order" not in context.role.capabilities:
            return None
        opening = work_review.frozen_generation(context)
        if opening is None:
            return _unavailable()
        stored = _read_stored(context.project)
        if stored["status"] == "absent":
            view = {"status": "absent", "rev": 0, "generation": None}
        elif stored["status"] == "current":
            view = _projection(stored["record"], opening)
        else:
            return _unavailable()
        return {**view, "opening_generation": opening}
    except Exception:
        return _unavailable()


def status_for_project(project) -> dict:
    """Operator-readable freshness; never writes or refreshes the plan."""
    try:
        stored = _read_stored(project)
        if stored["status"] == "absent":
            return {"status": "absent", "rev": 0, "generation": None}
        if stored["status"] != "current":
            return _unavailable()
        record = stored["record"]
        roles = project.config.roles
        name = record["actor"]
        if name not in project.roles or name not in roles or "work_order" not in roles[name].capabilities:
            name = next((key for key in project.roles
                         if key in roles and "work_order" in roles[key].capabilities), None)
            if name is None:
                return _unavailable()
        current = work_review.fresh_generation(project, roles[name])
        view = _projection(record, current)
        if view["status"] == "review_due":
            view["current_generation"] = current
        return view
    except Exception:
        return _unavailable()


def write_plan(project, *, actor: str, run: str, items, rationale: str,
               expected_rev: int, expected_generation: str,
               opening_generation: str | None) -> dict:
    """Append one complete plan under the revision/generation CAS.

    ``actor`` and ``run`` are runtime-supplied, never caller-supplied.
    ``expected_rev`` is the stored rev (0 when absent); the expected generation
    must equal the frozen unit-opening generation. The append is guarded by the
    records lock and by the exact previous message, so a concurrent writer
    cannot be overwritten. No recovery or retry occurs.
    Return the complete committed record for the authoring run's audit receipt.
    """
    identifier(actor)
    _validate_run(run)
    items = _validate_items(items)
    rationale = _validate_rationale(rationale)
    _validate_rev(expected_rev)
    work_review.validate_generation(expected_generation)
    if opening_generation is None:
        raise Denied("Stale work-order review; re-read before recording")
    work_review.validate_generation(opening_generation)
    from mizu.fs import lock as _lock
    with _lock(project.root / "locks" / "records.lock"):
        stored = _read_stored(project)
        if stored["status"] == "unavailable":
            raise Denied("Work order is unavailable")
        current_rev = stored["rev"]
        if expected_rev != current_rev:
            raise Denied("Stale work order; re-read before recording")
        if expected_generation != opening_generation:
            raise Denied("Stale work-order review; re-read before recording")
        # Actionability is judged against the live ledger under the same lock.
        try:
            published = project.snapshots.get()
        except Exception as exc:
            raise Denied("Work-order snapshot is unavailable") from exc
        store = QueueWorkStore(project)
        for item_id in items:
            try:
                if not work_review.plan_eligible(store, actor, item_id, published):
                    raise Denied(f"Work-order item is not actionable: {item_id}")
            except Denied:
                raise
            except Exception as exc:
                raise Denied("Work-order item is unavailable") from exc
        record = {"rev": current_rev + 1, "generation": expected_generation,
                  "items": list(items), "rationale": rationale, "actor": actor,
                  "updated_at": now(), "run": run}
        encoded = canonical(record).decode("utf-8")
        if len(encoded.encode("utf-8")) > MAX_WORK_ORDER_BYTES:
            raise LimitExceeded("Work order exceeds byte bound")
        try:
            project.kernel_queues.append(QUEUE, {PLAN: encoded}, "host")
        except (OSError, Denied, LimitExceeded) as exc:
            raise Denied("Work order is unavailable") from exc
        return record
