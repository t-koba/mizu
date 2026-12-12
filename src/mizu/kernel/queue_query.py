"""Bounded, delivery-independent queries over one authorized queue's sequence files.

The root relation is ``messages`` (one row per retained sequence, descending).
An explicit ``scope`` seeks a configured exact body-key index independently
of delivery; predicates and projections still see only due bodies.
Two joined relations expose authorized lookup indexes without recording
delivery:

* ``references`` -- incoming pointers ``refs/<to_id>/to.json``: one row per
  referrer whose queue read grant allows the caller. Fields are ``to_id``
  (target), ``from_id``/``from_queue``/``from_seq`` (referrer) and ``author``.
  Only metadata is exposed: a pending referrer is discoverable but its body
  is never returned and no delivery is credited.
* ``deliveries`` -- by default, the requesting actor's own delivery facts;
  a per-queue ``delivery_audit`` target is included only when the query
  explicitly selects that principal. Reads use exact
  ``_delivery(queue, seq, principal)`` point lookups. Fields are
  ``msg_id``/``queue``/``seq``/``principal``/``unit``/``at``. Both auditor and
  selected target need queue ``read``. No fact is created and no queue history
  is scanned.

A bounded sequence window is derived only from conjunctive root ``seq``
comparisons (never through ``or``/``not``/joins) without rewriting the
predicate: the scan covers ``[lower, fence]`` where ``fence`` is the resolved
high-water ``min(upper, head)`` clamped to never go below zero. Only
contiguous ``in`` value sets bound the window; sparse ``in`` sets stay
unbounded to avoid implying continuous coverage or scanning a wide gap.
The fence is exposed, pinned in the opaque continuation and reused despite
later appends above it; unscoped and scoped sources stop at the lower bound,
and scoped backfill covers only to the pinned fence. A durable per-queue
content token (incarnation plus counter) bumps before retroactive
sequence-content changes (replacement appends mutate the predecessor and
advance; ordinary appends without predecessor mutation, deliveries or
reference updates never advance), is bound into bounded continuations and
returned as opaque ``generation`` for client baselines.

Supported root joins use the target-id index (references) or the caller's
delivery fact (deliveries); audited targets require explicit selection. Nested
filters are scalar only::

    {"op": "not_exists", "relation": "references", "on": {"id": "to_id"},
     "where": {"op": "eq", "field": "author", "value": "role:worker"}}
    {"op": "not_exists", "relation": "deliveries", "on": {"id": "msg_id"}}

``seq``-to-``seq`` is also accepted for deliveries. A delivery join must
include one of those root-key anchors; additional ``on`` pairs are checked as
equalities on the retrieved fact. Joined pages never write delivery facts,
even for already-due base rows. Opt-in ``count: true`` carries
a running match total in the opaque cursor and returns the exact count only on
the exhausted page; every page stays within the row and byte bounds.
"""
from __future__ import annotations

import base64
import contextlib
import dataclasses
import datetime as dt
import hmac
import re
import secrets
import sqlite3
from typing import Iterator, Mapping

from ..errors import Busy, Denied
from ..fs import atomic_write, canonical, digest, loads_finite, now, safe_read
from . import query as engine
from .queues import (MAX_MESSAGE_BYTES, MAX_REFS, QueueField, QueueStore,
                     _AuthorKeys, _QueryKeys, _Retention, _instant, allows)

#: Fixed work bounds; only the result limit can be lowered by the caller.
MAX_ROWS = 64
MAX_BYTES = 256 * 1024
MAX_QUERY_BYTES = 16 * 1024
MAX_CURSOR_CHARS = 512
ORDER = (("seq", True),)
RELATION = "messages"
MESSAGE = "message"
REFERENCES = "references"
DELIVERIES = "deliveries"
_META = {"seq": "int", "queue": "str", "id": "str", "author": "str",
         "at": "datetime", "deliver_at": "datetime", "replaces": "str",
         "replaced_by": "str", "removed": "bool", "removed_by": "str",
         "removed_at": "datetime", "pruned": "bool"}
_REFERENCE_FIELDS = {"to_id": "str", "from_id": "str", "from_queue": "str",
                     "from_seq": "int", "author": "str"}
_DELIVERY_FIELDS = {"msg_id": "str", "queue": "str", "seq": "int",
                    "principal": "str", "unit": "str", "at": "datetime"}
_SCALAR = {"string": "text", "integer": "int", "boolean": "bool", "instant": "datetime",
           "digest": "str", "id": "str", "principal": "str"}
_HEX32 = re.compile(r"[0-9a-f]{32}\Z")


def _state(store: QueueStore, path: str):
    try:
        (store.root / path).lstat()
    except FileNotFoundError:
        return None
    try:
        value = loads_finite(safe_read(store.root, path, 128))
        if value is not None:
            return value
    except ValueError:
        pass
    raise Denied("Corrupt queue query state")


def _sequence(store: QueueStore, queue: str, file: str) -> int:
    state = _state(store, store._relative(queue, file))
    if state is None:
        return 0
    if (not isinstance(state, dict) or set(state) != {"seq"}
            or type(state["seq"]) is not int or not 0 <= state["seq"] <= engine.INTEGER_LIMIT):
        raise Denied("Corrupt queue sequence boundary")
    return state["seq"]


@dataclasses.dataclass(frozen=True)
class _PreflightSource:
    """Empty indexed source used to reject invalid plans before queue I/O."""

    relation: str = RELATION
    key: str = "seq"
    order: tuple[tuple[str, bool], ...] = ORDER
    revision: str = "preflight"
    visibility_id: str = "preflight"

    def iter_after(self, _after: tuple | None) -> Iterator[dict]:
        return iter(())

    def has_after(self, _after: tuple | None) -> bool:
        return False


@dataclasses.dataclass(frozen=True)
class _PreflightLookupSource:
    """Empty lookup index used to validate join shapes before queue I/O."""

    relation: str
    revision: str = "preflight"
    visibility_id: str = "preflight"

    def lookup(self, _pairs, _outer, _predicate) -> Iterator[dict]:
        return iter(())


def _removal_fact(store: QueueStore, queue: str, seq: int) -> dict | None:
    if not store._removed_record_present(queue, seq):
        return None
    fact = store._removed(queue, seq)
    if fact is None:
        raise Denied("Corrupt queue removal fact")
    return fact


@dataclasses.dataclass(frozen=True)
class _Candidates:
    keys: _QueryKeys
    field: QueueField
    value: bytes
    epoch: str

    def sequences(self, prefix: int, start: int) -> sqlite3.Cursor:
        return self.keys.sequences(self.field.name, self.value, prefix, start)


@dataclasses.dataclass(frozen=True)
class _SequenceSource:
    """Read under the queue lock, bounded by the evaluator's examined-row budget."""

    store: QueueStore
    queue: str
    body_fields: dict[str, str]
    include_message: bool
    stamp: dt.datetime
    visibility_id: str
    head: int
    retention: _Retention
    candidates: _Candidates | None = None
    lower: int | None = None
    fence: int | None = None
    generation: str | None = None
    metadata_author: str | None = None
    relation = RELATION
    key = "seq"
    order = ORDER

    @property
    def bounded(self) -> bool:
        return self.fence is not None

    def _low_exclusive(self) -> int:
        if self.lower is None:
            return self.retention.seq
        return max(self.retention.seq, self.lower - 1)

    @property
    def revision(self) -> str:
        if not self.bounded:
            revision = f"exact:{self.head}:{self.retention.seq}:{self.retention.revision}"
            return f"{revision}:{self.candidates.epoch}" if self.candidates is not None else revision
        if type(self.fence) is not int or not 0 <= self.fence <= engine.INTEGER_LIMIT:
            raise Denied("Corrupt bounded queue query window")
        token = self.generation
        if type(token) is not str or ":" not in token:
            raise Denied("Corrupt bounded queue query window")
        incarnation, _, counter_text = token.partition(":")
        if _HEX32.fullmatch(incarnation) is None:
            raise Denied("Corrupt bounded queue query window")
        try:
            counter = int(counter_text)
        except ValueError:
            raise Denied("Corrupt bounded queue query window")
        if type(counter) is not int or not 0 <= counter <= engine.INTEGER_LIMIT:
            raise Denied("Corrupt bounded queue query window")
        if f"{incarnation}:{counter}" != token:
            raise Denied("Corrupt bounded queue query window")
        revision = (f"bounded:{self.fence}:{self.retention.seq}:"
                    f"{self.retention.revision}:{token}")
        return f"{revision}:{self.candidates.epoch}" if self.candidates is not None else revision

    def _start(self, after: tuple | None) -> int:
        if not self.bounded:
            if after is None:
                return self.head
            if not self.retention.seq < after[0] <= self.head:
                raise Denied("Query continuation is outside the retained queue")
            return after[0] - 1
        if type(self.fence) is not int or type(self.retention.seq) is not int:
            raise Denied("Corrupt bounded queue query window")
        if self.fence > self.head:
            raise Denied("Bounded queue query fence is beyond the queue head")
        if after is None:
            return self.fence
        if not isinstance(after, tuple) or len(after) != 1 or type(after[0]) is not int:
            raise Denied("Query continuation is invalid or stale")
        if not self.retention.seq < after[0] <= self.fence:
            raise Denied("Query continuation is outside the retained queue")
        if self.lower is not None and after[0] < self.lower:
            raise Denied("Query continuation is outside its sequence window")
        return after[0] - 1

    def has_after(self, after: tuple | None) -> bool:
        start = self._start(after)
        low = self._low_exclusive() if self.bounded else self.retention.seq
        if self.candidates is not None:
            with contextlib.closing(self.candidates.sequences(low, start)) as rows:
                return rows.fetchone() is not None
        return start > low

    def iter_after(self, after: tuple | None) -> Iterator[dict]:
        start = self._start(after)
        low = self._low_exclusive() if self.bounded else self.retention.seq
        if self.candidates is not None:
            with contextlib.closing(self.candidates.sequences(low, start)) as rows:
                for (seq,) in rows:
                    yield self._row(seq)
        else:
            for seq in range(start, low, -1):
                yield self._row(seq)

    def _row(self, seq: int) -> dict:
        if self.metadata_author is not None:
            return self._metadata_row(seq)
        message = self.store._message(self.queue, seq)
        row = dict.fromkeys(_META)
        row.update(seq=seq, queue=self.queue, removed=message is None, pruned=False)
        if self.include_message:
            row[MESSAGE] = None
        body = {}
        if message is None:
            if self.candidates is not None and self.candidates.keys.live:
                raise Denied("Queue live index points to a missing message")
            fact = _removal_fact(self.store, self.queue, seq)
            if fact is not None:
                if fact.get("id") is None:
                    raise Denied("Legacy removal fact is missing its id")
                row.update(id=fact["id"], removed_by=fact["by"],
                           removed_at=_instant(fact["at"], "removal time"))
            elif (self.store._pruned(self.queue, seq)
                  or (self.retention.legacy_next is not None
                      and self.retention.legacy_next <= seq <= self.retention.legacy_scanned)):
                # Pruned positions consume a candidate, but never match.
                row.update(pruned=True)
            else:
                raise Denied(f"Unexplained queue sequence gap at {seq}")
        else:
            if self.candidates is not None and self.store._index_value(
                    self.candidates.field, message.get("body")) != self.candidates.value:
                raise Denied("Queue query index does not match its message")
            row.update(id=message["id"], author=message["author"],
                       at=_instant(message["at"], "message time"), replaces=message.get("replaces"),
                       replaced_by=self.store._replaced_by(self.queue, seq))
            deliver_at = message.get("deliver_at")
            if deliver_at is not None:
                row["deliver_at"] = _instant(deliver_at, "deliver_at")
            if row["deliver_at"] is None or row["deliver_at"] <= self.stamp:
                body = message["body"]
                if not isinstance(body, dict):
                    raise Denied("Corrupt queue message body")
                if self.include_message:
                    refs = message.get("refs")
                    if not isinstance(refs, list):
                        raise Denied("Corrupt queue message refs")
                    self.store._refs(refs)
                    row[MESSAGE] = {"body": body, "refs": refs}
        for name, kind in self.body_fields.items():
            value = body.get(name)
            row[f"body.{name}"] = (_instant(value, name)
                                   if kind == "datetime" and value is not None else value)
        return row

    def _metadata_row(self, seq: int) -> dict:
        """Read a bounded metadata row while an author index is backfilling."""
        if self.include_message:
            raise Denied("Author metadata scan cannot project message bodies")
        row = dict.fromkeys(_META)
        row.update(seq=seq, queue=self.queue, removed=False, pruned=False)
        for name in self.body_fields:
            row[f"body.{name}"] = None
        if not self.store._present(self.store._body_path(self.queue, seq)):
            fact = _removal_fact(self.store, self.queue, seq)
            if fact is not None:
                if fact.get("id") is None:
                    raise Denied("Legacy removal fact is missing its id")
                row.update(id=fact["id"], removed=True, removed_by=fact["by"],
                           removed_at=_instant(fact["at"], "removal time"))
            elif (self.store._pruned(self.queue, seq)
                  or (self.retention.legacy_next is not None
                      and self.retention.legacy_next <= seq <= self.retention.legacy_scanned)):
                row["pruned"] = True
            else:
                raise Denied(f"Unexplained queue sequence gap at {seq}")
            return row

        author = self.store._author_prefix(self.queue, seq)
        row.update(author=author, at=self.stamp,
                   replaced_by=self.store._replaced_by(self.queue, seq))
        if author == self.metadata_author:
            message_id = self.store._message_suffix_id(self.queue, seq)
            pointer = self.store._id_pointer(message_id)
            if (pointer is None or pointer.get("queue") != self.queue
                    or pointer.get("seq") != seq):
                raise Denied("Queue author metadata does not match its message")
            if pointer.get("removal") is not None:
                fact = _removal_fact(self.store, self.queue, seq)
                if fact is None or fact.get("id") != message_id:
                    raise Denied("Queue author metadata does not match its removal")
                row.update(id=message_id, removed=True, removed_by=fact["by"],
                           removed_at=_instant(fact["at"], "removal time"))
            else:
                row["id"] = message_id
        return row


@dataclasses.dataclass(frozen=True)
class _AuthorSource:
    """Metadata-only author candidates from the maintained queue index."""

    store: QueueStore
    queue: str
    author: str
    stamp: dt.datetime
    visibility_id: str
    head: int
    retention: _Retention
    keys: _AuthorKeys
    body_fields: dict[str, str]
    relation = RELATION
    key = "seq"
    order = ORDER

    @property
    def revision(self) -> str:
        return f"exact:{self.head}:{self.retention.seq}:{self.retention.revision}"

    def _start(self, after: tuple | None) -> int:
        if after is None:
            return self.head
        if not self.retention.seq < after[0] <= self.head:
            raise Denied("Query continuation is outside the retained queue")
        return after[0] - 1

    def has_after(self, after: tuple | None) -> bool:
        start = self._start(after)
        with contextlib.closing(self.keys.has(self.author, self.retention.seq, start)) as rows:
            return rows.fetchone() is not None

    def iter_after(self, after: tuple | None) -> Iterator[dict]:
        start = self._start(after)
        with contextlib.closing(self.keys.sequences(self.author, self.retention.seq, start)) as rows:
            for seq, message_id, author in rows:
                yield self._row(seq, message_id, author)

    def _row(self, seq: int, message_id: str, author: str) -> dict:
        if (type(seq) is not int or not 1 <= seq <= self.head
                or not isinstance(message_id, str) or _HEX32.fullmatch(message_id) is None
                or author != self.author):
            raise Denied("Queue author index is corrupt")
        pointer = self.store._id_pointer(message_id)
        if (pointer is None or pointer.get("queue") != self.queue or pointer.get("seq") != seq
                or pointer.get("removal") is not None
                or self.store._removed_record_present(self.queue, seq)
                or self.store._replaced_by(self.queue, seq) is not None):
            raise Denied("Queue author index does not match its message")
        if (self.store._message_suffix_id(self.queue, seq) != message_id
                or self.store._author_prefix(self.queue, seq) != author):
            raise Denied("Queue author index does not match its message")
        row = dict.fromkeys(_META)
        row.update(seq=seq, queue=self.queue, removed=False, pruned=False)
        row.update(id=message_id, author=author, at=self.stamp,
                   replaces=None, replaced_by=None, deliver_at=None)
        for name in self.body_fields:
            row[f"body.{name}"] = None
        return row


def _author_metadata_query(query: dict) -> str | None:
    """Return the requested author for the exact body-free metadata query."""
    if not isinstance(query, dict):
        return None
    if set(query) - {"relation", "order", "limit", "where", "select", "count"}:
        return None
    if query.get("relation", RELATION) != RELATION:
        return None
    if "scope" in query or query.get("select") != ["id", "seq", "queue", "author"]:
        return None
    limit = query.get("limit", MAX_ROWS)
    if type(limit) is not int or not 1 <= limit <= MAX_ROWS:
        return None
    if query.get("order", [{"field": field, "desc": desc} for field, desc in ORDER]) != [
            {"field": field, "desc": desc} for field, desc in ORDER]:
        return None
    where = query.get("where")
    if not isinstance(where, dict) or where.get("op") != "and":
        return None
    args = where.get("args")
    if (not isinstance(args, list) or len(args) != 4
            or args[0] != {"op": "eq", "field": "pruned", "value": False}
            or not isinstance(args[1], dict) or set(args[1]) != {"op", "field", "value"}
            or args[1].get("op") != "eq" or args[1].get("field") != "author"
            or not isinstance(args[1].get("value"), str)
            or args[2] != {"op": "eq", "field": "removed", "value": False}
            or args[3] != {"op": "eq", "field": "replaced_by", "value": None}):
        return None
    return args[1]["value"]


@dataclasses.dataclass(frozen=True)
class _ReferencesSource:
    """Authorized incoming-reference index for one queue-query view."""

    store: QueueStore
    actor: str
    revision: str
    visibility_id: str
    relation: str = REFERENCES

    def lookup(self, pairs, outer: Mapping, predicate) -> Iterator[dict]:
        try:
            target = next(outer[left] for left, right in pairs if right == "to_id")
        except (KeyError, StopIteration) as exc:
            raise Denied("Reference join must map to references.to_id") from exc
        if not isinstance(target, str) or _HEX32.fullmatch(target) is None:
            raise Denied("Reference join target must be a message id")
        try:
            entries = self.store._refs_to(target)
        except Denied:
            raise
        except Exception as exc:
            raise Denied("Corrupt reference index") from exc
        if not isinstance(entries, list) or len(entries) > MAX_REFS:
            raise Denied("Corrupt reference index")

        rows = []
        seen_ids: dict[str, tuple[str, int]] = {}
        seen_slots: dict[tuple[str, int], str] = {}
        for entry in entries:
            if not isinstance(entry, Mapping):
                raise Denied("Corrupt reference pointer")
            queue = entry.get("queue")
            if not isinstance(queue, str) or queue not in self.store.queues:
                raise Denied("Corrupt reference pointer")
            declaration = self.store._decl(queue)
            if not allows(declaration.read, self.actor):
                continue
            if set(entry) not in ({"id", "queue", "seq"},
                                  {"id", "queue", "seq", "author"}):
                raise Denied("Corrupt reference pointer")
            message_id, seq = entry.get("id"), entry.get("seq")
            author = entry.get("author")
            if (not isinstance(message_id, str) or _HEX32.fullmatch(message_id) is None
                    or type(seq) is not int or not 1 <= seq <= engine.INTEGER_LIMIT):
                raise Denied("Corrupt reference pointer")
            if author is not None:
                try:
                    author = self.store._actor(author)
                except Denied as exc:
                    raise Denied("Corrupt reference pointer") from exc
            slot = (queue, seq)
            if message_id in seen_ids or slot in seen_slots:
                if seen_ids.get(message_id) == slot and seen_slots.get(slot) == message_id:
                    raise Denied("Duplicate reference pointer")
                raise Denied("Conflicting reference pointer")
            seen_ids[message_id], seen_slots[slot] = slot, message_id
            if author is None:
                try:
                    message = self.store._message(queue, seq)
                except Denied:
                    raise
                except Exception as exc:
                    raise Denied("Corrupt reference target") from exc
                if (message is None or message.get("id") != message_id
                        or message.get("queue") != queue or message.get("seq") != seq):
                    raise Denied("Corrupt reference pointer")
                try:
                    author = self.store._actor(message.get("author"))
                except Denied as exc:
                    raise Denied("Corrupt reference pointer") from exc
            row = {"to_id": target, "from_id": message_id, "from_queue": queue,
                   "from_seq": seq, "author": author}
            if engine.lookup_predicate_matches(predicate, row):
                rows.append(row)
        return iter(rows)


def _explicit_delivery_principals(predicate: tuple | None) -> frozenset[str] | None:
    """Return principals proven finite by a scalar filter, else ``None``.

    Conjunctions can narrow any finite selector; disjunctions are finite only
    when every branch selects principals. Negation and non-principal filters
    alone do not authorize cross-principal point lookups.
    """
    if predicate is None:
        return None
    op = predicate[0]
    if op == "eq" and predicate[1] == "principal":
        return frozenset((predicate[2],))
    if op == "in" and predicate[1] == "principal":
        return predicate[2]
    if op == "and":
        selected = [_explicit_delivery_principals(term) for term in predicate[1]]
        selected = [principals for principals in selected if principals is not None]
        if selected:
            return frozenset.intersection(*selected)
    elif op == "or":
        selected = [_explicit_delivery_principals(term) for term in predicate[1]]
        if all(principals is not None for principals in selected):
            return frozenset().union(*selected)
    return None


@dataclasses.dataclass(frozen=True)
class _DeliveriesSource:
    """Read-only delivery lookups scoped to the caller or an explicit target.

    An unqualified join reads only the requesting actor's facts. A finite
    explicit principal constraint may select configured ``delivery_audit``
    targets; every selected target still needs queue ``read``. Reads use only
    ``_delivery(queue, seq, principal)`` point lookups, never create facts or
    scan queue history.
    """

    store: QueueStore
    actor: str
    revision: str
    visibility_id: str
    audit: tuple[str, ...] = ()
    relation: str = DELIVERIES

    def lookup(self, pairs, outer: Mapping, predicate) -> Iterator[dict]:
        peer_fields = {right for _, right in pairs}
        if "msg_id" not in peer_fields and "seq" not in peer_fields:
            raise Denied("Delivery join must map to deliveries.msg_id or deliveries.seq")
        if not all(field in outer for field in ("queue", "seq", "id")):
            raise Denied("Unsupported delivery join outer")
        queue, seq, msg_id = outer["queue"], outer["seq"], outer["id"]
        if queue is None or seq is None or msg_id is None:
            return iter(())
        if not isinstance(queue, str) or queue not in self.store.queues:
            raise Denied("Corrupt delivery lookup")
        if type(seq) is not int or not 1 <= seq <= engine.INTEGER_LIMIT:
            raise Denied("Corrupt delivery lookup")
        if not isinstance(msg_id, str) or _HEX32.fullmatch(msg_id) is None:
            raise Denied("Corrupt delivery lookup")
        try:
            declaration = self.store._decl(queue)
        except Denied:
            raise Denied("Corrupt delivery lookup")
        if not allows(declaration.read, self.actor):
            return iter(())
        try:
            pointer = self.store._id_pointer(msg_id)
        except Denied:
            raise Denied("Corrupt delivery lookup")
        if pointer is None:
            return iter(())
        if pointer.get("queue") != queue or pointer.get("seq") != seq:
            raise Denied("Corrupt delivery lookup")
        selected = _explicit_delivery_principals(predicate)
        on_targets = None
        for left, right in pairs:
            if right == "principal":
                value = frozenset((outer[left],))
                on_targets = value if on_targets is None else on_targets & value
        if on_targets is not None:
            selected = on_targets if selected is None else selected & on_targets
        if selected is None:
            candidates = [self.actor]
        else:
            candidates = ([self.actor] if self.actor in selected else [])
            candidates.extend(target for target in self.audit
                             if target != self.actor and target in selected
                             and allows(declaration.read, target))
        rows = []
        for principal in candidates:
            try:
                fact = self.store._delivery(queue, seq, principal)
            except Denied:
                raise
            except Exception as exc:
                raise Denied("Corrupt delivery record") from exc
            if fact is None:
                continue
            try:
                at = _instant(fact["at"], "delivery time")
            except Denied:
                raise
            except Exception as exc:
                raise Denied("Corrupt delivery record") from exc
            unit = fact.get("unit")
            if not isinstance(unit, str):
                raise Denied("Corrupt delivery record")
            row = {"msg_id": msg_id, "queue": queue, "seq": seq,
                   "principal": principal, "unit": unit, "at": at}
            if engine.lookup_predicate_matches(predicate, row):
                rows.append(row)
        return iter(rows)


def _mac(key: bytes, raw: bytes) -> bytes:
    return hmac.digest(key, b"queue-query-v1\0" + raw, "sha256")


def _seq_window(where: object) -> tuple[int | None, int | None]:
    """Derive a safe scan window from conjunctive root ``seq`` comparisons.

    Only direct ``seq`` comparisons joined by top-level ``and`` (including a
    single comparison) contribute bounds; ``or``, ``not`` and joined filters
    never narrow the window, and the predicate itself is never rewritten.
    Skipping outside ``[lower, upper]`` is safe because every conjunct must
    hold, so no match can lie outside the intersection.
    """
    lower: int | None = None
    upper: int | None = None

    def apply_low(value: int | None) -> None:
        nonlocal lower
        if value is not None:
            lower = value if lower is None else max(lower, value)

    def apply_high(value: int | None) -> None:
        nonlocal upper
        if value is not None:
            upper = value if upper is None else min(upper, value)

    def visit(node: object) -> None:
        if not isinstance(node, dict):
            return
        op = node.get("op")
        if op == "and" and isinstance(node.get("args"), list):
            for arg in node["args"]:
                visit(arg)
            return
        if op in ("eq", "lt", "le", "gt", "ge") and node.get("field") == "seq":
            value = node.get("value")
            if type(value) is not int or not -engine.INTEGER_LIMIT <= value <= engine.INTEGER_LIMIT:
                return
            if op == "eq":
                apply_low(value)
                apply_high(value)
            elif op == "gt":
                apply_low(value + 1)
            elif op == "ge":
                apply_low(value)
            elif op == "lt":
                apply_high(value - 1)
            elif op == "le":
                apply_high(value)
            return
        if op == "between" and node.get("field") == "seq":
            low, high = node.get("low"), node.get("high")
            if type(low) is not int or type(high) is not int:
                return
            if not -engine.INTEGER_LIMIT <= low <= engine.INTEGER_LIMIT:
                return
            if not -engine.INTEGER_LIMIT <= high <= engine.INTEGER_LIMIT:
                return
            apply_low(low)
            apply_high(high)
            return
        if op == "in" and node.get("field") == "seq":
            values = node.get("values")
            if not isinstance(values, list) or not values:
                return
            for item in values:
                if (type(item) is not int
                        or not -engine.INTEGER_LIMIT <= item <= engine.INTEGER_LIMIT):
                    return
            # A sparse ``in`` set is not a contiguous sequence window. Deriving
            # ``[min, max]`` would imply continuous coverage and could scan an
            # arbitrarily wide gap, so only contiguous sets bound the window.
            unique = sorted(set(values))
            if unique[-1] - unique[0] + 1 != len(unique):
                return
            apply_low(unique[0])
            apply_high(unique[-1])
            return

    visit(where)
    return lower, upper


def _open_cursor(key: bytes | None, cursor: str) -> tuple:
    try:
        raw = base64.b64decode(cursor, altchars=b"-_", validate=True)
        data, mac = raw[:-32], raw[-32:]
        if (key is not None and hmac.compare_digest(mac, _mac(key, data))
                and base64.urlsafe_b64encode(raw).decode("ascii") == cursor):
            decoded = loads_finite(data)
            if isinstance(decoded, list) and len(decoded) == 2:
                stamp, position = decoded
                return _instant(stamp, "cursor view time"), position, None
            if isinstance(decoded, list) and len(decoded) == 3:
                stamp, position, fence = decoded
                if type(fence) is not int or not 0 <= fence <= engine.INTEGER_LIMIT:
                    raise Denied("Queue query continuation is invalid or stale")
                return _instant(stamp, "cursor view time"), position, fence
    except ValueError:
        pass
    raise Denied("Queue query continuation is invalid or stale")


def _mentions_pruned(value: object) -> bool:
    """Whether user query text references the reserved internal field.

    Only field references count: a ``field`` equal to ``"pruned"``, a
    ``select`` entry equal to ``"pruned"``, or an ``on`` join endpoint equal
    to ``"pruned"``. Literal values (``value``, ``values``, ``low``,
    ``high``, ``pattern``) naming ``"pruned"`` as ordinary body data are
    valid and must not be rejected.
    """
    if isinstance(value, dict):
        if value.get("field") == "pruned":
            return True
        select = value.get("select")
        if isinstance(select, list) and any(item == "pruned" for item in select):
            return True
        on = value.get("on")
        if isinstance(on, dict):
            for left, right in on.items():
                if left == "pruned" or right == "pruned":
                    return True
        for key, item in value.items():
            if key in ("value", "values", "low", "high", "pattern",
                       "relation", "op", "limit", "count", "select", "on"):
                continue
            if _mentions_pruned(item):
                return True
        return False
    if isinstance(value, list):
        return any(_mentions_pruned(item) for item in value)
    return False


def _validate_join_plan(where: object, *, nested: bool = False) -> bool:
    """Reject unsupported lookup shapes before queue I/O; return whether used."""
    if not isinstance(where, dict):
        return False
    op = where.get("op")
    if op in ("exists", "not_exists"):
        if nested:
            raise Denied("Nested queue-query joins are not supported")
        relation = where.get("relation")
        on = where.get("on")
        if relation not in (REFERENCES, DELIVERIES):
            raise Denied(f"Joined relation {relation!r} is not supported")
        if not isinstance(on, Mapping) or not on:
            raise Denied("Join requires field equalities")
        if relation == REFERENCES:
            targets = [left for left, right in on.items() if right == "to_id"]
            if on.get("id") != "to_id" or targets != ["id"]:
                raise Denied("Reference join must map to references.to_id from messages.id")
        elif not any((left, right) in (("id", "msg_id"), ("seq", "seq"))
                     for left, right in on.items()):
            raise Denied("Delivery join must map messages.id to deliveries.msg_id "
                          "or messages.seq to deliveries.seq")
        nested_where = where.get("where")
        if isinstance(nested_where, dict):
            _validate_join_plan(nested_where, nested=True)
        return True
    if op in ("and", "or"):
        args = where.get("args")
        if not isinstance(args, list):
            return False
        joined = False
        for item in args:
            joined = _validate_join_plan(item, nested=nested) or joined
        return joined
    if op == "not":
        return _validate_join_plan(where.get("arg"), nested=nested)
    return False


def _schemas_for(body_fields: dict[str, str], include_message: bool) -> dict[str, engine.Relation]:
    fields = {**_META, **{f"body.{name}": kind for name, kind in body_fields.items()}}
    # The source row can hold both the stored body and its derived scalar fields.
    messages = engine.Relation(RELATION, fields, key="seq",
                               nullable=frozenset(fields) - {"seq", "queue", "removed", "pruned"},
                               row_bytes=2 * MAX_MESSAGE_BYTES if include_message else MAX_MESSAGE_BYTES,
                               select_only=frozenset({MESSAGE}) if include_message else frozenset())
    references = engine.Relation(REFERENCES, dict(_REFERENCE_FIELDS), key="from_id",
                                 nullable=frozenset(),
                                 row_bytes=MAX_MESSAGE_BYTES)
    deliveries = engine.Relation(DELIVERIES, dict(_DELIVERY_FIELDS), key="msg_id",
                                 nullable=frozenset(),
                                 row_bytes=MAX_MESSAGE_BYTES)
    return {RELATION: messages, REFERENCES: references, DELIVERIES: deliveries}


def _requires_live(predicate: dict | None) -> bool:
    """Recognize only explicit positive equality on the root row."""
    if predicate is None:
        return False
    if predicate["op"] == "and":
        return any(_requires_live(term) for term in predicate["args"])
    return predicate == {"op": "eq", "field": "removed", "value": False}


def query_queue(store: QueueStore, queue: str, actor: str, *, query: dict,
                cursor: str | None = None, inspect_retained: bool = False) -> dict:
    """Operator inspection reads retained facts without advancing housekeeping.

    Derived query indexes may still be built. This is not a view after expiry.
    """
    if inspect_retained and actor != "operator":
        raise Denied("Retained queue inspection requires operator access")
    declaration = store._grant(queue, actor, write=False)
    try:
        if len(canonical(query)) > MAX_QUERY_BYTES:
            raise Denied("Queue query exceeds its input byte bound")
    except (TypeError, ValueError, RecursionError) as exc:
        raise Denied("Queue query must be bounded JSON") from exc
    query = {"relation": RELATION, "order": [{"field": f, "desc": d} for f, d in ORDER],
             "limit": MAX_ROWS, **query}
    if query.get("relation") != RELATION:
        raise Denied("Queue query relation must be 'messages'")
    if type(query["limit"]) is not int or not 1 <= query["limit"] <= MAX_ROWS:
        raise Denied(f"Queue query limit must be from 1 to {MAX_ROWS}")
    if _mentions_pruned(query):
        raise Denied("Queue query field 'pruned' is reserved")
    if cursor is not None and (not isinstance(cursor, str) or len(cursor) > MAX_CURSOR_CHARS):
        raise Denied("Queue query continuation is invalid or stale")
    # Explicit positive equality on one declared candidate key. It does not
    # rewrite the ordinary predicate, whose inputs remain visibility-filtered.
    scope_field = scope_value = None
    if "scope" in query:
        scope = query["scope"]
        if (not isinstance(scope, dict) or set(scope) != {"field", "value"}
                or not isinstance(scope["field"], str) or not scope["field"].startswith("body.")
                or scope["field"][5:] not in declaration.query_indexes or scope["value"] is None):
            raise Denied("Queue query scope needs a declared indexed body field and non-null scalar value")
        scope_field = declaration.fields[scope["field"][5:]]
        scope_value = canonical(scope_field.validate(scope["value"]))
        query = {key: value for key, value in query.items() if key != "scope"}
    body_fields = {name: _SCALAR[f.type] for name, f in declaration.fields.items() if f.type in _SCALAR}
    select = query.get("select")
    include_message = isinstance(select, list) and MESSAGE in select
    schemas = _schemas_for(body_fields, include_message)
    # Hide intentionally retention-pruned positions from every query while
    # counting them as examined candidates: they advance the continuation
    # without rescanning and without unbounded per-message state.
    pruned_guard: dict = {"op": "eq", "field": "pruned", "value": False}
    user_where = query.get("where")
    if "where" not in query:
        query = {**query, "where": pruned_guard}
    elif isinstance(user_where, dict) and user_where.get("op") == "and" and isinstance(user_where.get("args"), list):
        if len(user_where["args"]) >= 32:
            raise Denied("Queue query exceeds its input bound")
        query = {**query, "where": {**user_where, "args": [pruned_guard, *user_where["args"]]}}
    else:
        query = {**query, "where": {"op": "and", "args": [pruned_guard, user_where]}}

    # Validate supported lookup shapes before any queue I/O, then compile the
    # whole plan with empty sources. Invalid filters, fields, orders and
    # joins must not cause storage mutation.
    joined = _validate_join_plan(query.get("where"))
    preflight_relations: dict = {RELATION: _PreflightSource()}
    if joined:
        preflight_relations[REFERENCES] = _PreflightLookupSource(REFERENCES)
        preflight_relations[DELIVERIES] = _PreflightLookupSource(DELIVERIES)
    engine.evaluate(preflight_relations, schemas, query,
                    visible=lambda _name, row: row, visibility_id="preflight",
                    max_rows=MAX_ROWS, max_bytes=MAX_BYTES)

    live = (scope_field is not None and scope_field.name in declaration.query_live_indexes
            and _requires_live(user_where))

    # Capture now once for retention housekeeping and first-page view
    # consistency: the first page views as of this instant, while a
    # continuation retains its original view time and housekeeping still uses
    # the current instant. Unlike the delivery readers, do not recover an
    # interrupted append or removal (which could record delivery or wakes).
    # Run the existing bounded retention/reconciliation housekeeping so idle
    # expired facts do not stay query-visible; it records no delivery or wake.
    query_now = _instant(now(), "now")
    with store._locked(no_recovery=True):
        head = _sequence(store, queue, "head.json")
        unpublished = store.root / store._relative(queue, "messages", f"{head + 1:020d}.json")
        if unpublished.exists() or unpublished.is_symlink():
            raise Denied("Queue contains a message beyond its published head")
        if not inspect_retained:
            try:
                migration_done, remaining = store._maintain_operations(declaration, query_now)
                if not migration_done:
                    raise Busy("Queue identity migration is still discovering dependencies")
                if declaration.retain_last is not None:
                    store._retain_last(queue, declaration, remaining)
                else:
                    store._retain(queue, declaration, query_now, remaining)
            except Busy:
                raise
            except Denied:
                raise
            except Exception as exc:
                raise Denied("Queue retention housekeeping failed") from exc
        retention = store._retention(queue, head)
        lower, upper = _seq_window(user_where)
        bounded = upper is not None
        if bounded and (type(upper) is not int
                        or (lower is not None and type(lower) is not int)):
            raise Denied("Corrupt bounded queue query window")
        generation: str | None = store._query_generation(queue) if bounded else None
        fence: int | None = None
        if bounded:
            if type(upper) is not int:
                raise Denied("Corrupt bounded queue query window")
            # Clamp valid negative upper bounds so ``high_water`` is never a
            # negative sequence; the scan below a zero fence is empty.
            fence = min(upper, head)
            if fence < 0:
                fence = 0
        stamp = query_now
        position = key = None
        fence_key: bytes | None = None
        key_ephemeral = False
        if cursor is not None:
            if not isinstance(cursor, str) or len(cursor) > MAX_CURSOR_CHARS:
                raise Denied("Queue query continuation is invalid or stale")
            if bounded:
                # Bounded continuations are sealed with a fence key that never
                # rotates on deliveries or reference updates; the rotating
                # query key is unsuitable and would stale stable windows.
                fence_key = _read_fence_key(store, queue)
                view_time, position, resumed_fence = _open_cursor(fence_key, cursor)
                key = _read_key(store, queue)
                if resumed_fence is None:
                    raise Denied("Queue query continuation is invalid or stale")
                assert resumed_fence is not None
                assert fence is not None
                if resumed_fence > fence:
                    raise Denied("Queue query continuation is invalid or stale")
                if resumed_fence > head:
                    raise Denied("Bounded queue query fence is beyond the queue head")
                fence = resumed_fence
            else:
                key = _read_key(store, queue)
                view_time, position, resumed_fence = _open_cursor(key, cursor)
                if resumed_fence is not None:
                    raise Denied("Queue query continuation is invalid or stale")
            if view_time > stamp:
                raise Denied("Queue query continuation has a future view time")
            stamp = view_time
        view_at = stamp.isoformat()
        visibility_view = [queue, actor, list(declaration.read), view_at]
        if scope_field is not None:
            visibility_view.append([scope, [dataclasses.asdict(declaration.fields[name])
                                            for name in declaration.query_indexes]])
            if declaration.query_live_indexes:
                visibility_view.append(declaration.query_live_indexes)
        audit = tuple(declaration.delivery_audit.get(actor, ()))
        if joined:
            # A reference join can depend on read grants in any queue named
            # by an incoming pointer. Bind the complete configured read view
            # so an ACL change cannot silently alter later pages.
            visibility_view.append(sorted(name for name, item in store.queues.items()
                                          if allows(item.read, actor)))
            # An audited delivery join depends on this queue's audit mapping
            # for the caller; bind it so a config change stales continuations.
            visibility_view.append(list(audit))
        visibility = digest(canonical(visibility_view))
        if joined and key is None:
            # Bind joined-source revisions before evaluation: reuse the
            # per-queue continuation key when present, else generate one now
            # and persist it only if this page returns a continuation.
            key = _read_key(store, queue)
            if key is None:
                key = secrets.token_bytes(32)
                key_ephemeral = True
        lookup_revision = key.hex() if (joined and key is not None) else "preflight"
        index = (store._query_index(queue, create=True)
                 if scope_field is not None else contextlib.nullcontext())
        with index as db:
            candidates = None
            expected_candidates = None
            if scope_field is not None:
                keys = _QueryKeys(db, live)
                if not bounded:
                    epoch = keys.cover(store, declaration, scope_field, head, retention)
                else:
                    assert fence is not None
                    # Pin scoped backfill to the fence so continuation pages do
                    # not read or index appends above it.
                    epoch = keys.cover(store, declaration, scope_field, fence, retention)
                if not bounded:
                    expected_candidates = keys.count(scope_field.name, scope_value)
                else:
                    assert fence is not None
                    low_exclusive = max(retention.seq, (lower - 1) if lower is not None else retention.seq)
                    expected_candidates = keys.count_range(
                        scope_field.name, scope_value, low_exclusive, fence)
                candidates = _Candidates(keys, scope_field, scope_value, epoch)
            author_query = _author_metadata_query(query)
            author_coverage = None
            if (not bounded and not joined and scope_field is None and author_query is not None
                    and head > retention.seq):
                author_coverage = store._author_cover(queue, head, retention)
            if author_coverage is not None and author_coverage >= head:
                # Maintained author candidates answer the exact metadata
                # projection without reading message bodies.
                with store._author_index(queue, create=False) as adb:
                    if adb is None:
                        raise Denied("Queue author index is unavailable")
                    author_source = _AuthorSource(
                        store, queue, author_query, stamp, visibility, head, retention,
                        _AuthorKeys(adb), body_fields)
                    page = engine.evaluate(
                        {RELATION: author_source}, schemas, query,
                        visible=lambda _name, row: row, visibility_id=visibility,
                        max_rows=MAX_ROWS, max_bytes=MAX_BYTES, cursor=position,
                        track_source_count=False)
            else:
                source = _SequenceSource(
                    store, queue, body_fields, include_message, stamp, visibility,
                    head, retention, candidates,
                    lower=lower if bounded else None,
                    fence=fence if bounded else None,
                    generation=generation if bounded else None,
                    metadata_author=author_query if author_coverage is not None else None)
                relations = {RELATION: source}
                if joined:
                    relations[REFERENCES] = _ReferencesSource(store, actor, lookup_revision, visibility)
                    relations[DELIVERIES] = _DeliveriesSource(store, actor, lookup_revision, visibility, audit)
                page = engine.evaluate(relations, schemas, query,
                                       visible=lambda _name, row: row, visibility_id=visibility,
                                       max_rows=MAX_ROWS, max_bytes=MAX_BYTES, cursor=position,
                                       track_source_count=scope_field is not None)
            if scope_field is not None:
                actual_candidates = page.pop("source_count", None)
                if (type(actual_candidates) is not int
                        or actual_candidates < 0
                        or type(expected_candidates) is not int
                        or not isinstance(page.get("pending"), bool)
                        or actual_candidates > expected_candidates
                        or (not page["pending"] and actual_candidates != expected_candidates)):
                    raise Denied("Queue query index is incomplete for its scope")
        if page["next"] is not None:
            if bounded:
                assert fence is not None
                if fence_key is None:
                    fence_key = _read_fence_key(store, queue)
                if fence_key is None:
                    fence_key = secrets.token_bytes(32)
                    atomic_write(store._query_fence_key_path(queue), canonical(fence_key.hex()))
                if joined and key_ephemeral:
                    assert key is not None
                    atomic_write(store._query_key_path(queue), canonical(key.hex()))
                raw = canonical([view_at, page["next"], fence])
                page["next"] = base64.urlsafe_b64encode(raw + _mac(fence_key, raw)).decode("ascii")
            else:
                if not joined:
                    key = key or _read_key(store, queue)
                if key is None:
                    key = secrets.token_bytes(32)
                    atomic_write(store._query_key_path(queue), canonical(key.hex()))
                elif key_ephemeral:
                    atomic_write(store._query_key_path(queue), canonical(key.hex()))
                raw = canonical([view_at, page["next"]])
                page["next"] = base64.urlsafe_b64encode(raw + _mac(key, raw)).decode("ascii")
        for row in page["rows"]:
            row.pop("pruned", None)
            for field, value in list(row.items()):
                if isinstance(value, dt.datetime):
                    row[field] = value.astimezone(dt.timezone.utc).isoformat()
        if bounded:
            assert fence is not None and generation is not None
            assert isinstance(generation, str) and 0 <= fence <= engine.INTEGER_LIMIT
            return {**page, "view_at": view_at, "high_water": fence, "generation": generation}
        return {**page, "view_at": view_at}


def _read_key(store: QueueStore, queue: str) -> bytes | None:
    path = store._query_key_path(queue).relative_to(store.root)
    key = _state(store, path.as_posix())
    if key is None:
        return None
    try:
        if isinstance(key, str) and len(key) == 64:
            raw = bytes.fromhex(key)
            if len(raw) == 32:
                return raw
    except ValueError:
        pass
    raise Denied("Corrupt queue query revision state")


def _read_fence_key(store: QueueStore, queue: str) -> bytes | None:
    path = store._query_fence_key_path(queue).relative_to(store.root)
    key = _state(store, path.as_posix())
    if key is None:
        return None
    try:
        if isinstance(key, str) and len(key) == 64:
            raw = bytes.fromhex(key)
            if len(raw) == 32:
                return raw
    except ValueError:
        pass
    raise Denied("Corrupt queue query fence state")
