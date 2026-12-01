"""Bounded, delivery-independent queries over one authorized queue's sequence files."""
from __future__ import annotations

import base64
import dataclasses
import datetime as dt
import hmac
import secrets
from typing import Iterator

from ..errors import Denied
from ..fs import atomic_write, canonical, digest, loads_finite, now, safe_read
from . import query as engine
from .queues import MAX_MESSAGE_BYTES, QueueStore, _instant

#: Fixed work bounds; only the result limit can be lowered by the caller.
MAX_ROWS = 64
MAX_BYTES = 256 * 1024
MAX_QUERY_BYTES = 16 * 1024
MAX_CURSOR_CHARS = 512
ORDER = (("seq", True),)
RELATION = "messages"
_META = {"seq": "int", "queue": "str", "id": "str", "author": "str",
         "at": "datetime", "deliver_at": "datetime", "replaces": "str",
         "replaced_by": "str", "removed": "bool", "removed_by": "str",
         "removed_at": "datetime", "pruned": "bool"}
_SCALAR = {"string": "text", "integer": "int", "boolean": "bool", "instant": "datetime",
           "digest": "str", "id": "str", "principal": "str"}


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


def _retention_bounds(store: QueueStore, queue: str) -> tuple[int, int]:
    """Strict durable retention progress ``(prefix, scanned)`` for queries.

    ``prefix`` is the contiguous retained prefix; ``scanned`` is the
    high-water of examined sequences. Holes in ``(prefix, scanned]`` without
    removal tombstones are intentional retention holes proven by retention
    progress. Anything else missing fails closed. A corrupt file fails
    closed; callers must not rescan as if it were empty.
    """
    state = _state(store, store._relative(queue, "retain.json"))
    if state is None:
        return (0, 0)
    if (not isinstance(state, dict) or set(state) not in (
            {"seq"}, {"seq", "scanned"}, {"seq", "scanned", "sweep"})):
        raise Denied("Corrupt retained queue boundary")
    prefix = state["seq"]
    scanned = state.get("scanned", prefix)
    sweep = state.get("sweep", prefix + 1 if type(prefix) is int else 1)
    if (type(prefix) is not int or not 0 <= prefix <= engine.INTEGER_LIMIT
            or type(scanned) is not int or not 0 <= scanned <= engine.INTEGER_LIMIT
            or scanned < prefix or type(sweep) is not int
            or not prefix < sweep <= scanned + 1):
        raise Denied("Corrupt retained queue boundary")
    return (prefix, scanned)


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


def _removal_fact(store: QueueStore, queue: str, seq: int) -> dict | None:
    if not store._removed_record_present(queue, seq):
        return None
    fact = store._removed(queue, seq)
    if fact is None:
        raise Denied("Corrupt queue removal fact")
    return fact


@dataclasses.dataclass(frozen=True)
class _SequenceSource:
    """Read under the queue lock, bounded by the evaluator's examined-row budget."""

    store: QueueStore
    queue: str
    body_fields: dict[str, str]
    stamp: dt.datetime
    visibility_id: str
    head: int
    retained: int
    scanned: int
    relation = RELATION
    key = "seq"
    order = ORDER

    @property
    def revision(self) -> str:
        return f"{self.head}:{self.retained}:{self.scanned}"

    def _start(self, after: tuple | None) -> int:
        if after is None:
            return self.head
        if not self.retained < after[0] <= self.head:
            raise Denied("Query continuation is outside the retained queue")
        return after[0] - 1

    def has_after(self, after: tuple | None) -> bool:
        return self._start(after) > self.retained

    def iter_after(self, after: tuple | None) -> Iterator[dict]:
        for seq in range(self._start(after), self.retained, -1):
            yield self._row(seq)

    def _row(self, seq: int) -> dict:
        message = self.store._message(self.queue, seq)
        row = dict.fromkeys(_META)
        row.update(seq=seq, queue=self.queue, removed=message is None, pruned=False)
        body = {}
        if message is None:
            fact = _removal_fact(self.store, self.queue, seq)
            if fact is not None:
                row.update(id=fact.get("id"), removed_by=fact["by"],
                           removed_at=_instant(fact["at"], "removal time"))
            elif self.retained < seq <= self.scanned:
                # Intentionally retention-pruned: proven by the bounded
                # scanned high-water, counted as an examined candidate but
                # never matching, so pagination skips it without rescanning
                # and without unbounded per-message state.
                row.update(pruned=True)
            else:
                raise Denied(f"Unexplained queue sequence gap at {seq}")
        else:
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
        for name, kind in self.body_fields.items():
            value = body.get(name)
            row[f"body.{name}"] = (_instant(value, name)
                                   if kind == "datetime" and value is not None else value)
        return row


def _mac(key: bytes, raw: bytes) -> bytes:
    return hmac.digest(key, b"queue-query-v1\0" + raw, "sha256")


def _open_cursor(key: bytes | None, cursor: str) -> tuple:
    try:
        raw = base64.b64decode(cursor, altchars=b"-_", validate=True)
        data, mac = raw[:-32], raw[-32:]
        if (key is not None and hmac.compare_digest(mac, _mac(key, data))
                and base64.urlsafe_b64encode(raw).decode("ascii") == cursor):
            stamp, position = loads_finite(data)
            return _instant(stamp, "cursor view time"), position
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


def query_queue(store: QueueStore, queue: str, actor: str, *, query: dict,
                cursor: str | None = None) -> dict:
    declaration = store._grant(queue, actor, write=False)
    try:
        if len(canonical(query)) > MAX_QUERY_BYTES:
            raise Denied("Queue query exceeds its input byte bound")
    except (TypeError, ValueError, RecursionError) as exc:
        raise Denied("Queue query must be bounded JSON") from exc
    query = {"relation": RELATION, "order": [{"field": f, "desc": d} for f, d in ORDER],
             "limit": MAX_ROWS, **query}
    if type(query["limit"]) is not int or not 1 <= query["limit"] <= MAX_ROWS:
        raise Denied(f"Queue query limit must be from 1 to {MAX_ROWS}")
    if _mentions_pruned(query):
        raise Denied("Queue query field 'pruned' is reserved")
    if cursor is not None and (not isinstance(cursor, str) or len(cursor) > MAX_CURSOR_CHARS):
        raise Denied("Queue query continuation is invalid or stale")
    body_fields = {name: _SCALAR[f.type] for name, f in declaration.fields.items() if f.type in _SCALAR}
    fields = {**_META, **{f"body.{name}": kind for name, kind in body_fields.items()}}
    schema = engine.Relation(RELATION, fields, key="seq",
                             nullable=frozenset(fields) - {"seq", "queue", "removed", "pruned"},
                             row_bytes=MAX_MESSAGE_BYTES)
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

    # Compile and validate the entire supported query plan before taking the
    # queue lock or running retention housekeeping. Invalid filters, fields,
    # orders and joins must not cause storage mutation.
    engine.evaluate({RELATION: _PreflightSource()}, {RELATION: schema}, query,
                    visible=lambda _name, row: row, visibility_id="preflight",
                    max_rows=MAX_ROWS, max_bytes=MAX_BYTES)

    # Capture now once for retention housekeeping and first-page view
    # consistency: the first page views as of this instant, while a
    # continuation retains its original view time and housekeeping still uses
    # the current instant. Unlike the delivery readers, do not recover an
    # interrupted append or removal (which could record delivery or wakes).
    # Run the existing bounded retention/reconciliation housekeeping so idle
    # expired facts do not stay query-visible; it records no delivery or wake.
    query_now = _instant(now(), "now")
    with store._locked(no_recovery=True):
        try:
            if declaration.retain_last is not None:
                store._retain_last(queue, declaration)
            else:
                store._retain(queue, declaration, query_now)
        except Denied:
            raise
        except Exception as exc:
            raise Denied("Queue retention housekeeping failed") from exc
        head = _sequence(store, queue, "head.json")
        retained, scanned = _retention_bounds(store, queue)
        if retained > head or scanned > head or scanned < retained:
            raise Denied("Corrupt retained queue boundary")
        unpublished = store.root / store._relative(queue, "messages", f"{head + 1:020d}.json")
        if unpublished.exists() or unpublished.is_symlink():
            raise Denied("Queue contains a message beyond its published head")
        stamp = query_now
        position = key = None
        if cursor is not None:
            key = _read_key(store, queue)
            view_time, position = _open_cursor(key, cursor)
            if view_time > stamp:
                raise Denied("Queue query continuation has a future view time")
            stamp = view_time
        view_at = stamp.isoformat()
        visibility = digest(canonical([queue, actor, declaration.read, view_at]))
        source = _SequenceSource(store, queue, body_fields, stamp, visibility, head, retained, scanned)
        page = engine.evaluate({RELATION: source}, {RELATION: schema}, query,
                               visible=lambda _name, row: row, visibility_id=visibility,
                               max_rows=MAX_ROWS, max_bytes=MAX_BYTES, cursor=position)
        if page["next"] is not None:
            key = key or _read_key(store, queue)
            if key is None:
                key = secrets.token_bytes(32)
                atomic_write(store._query_key_path(queue), canonical(key.hex()))
            raw = canonical([view_at, page["next"]])
            page["next"] = base64.urlsafe_b64encode(raw + _mac(key, raw)).decode("ascii")
        for row in page["rows"]:
            row.pop("pruned", None)
            for field, value in list(row.items()):
                if isinstance(value, dt.datetime):
                    row[field] = value.astimezone(dt.timezone.utc).isoformat()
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
