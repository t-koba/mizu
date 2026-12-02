"""Declared message queues: authenticated append, delivery facts, refs and retention.

Layout under the project root:
  queues/<queue>/messages/<seq:020d>.json  immutable messages, create-only
  queues/<queue>/head.json                 last assigned sequence (derived)
  queues/<queue>/delivery/<seq:020d>/<principal>.json  create-only delivery facts
  queues/<queue>/skip/<principal>.json     derived delivered runs and deadline gates
  queues/delivery-migration.json           one-time cursor/woken conversion marker
  queues/<queue>/retain.json               prefix, scan, sweep and revision, with bounded
                                           legacy migration or marker compaction progress
  queues/<queue>/pruned/<seq:020d>.json    exact prune fact, retired with the prefix
  queues/<queue>/replaced/<seq:020d>.json  derived: the id of the message that replaced <seq>
  queues/<queue>/removed/<seq:020d>.json   derived: who removed <seq> and when
  queues/<queue>/query-key.json           lazy continuation key, retired before message,
                                           incoming-reference or delivery-view changes
  queues/ids/<id>.json                     global id -> (queue, seq); a generated id retires
                                         with its message, a caller id stays a tombstone
  queues/refs/<id>/to.json                 bounded {id, queue, seq, author} pointers to referrers;
                                           legacy pointers may omit author, which is unknown
  queues/intent.json                       one in-flight append/removal (crash recovery)
  queues/retire/<id>.json                  durable retirement intent naming a removed
                                           message's outgoing refs and generated-id
                                           fact, finished by a bounded retention pass
  locks/queues.lock                        serialises writes
  wake/<role>                              touched on a due append or a declared
                                           removal wake for a reader of the message

Trust: queue declarations are operator configuration; writers supply only a
body and are bound to an authenticated principal by the caller. Validation is
fail-closed and carries no queue name, role name or message meaning. Message
files are create-only and complete; the queue lock serialises writes and the
bounded retention that appends and reads may run, completing an interrupted
queue operation before another read or write. An explicit removal first records
a shared operation intent; recovery writes its removal fact and id tombstone,
then unlinks the body and touches captured wakes. The per-message retirement
intent makes delivery, skip and ref cleanup replayable, and unlinks a pointer
only when its body is gone and the pointer still matches the generated id
named by that intent. Explicit removals keep their id tombstone and removal
fact.
"""
from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import itertools
import os
import re
import secrets
from pathlib import Path
from types import MappingProxyType
from typing import Any, Iterator, Mapping, Sequence

from ..errors import Busy, ConfigError, Denied
from ..fs import atomic_write, canonical, identifier, loads_finite, lock, mkdir, now as clock, safe_read, sync_dir

#: Mechanism bounds: one MiB body (docs/kernel.md), pages of 64 capped at 512,
#: bounded reference indexes and retention work per append/read.
MAX_BODY_BYTES = 1024 * 1024
MAX_MESSAGE_BYTES = 1024 * 1024 + 65536
PAGE_MAX = 512
PAGE_DEFAULT = 64
MAX_REFS = 512
MAX_RETENTION_SCAN = 256
#: Retirement intents reconciled per retention pass, never unbounded storage.
MAX_RETIRE_RECONCILE = MAX_RETENTION_SCAN
MAX_RETAIN_LAST = 64
DELIVERY_MAX_PRINCIPALS = 512
DEFAULT_RETAIN_DAYS = 30
INTEGER_LIMIT = (1 << 63) - 1
#: Queue and field names: lowercase identifiers.
NAME = re.compile(r"[a-z][a-z0-9_-]{0,62}\Z")

#: Queue principals include the role wildcard; an actor is always concrete.
PRINCIPAL = re.compile(r"(?:role:(?:\*|[a-z][a-z0-9_-]{0,62})|host|operator)\Z")
#: Authority lists also accept the message author; it is never an actor.
AUTHORITY = re.compile(r"(?:author|role:(?:\*|[a-z][a-z0-9_-]{0,62})|host|operator)\Z")
_ID = re.compile(r"[0-9a-f]{32}\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_DELIVERY_KEYS = frozenset({"unit", "at"})
_REMOVED_KEYS = frozenset({"by", "at", "id"})
#: Facts written before the id was carried inline; pointer lookup is a fallback.
_LEGACY_REMOVED_KEYS = frozenset({"by", "at"})
_SKIP_KEYS = frozenset({"runs", "gates"})
_SKIP_UNTIL_KEYS = frozenset({"runs", "gates", "until"})
_RETIRE_KEYS = frozenset({"id", "queue", "seq", "id_generated", "refs", "pruned"})
_RETENTION_KEYS = frozenset({"seq", "scanned", "sweep", "revision", "legacy_scanned",
                             "legacy_next", "compact_from"})
# Prior versions wrote intents without outgoing refs; accept them so an
# interrupted removal survives an upgrade and its pointer still retires.
_LEGACY_RETIRE_KEYS = frozenset({"id", "queue", "seq", "id_generated"})
_DELIVERY_UNIT_MAX = 128
_TYPES = ("string", "integer", "boolean", "instant", "digest", "id", "principal", "list")
_FIELD_KEYS = frozenset({"type", "required", "max", "min", "values", "item", "max_items"})


def _unique_retention_keys(pairs: list[tuple[str, Any]]) -> dict:
    state = dict(pairs)
    if len(state) != len(pairs):
        raise ValueError("Duplicate queue retention key")
    return state


def _keys(table: Any, allowed: frozenset[str], where: str) -> None:
    if not isinstance(table, Mapping):
        raise ConfigError(f"{where} must be a table")
    unknown = set(table) - allowed
    if unknown:
        raise ConfigError(f"Unknown keys in {where}: {', '.join(sorted(unknown))}")


def _name(value: Any, where: str) -> str:
    if not isinstance(value, str) or not NAME.fullmatch(value):
        raise ConfigError(f"{where} must be a lowercase identifier")
    return value


def _principals(value: Any, where: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not value:
        raise ConfigError(f"{where} must be a non-empty list of principals")
    result = []
    for item in value:
        if not isinstance(item, str) or not PRINCIPAL.fullmatch(item):
            raise ConfigError(f"{where}: invalid principal {item!r}")
        result.append(item)
    if len(set(result)) != len(result):
        raise ConfigError(f"{where} has duplicates")
    return tuple(result)


def _authorities(value: Any, where: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ConfigError(f"{where} must be a list of authorities")
    result = []
    for item in value:
        if not isinstance(item, str) or not AUTHORITY.fullmatch(item):
            raise ConfigError(f"{where}: invalid authority {item!r}")
        result.append(item)
    if len(set(result)) != len(result):
        raise ConfigError(f"{where} has duplicates")
    return tuple(result)


def _bound(value: Any, where: str, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ConfigError(f"{where} must be an integer from {low} to {high}")
    return value


@dataclasses.dataclass(frozen=True)
class QueueField:
    name: str
    type: str
    required: bool = False
    max: int | None = None
    min: int | None = None
    values: tuple[str, ...] = ()
    item: "QueueField | None" = None
    max_items: int = 0

    def validate(self, value: Any) -> Any:
        """Return the value if it conforms to the declaration, else refuse it."""
        where = f"field {self.name}"
        if value is None:
            if self.required:
                raise Denied(f"{where} is required")
            return None
        if self.type == "string":
            if not isinstance(value, str) or len(value) > (self.max or MAX_BODY_BYTES):
                raise Denied(f"{where} exceeds its declared string bound")
            if self.values and value not in self.values:
                raise Denied(f"{where} must be one of {', '.join(self.values)}")
        elif self.type == "integer":
            if (type(value) is not int or (self.min is not None and value < self.min)
                    or (self.max is not None and value > self.max)):
                raise Denied(f"{where} must be an integer within its declared bounds")
        elif self.type == "boolean":
            if type(value) is not bool:
                raise Denied(f"{where} must be a boolean")
        elif self.type == "instant":
            _instant(value, where)
        elif self.type == "digest":
            if not isinstance(value, str) or not _DIGEST.fullmatch(value):
                raise Denied(f"{where} must be 64 lowercase hex characters")
        elif self.type == "id":
            _id(value, where)
        elif self.type == "principal":
            if not isinstance(value, str) or not PRINCIPAL.fullmatch(value):
                raise Denied(f"{where} must be a principal")
        elif self.type == "list":
            if not isinstance(value, list) or len(value) > self.max_items:
                raise Denied(f"{where} must be a list of at most {self.max_items} items")
            assert self.item is not None
            return [self.item.validate(item) for item in value]
        return value


@dataclasses.dataclass(frozen=True)
class Queue:
    name: str
    write: tuple[str, ...]
    read: tuple[str, ...]
    wake: tuple[str, ...] = ()
    retain_days: int = DEFAULT_RETAIN_DAYS
    retain_last: int | None = None
    fields: Mapping[str, QueueField] = dataclasses.field(default_factory=dict)
    replace: tuple[str, ...] = ("author",)
    remove: tuple[str, ...] = ()
    remove_wake: bool = False


def _field(name: str, raw: Any, where: str, *, nested: bool = False) -> QueueField:
    _keys(raw, _FIELD_KEYS, where)
    kind = raw.get("type")
    if kind not in _TYPES or (nested and kind == "list"):
        raise ConfigError(f"{where}.type must be one of {', '.join(_TYPES)}")
    required = raw.get("required", False)
    if type(required) is not bool:
        raise ConfigError(f"{where}.required must be a boolean")
    spec: dict[str, Any] = {"name": name, "type": kind, "required": required}
    if kind == "list":
        if "item" not in raw or "max_items" not in raw:
            raise ConfigError(f"{where} needs item and max_items")
        spec["item"] = _field(name, raw["item"], f"{where}.item", nested=True)
        spec["max_items"] = _bound(raw["max_items"], f"{where}.max_items", 1, MAX_REFS)
    elif {"item", "max_items"} & set(raw):
        raise ConfigError(f"{where}: item and max_items apply to lists only")
    if "max" in raw:
        if kind not in ("string", "integer"):
            raise ConfigError(f"{where}.max applies to strings and integers only")
        spec["max"] = _bound(raw["max"], f"{where}.max", 1,
                             MAX_BODY_BYTES if kind == "string" else INTEGER_LIMIT)
    if "min" in raw:
        if kind != "integer":
            raise ConfigError(f"{where}.min applies to integers only")
        spec["min"] = _bound(raw["min"], f"{where}.min", -INTEGER_LIMIT, INTEGER_LIMIT)
    if "values" in raw:
        if kind != "string":
            raise ConfigError(f"{where}.values applies to strings only")
        values = raw["values"]
        if (not isinstance(values, list) or not values
                or any(not isinstance(v, str) or not v or "\x00" in v for v in values)
                or len(set(values)) != len(values)):
            raise ConfigError(f"{where}.values must be a non-empty list of distinct strings")
        spec["values"] = tuple(values)
    return QueueField(**spec)


def parse_queues(raw: Any) -> Mapping[str, Queue]:
    """Validate deployment-declared queues; refuse the whole set on any error."""
    if not isinstance(raw, Mapping):
        raise ConfigError("queues must be a table")
    result = {}
    for name, spec in raw.items():
        where = f"queues.{name}"
        _name(name, where)
        _keys(spec, frozenset({"write", "read", "wake", "retain_days", "retain_last",
                               "schema", "replace", "remove", "remove_wake"}), where)
        write = _principals(spec.get("write"), f"{where}.write")
        read = _principals(spec.get("read"), f"{where}.read")
        wake = _principals(spec["wake"], f"{where}.wake") if "wake" in spec else ()
        replace = (_authorities(spec["replace"], f"{where}.replace")
                   if "replace" in spec else ("author",))
        remove = _authorities(spec["remove"], f"{where}.remove") if "remove" in spec else ()
        remove_wake = spec.get("remove_wake", False)
        if type(remove_wake) is not bool:
            raise ConfigError(f"{where}.remove_wake must be a boolean")
        if remove_wake and not wake:
            raise ConfigError(f"{where}.remove_wake needs a non-empty wake list")
        # Wake files are named for one concrete role. A wildcard or a
        # non-role principal cannot name one, so refuse it rather than
        # silently never waking anybody.
        for principal in wake:
            if (principal == "role:*" or not principal.startswith("role:")
                    or not allows(read, principal)):
                raise ConfigError(f"{where}.wake must name concrete reader roles")
        retain_last = None
        if "retain_last" in spec:
            if "retain_days" in spec:
                raise ConfigError(f"{where}: retain_days and retain_last are alternatives")
            retain_last = _bound(spec["retain_last"], f"{where}.retain_last", 1, MAX_RETAIN_LAST)
            if wake:
                raise ConfigError(f"{where}.retain_last cannot be combined with wake")
        days = spec.get("retain_days", DEFAULT_RETAIN_DAYS)
        if type(days) is not int or days < 1:
            raise ConfigError(f"{where}.retain_days must be a positive integer")
        try:
            dt.timedelta(days=days)
        except OverflowError:
            raise ConfigError(f"{where}.retain_days is out of range") from None
        schema = spec.get("schema", {})
        if not isinstance(schema, Mapping):
            raise ConfigError(f"{where}.schema must be a table")
        fields = {_name(_key, f"{where}.schema"): _field(_key, value, f"{where}.schema.{_key}")
                  for _key, value in schema.items()}
        result[name] = Queue(name=name, write=write, read=read, wake=wake, retain_days=days,
                             retain_last=retain_last, fields=MappingProxyType(fields),
                             replace=replace, remove=remove, remove_wake=remove_wake)
    return MappingProxyType(result)


def allows(principals: tuple[str, ...], actor: str) -> bool:
    """Whether a principal tuple grants access to one concrete authenticated actor."""
    return actor in principals or ("role:*" in principals and actor.startswith("role:"))


def allows_authority(principals: tuple[str, ...], actor: str, author: Any) -> bool:
    """Whether an authority list grants ``actor`` over a message by ``author``."""
    return ("author" in principals and actor == author) or allows(principals, actor)


def _instant(value: Any, where: str) -> dt.datetime:
    if not isinstance(value, str) or len(value) > 64:
        raise Denied(f"{where} must be an aware ISO time")
    try:
        parsed = dt.datetime.fromisoformat(value)
    except ValueError:
        parsed = None
    if parsed is None or parsed.tzinfo is None:
        raise Denied(f"{where} must be an aware ISO time")
    return parsed


def _valid_gates(raw_gates: Any, runs: Sequence[tuple[int, int]], head: int, *,
                 parse: bool) -> list[tuple[int, str, dt.datetime | None]] | None:
    """Validate sorted gates against sorted runs with one forward cursor.

    ``runs`` holds sorted, non-overlapping ``(start, end)`` delivered ranges.
    Return ``(seq, deadline, parsed)`` for each gate (``parsed`` is None when
    ``parse`` is false), or None when a gate is malformed, out of order, past
    the head or outside every run. Work is linear in gates plus runs, never
    their product, however fragmented the delivered suffix is.
    """
    checked: list[tuple[int, str, dt.datetime | None]] = []
    previous, cursor, total = 0, 0, len(runs)
    for item in raw_gates:
        if (not isinstance(item, list) or len(item) != 2
                or type(item[0]) is not int or type(item[1]) is not str
                or item[0] <= previous or item[0] > head):
            return None
        seq = item[0]
        while cursor < total and runs[cursor][1] < seq:
            cursor += 1
        if cursor >= total or runs[cursor][0] > seq:
            return None
        parsed = None
        if parse:
            try:
                parsed = _instant(item[1], "deliver_at")
            except Denied:
                return None
        checked.append((seq, item[1], parsed))
        previous = seq
    return checked


def _id(value: Any, where: str) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise Denied(f"{where} must be a 32-hex id")
    return value


@dataclasses.dataclass(frozen=True)
class _Retention:
    seq: int = 0
    scanned: int = 0
    sweep: int = 1
    revision: int = 0
    legacy_scanned: int | None = None
    legacy_next: int | None = None
    compact_from: int | None = None


class QueueStore:
    def __init__(self, root: Path, queues: Mapping[str, Queue]):
        self.root = Path(root)
        self.queues = dict(queues)

    # -- helpers -----------------------------------------------------------------------------
    def _decl(self, queue: Any) -> Queue:
        if not isinstance(queue, str) or queue not in self.queues:
            raise Denied(f"Undeclared queue {queue!r}")
        return self.queues[queue]

    @staticmethod
    def _actor(actor: Any) -> str:
        if (not isinstance(actor, str) or not PRINCIPAL.fullmatch(actor)
                or actor == "role:*"):
            raise Denied("Invalid actor principal")
        return actor

    def _grant(self, queue: Any, actor: Any, *, write: bool) -> Queue:
        declaration, actor = self._decl(queue), self._actor(actor)
        principals = declaration.write if write else declaration.read
        if not allows(principals, actor):
            raise Denied(f"{actor} may not {'write to' if write else 'read'} {declaration.name}")
        return declaration

    def _relative(self, *parts: str) -> str:
        return "/".join(("queues", *parts))

    def _query_key_path(self, queue: str) -> Path:
        return self.root / self._relative(queue, "query-key.json")

    def _invalidate_query_key(self, queue: str) -> None:
        """Retire issued continuations before changing joined views.

        The per-queue continuation key doubles as the joined-source revision
        token for ``queue_query`` (see ``kernel.queue_query``). Any mutation
        to that queue's incoming-reference index or to its delivery facts
        must retire the key first, so a later page cannot replay on a changed
        view. Missing keys are normal; a crash between invalidation and the
        mutation stays stale-safe.
        """
        path = self._query_key_path(queue)
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        else:
            sync_dir(path.parent)

    def _body(self, declaration: Queue, body: Any) -> dict:
        if not isinstance(body, Mapping) or any(not isinstance(key, str) for key in body):
            raise Denied("body must be a JSON object")
        try:
            if len(canonical(body)) > MAX_BODY_BYTES:
                raise Denied("body exceeds its size bound")
        except (TypeError, ValueError, RecursionError) as exc:
            raise Denied("body must be a JSON object") from exc
        if not declaration.fields:
            return dict(body)
        unknown = set(body) - set(declaration.fields)
        if unknown:
            raise Denied(f"Undeclared fields in body: {', '.join(sorted(unknown))}")
        values = {}
        for name, field in declaration.fields.items():
            if name in body:
                values[name] = field.validate(body[name])
            elif field.required:
                raise Denied(f"field {name} is required")
        return values

    def _refs(self, refs: Any) -> tuple[str, ...]:
        if refs is None:
            return ()
        if not isinstance(refs, (list, tuple)) or len(refs) > MAX_REFS:
            raise Denied("refs must be a bounded list of message ids")
        return tuple(_id(ref, "reference") for ref in refs)

    def _check_refs(self, refs: tuple[str, ...], actor: str) -> None:
        for ref in refs:
            target = self._message_by_id(ref)
            if target is None or not allows(self._decl(target["queue"]).read, actor):
                raise Denied(f"Reference {ref} is not a message the actor may read")

    @contextlib.contextmanager
    def _locked(self, *, migrate: bool = True, no_recovery: bool = False) -> Iterator[None]:
        # Normal queue operations recover intents and optionally migrate legacy
        # cursors. A non-consuming query refuses pending intents because replay
        # may record delivery; its bounded retention housekeeping runs under
        # this same lock without recovering that intent.
        mkdir(self.root / "locks")
        with lock(self.root / "locks" / "queues.lock"):
            if no_recovery:
                # Recovery of a pending append may write delivery facts.
                intent = self.root / self._relative("intent.json")
                if intent.exists() or intent.is_symlink():
                    raise Busy("Queue mutation awaits recovery")
            else:
                self._recover()
                if migrate:
                    self._migrate_cursors()
            yield

    # -- writing -----------------------------------------------------------------------------
    def _stored_head(self, queue: str) -> int:
        stored = self._optional_json(self._relative(queue, "head.json"))
        value = stored.get("seq") if isinstance(stored, Mapping) else None
        return value if type(value) is int and value >= 0 else 0

    def _head(self, queue: str) -> int:
        seq = self._stored_head(queue)
        # The head is derived: a crash after a message file and before the head
        # moves forward must not open a gap in the per-queue sequence.
        while (self.root / self._relative(queue, "messages", f"{seq + 1:020d}.json")).exists():
            seq += 1
        return seq

    def _read_json(self, name: str) -> Any:
        return loads_finite(safe_read(self.root, name, MAX_MESSAGE_BYTES))

    def _optional_json(self, name: str) -> Any | None:
        """Absent files (including absent parents) are normal; unsafe ones are not."""
        path = self.root / name
        if not path.exists():
            return None
        try:
            return self._read_json(name)
        except Denied:
            if path.exists():
                raise
            return None

    def _message(self, queue: str, seq: int) -> dict | None:
        name = self._relative(queue, "messages", f"{seq:020d}.json")
        try:
            (self.root / name).lstat()
        except FileNotFoundError:
            return None
        message = self._read_json(name)
        if (not isinstance(message, Mapping) or message.get("queue") != queue
                or type(message.get("seq")) is not int or message["seq"] != seq):
            raise Denied("Corrupt queue message")
        return dict(message)

    def _id_pointer(self, message_id: str) -> dict | None:
        message_id = _id(message_id, "message id")
        pointer = self._optional_json(self._relative("ids", f"{message_id}.json"))
        if pointer is None:
            return None
        if not isinstance(pointer, Mapping):
            raise Denied("Corrupt message id index")
        queue, seq = pointer.get("queue"), pointer.get("seq")
        if (not isinstance(queue, str) or queue not in self.queues
                or type(seq) is not int or seq < 1):
            raise Denied("Corrupt message id index")
        return dict(pointer)

    def _message_by_id(self, message_id: str) -> dict | None:
        pointer = self._id_pointer(message_id)
        if pointer is None:
            return None
        return self._message(pointer["queue"], pointer["seq"])

    def _replaced_path(self, queue: str, seq: int) -> Path:
        return self.root / self._relative(queue, "replaced", f"{seq:020d}.json")

    def _replaced_by(self, queue: str, seq: int) -> str | None:
        """The id of the message that replaced ``seq``, or None; corrupt facts fail closed."""
        stored = self._optional_json(self._relative(queue, "replaced", f"{seq:020d}.json"))
        if stored is None:
            return None
        if not isinstance(stored, Mapping) or set(stored) != {"by"}:
            raise Denied("Corrupt replacement record")
        return _id(stored["by"], "replacement id")

    def _removed_record_present(self, queue: str, seq: int) -> bool:
        """Distinguish an absent removal fact from a present corrupt one."""
        path = self.root / self._relative(queue, "removed", f"{seq:020d}.json")
        try:
            path.lstat()
        except FileNotFoundError:
            return False
        return True

    def _removed(self, queue: str, seq: int) -> dict | None:
        """A validated removal fact, or None; corrupt facts license nothing."""
        name = self._relative(queue, "removed", f"{seq:020d}.json")
        try:
            stored = self._optional_json(name)
        except (Denied, ValueError, RecursionError):
            return None
        if not isinstance(stored, Mapping) or set(stored) not in (
                _REMOVED_KEYS, _LEGACY_REMOVED_KEYS):
            return None
        by, at = stored["by"], stored["at"]
        if (not isinstance(by, str) or not PRINCIPAL.fullmatch(by) or by == "role:*"):
            return None
        try:
            _instant(at, "removal time")
            fact = {"by": by, "at": at}
            if "id" in stored:
                fact["id"] = _id(stored["id"], "removed message id")
            return fact
        except Denied:
            return None

    def _retention_json(self, name: str, error: str) -> dict | None:
        try:
            (self.root / name).lstat()
        except FileNotFoundError:
            return None
        try:
            stored = loads_finite(safe_read(self.root, name, 512), object_pairs_hook=_unique_retention_keys)
            if isinstance(stored, dict):
                return stored
        except (Denied, ValueError, RecursionError):
            pass
        raise Denied(error)

    def _retention(self, queue: str, head: int | None = None) -> _Retention:
        """Validate the same progress for readers, retention and query."""
        error = "Corrupt retained queue boundary"
        stored = self._retention_json(self._relative(queue, "retain.json"), error)
        if stored is None:
            return _Retention()
        keys = set(stored)
        old = keys in ({"seq"}, {"seq", "scanned"}, {"seq", "scanned", "sweep"})
        if not old and (not {"seq", "scanned", "revision"} <= keys
                        or keys - _RETENTION_KEYS):
            raise Denied(error)
        if any(type(value) is not int for value in stored.values()):
            raise Denied(error)
        prefix = stored["seq"]
        scanned = stored.get("scanned", prefix)
        if head is None:
            head = self._stored_head(queue)
        sweep = stored.get("sweep", prefix + 1)
        if (not 0 <= prefix <= scanned <= min(head, INTEGER_LIMIT)
                or not prefix < sweep <= scanned + 1):
            raise Denied(error)
        if old:
            return _Retention(prefix, scanned, sweep,
                              legacy_scanned=scanned if scanned > prefix else None,
                              legacy_next=prefix + 1 if scanned > prefix else None)
        state = _Retention(**{**stored, "sweep": sweep})
        if (not 1 <= state.revision <= INTEGER_LIMIT
                or (state.legacy_scanned is None) != (state.legacy_next is None)
                or (state.legacy_next is not None
                    and (state.legacy_scanned != scanned
                         or not prefix < state.legacy_next <= scanned
                         or state.compact_from is not None))
                or (state.compact_from is not None
                    and not max(1, prefix - MAX_RETENTION_SCAN + 1) <= state.compact_from <= prefix)):
            raise Denied(error)
        return state

    def _write_retention(self, queue: str, state: _Retention, **changes) -> _Retention:
        """Publish progress, or reserve a new revision before a marker mutation."""
        state = dataclasses.replace(state, revision=state.revision + 1, **changes)
        if state.revision > INTEGER_LIMIT:
            raise Denied("Queue retention revision exhausted")
        stored = {key: value for key, value in vars(state).items() if value is not None}
        if state.sweep == state.seq + 1:
            del stored["sweep"]
        atomic_write(self.root / self._relative(queue, "retain.json"), canonical(stored))
        return state

    def _pruned_name(self, queue: str, seq: int) -> str:
        name = self._relative(queue, "pruned", f"{seq:020d}.json")
        directory = (self.root / name).parent
        if directory.is_symlink() or (directory.exists() and not directory.is_dir()):
            raise Denied("Corrupt queue pruned directory")
        return name

    def _pruned(self, queue: str, seq: int) -> bool:
        error = "Corrupt queue pruned marker"
        stored = self._retention_json(self._pruned_name(queue, seq), error)
        if stored is None:
            return False
        if set(stored) != {"seq"} or type(stored["seq"]) is not int or stored["seq"] != seq:
            raise Denied(error)
        return True

    def _record_pruned(self, queue: str, seq: int) -> bool:
        state = self._retention(queue)
        marker = self.root / self._pruned_name(queue, seq)
        if not self._pruned(queue, seq):
            self._write_retention(queue, state)
            atomic_write(marker, canonical({"seq": seq}), exclusive=True)
        else:
            # A previous write may have stopped after rename but before sync.
            sync_dir(marker.parent)
        sync_dir(marker.parent.parent)  # persist the pruned directory itself
        return seq <= state.seq

    def _forget_pruned(self, queue: str, start: int, stop: int) -> None:
        """Unlink only the known range; replay it until directory sync succeeds."""
        for seq in range(start, stop + 1):
            if self._pruned(queue, seq):
                (self.root / self._pruned_name(queue, seq)).unlink()
        directory = self.root / self._relative(queue, "pruned")
        if directory.exists():
            sync_dir(directory)

    def _finish_compaction(self, queue: str, state: _Retention) -> _Retention:
        self._forget_pruned(queue, state.compact_from, state.seq)
        return self._write_retention(queue, state, compact_from=None)

    def _finish_retention(self, queue: str, prefix: int, scanned: int, sweep: int) -> None:
        state = self._retention(queue)  # marker writes may have advanced the revision
        if prefix > state.seq:
            directory = self.root / self._relative(queue, "messages")
            if directory.exists():
                sync_dir(directory)  # all observed holes must survive the prefix commit
            state = self._write_retention(queue, state, seq=prefix, scanned=scanned,
                                          sweep=sweep, compact_from=state.seq + 1)
            self._finish_compaction(queue, state)
        elif (scanned, sweep) != (state.scanned, state.sweep):
            self._write_retention(queue, state, scanned=scanned, sweep=sweep)

    def _prepare_retention(self, queue: str, head: int) -> tuple[_Retention, int]:
        state = self._retention(queue, head)
        if state.compact_from is not None:
            # Re-publish the bounded range before unlink: the previous write
            # may have stopped after replacement, before directory sync.
            return self._finish_compaction(queue, self._write_retention(queue, state)), 0
        if state.legacy_next is not None:
            if state.revision == 0:
                state = self._write_retention(queue, state)  # capture the old boundary
            stop = min(state.legacy_scanned, state.legacy_next + MAX_RETENTION_SCAN - 1)
            for seq in range(state.legacy_next, stop + 1):
                if self._message(queue, seq) is not None or self._removed(queue, seq) is not None:
                    continue
                if self._removed_record_present(queue, seq):
                    raise Denied("Corrupt queue removal fact")
                self._record_pruned(queue, seq)
            done = stop == state.legacy_scanned
            state = self._write_retention(queue, self._retention(queue, head),
                                          legacy_scanned=None if done else state.legacy_scanned,
                                          legacy_next=None if done else stop + 1)
            return state, 0
        # Share the sequence budget with recovery, leaving forward work even
        # if some retirement intents cannot yet be reconciled.
        reconciled = self._reconcile_retirements(min(MAX_RETIRE_RECONCILE, MAX_RETENTION_SCAN // 2))
        if reconciled:
            state = self._retention(queue, head)
        return state, MAX_RETENTION_SCAN - reconciled

    def _proven_gap(self, queue: str, seq: int) -> bool:
        if self._removed_record_present(queue, seq):
            return self._removed(queue, seq) is not None
        return self._pruned(queue, seq)

    def _removed_ids(self, queue: str) -> dict[tuple[str, int], str]:
        """Id pointers naming a seq, keyed by ``(queue, seq)``.

        A removal fact is keyed by sequence and carries no id, so the id index
        is the only record that can name a removed message in a history page.
        Unusable pointers name nothing. This scan runs only when a history
        read has already found a removal fact, never for an ordinary read.
        """
        found: dict[tuple[str, int], str] = {}
        directory = self.root / self._relative("ids")
        if not directory.exists():
            return found
        if directory.is_symlink() or not directory.is_dir():
            raise Denied("Corrupt id index directory")
        for path in directory.glob("*.json"):
            if not _ID.fullmatch(path.stem):
                continue
            try:
                pointer = self._id_pointer(path.stem)
            except (Denied, ValueError, RecursionError):
                continue
            if pointer is not None:
                found[(pointer["queue"], pointer["seq"])] = path.stem
        return found

    def _removed_view(self, message_id: str, actor: str) -> dict | None:
        """The minimal view of an authorized removal, or None when unresolved."""
        pointer = self._id_pointer(message_id)
        if pointer is None:
            return None
        queue, seq = pointer["queue"], pointer["seq"]
        fact = self._removed(queue, seq)
        if fact is None or not allows(self._decl(queue).read, actor):
            return None
        return {"id": message_id, "seq": seq, "queue": queue, "removed": fact}

    def _view(self, message: dict) -> dict:
        """A returned message, carrying ``replaced_by`` once a later message replaced it."""
        by = self._replaced_by(message["queue"], message["seq"])
        return message if by is None else {**message, "replaced_by": by}

    def _awaits(self, queue: str, seq: int, actor: str) -> bool:
        """Whether ``seq`` still awaits delivery to ``actor``: not delivered, not replaced."""
        return (not self.delivered(queue, seq, actor)
                and self._replaced_by(queue, seq) is None)

    def _replies_to(self, message: Mapping, actor: str) -> bool:
        """Whether ``message`` refers to a message ``actor`` wrote (a reply in its thread)."""
        for ref in message.get("refs", ()):
            try:
                target = self._message_by_id(ref)
            except Denied:
                continue
            if target is not None and target.get("author") == actor:
                return True
        return False

    def _wakes(self, declaration: Queue, message: Mapping, actor: str) -> bool:
        """Whether a due ``message`` wakes ``actor``: a queue wake or a reply to its message.

        A reader is not woken by its own message unless it is delayed, which is
        a wake its author asked for.
        """
        own = message.get("author") == actor
        if actor in declaration.wake and (not own or message.get("deliver_at") is not None):
            return True
        return not own and self._replies_to(message, actor)

    def _refs_to(self, message_id: str) -> list[dict]:
        entries = self._optional_json(self._relative("refs", message_id, "to.json"))
        if entries is None:
            return []
        if not isinstance(entries, list) or len(entries) > MAX_REFS:
            raise Denied("Corrupt reference index")
        return entries

    def _updated_refs(self, target: str, message: Mapping) -> list[dict] | None:
        """Plan one pointer write, or return None if already up to date."""
        entries = self._refs_to(target)
        message_id, queue, seq = message["id"], message["queue"], message["seq"]
        author = self._actor(message.get("author"))
        matched = None
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            same_id = entry.get("id") == message_id
            same_slot = entry.get("queue") == queue and entry.get("seq") == seq
            if not (same_id or same_slot):
                continue
            if (matched is not None or not (same_id and same_slot)
                    or type(entry["seq"]) is not int
                    or ("author" in entry and entry["author"] != author)):
                raise Denied("Conflicting reference pointer")
            matched = entry
        if matched is not None:
            if "author" in matched:
                return None
            matched["author"] = author
        else:
            if len(entries) >= MAX_REFS:
                raise Denied("Reference index is full")
            entries.append({"id": message_id, "queue": queue, "seq": seq, "author": author})
        return entries

    def _add_ref(self, target: str, message: dict) -> None:
        entries = self._updated_refs(target, message)
        if entries is not None:
            pointer = self._id_pointer(target)
            if (not isinstance(pointer, Mapping)
                    or not isinstance(pointer.get("queue"), str)):
                raise Denied("Corrupt reference target pointer")
            self._invalidate_query_key(pointer["queue"])
            path = self.root / self._relative("refs", target, "to.json")
            atomic_write(path, canonical(entries))

    def _prepare_publish(self, message: Mapping) -> None:
        """Refuse deterministic publish failures before recording an intent."""
        for ref in message["refs"]:
            self._updated_refs(ref, message)

    def _due(self, message: Mapping, stamp: dt.datetime) -> bool:
        value = message.get("deliver_at")
        return value is None or _instant(value, "deliver_at") <= stamp

    def _touch_wake(self, principal: str) -> None:
        """Touch one concrete role's wake directory; shared by append and removal."""
        role = identifier(principal[5:])
        wake = self.root / "wake" / role
        mkdir(wake.parent)
        atomic_write(wake, canonical({"at": clock()}))

    def _publish(self, message: dict, stamp: dt.datetime, *, id_generated=False) -> None:
        queue, seq, message_id = message["queue"], message["seq"], message["id"]
        path = self.root / self._relative(queue, "messages", f"{seq:020d}.json")
        atomic_write(path, canonical(message), exclusive=True)
        for ref in message["refs"]:
            self._add_ref(ref, message)
        replaced = message.get("replaces")
        if replaced is not None:
            # The replaced message is no longer delivered to anyone who has
            # not received it; readers who did receive it get this message.
            target = self._id_pointer(replaced)
            if target is not None and target["queue"] == queue:
                atomic_write(self._replaced_path(queue, target["seq"]),
                             canonical({"by": message_id}))
        # A caller-supplied id is an idempotency key: its pointer must survive
        # removal so a retry cannot reuse an id whose message is gone. A
        # generated id has no such contract and its pointer would otherwise
        # outlive the message forever, so mark it for retirement with the body.
        pointer = {"queue": queue, "seq": seq}
        if id_generated is True:
            pointer["id_generated"] = True
        atomic_write(self.root / self._relative("ids", f"{message_id}.json"),
                     canonical(pointer), exclusive=True)
        if seq > self._stored_head(queue):
            atomic_write(self.root / self._relative(queue, "head.json"), canonical({"seq": seq}))
        declaration = self.queues.get(queue)
        if declaration is not None and message.get("deliver_at") is None:
            # An immediate message credits its author when the author may read
            # the queue. First write wins; a retry or crash replay cannot add
            # a second credit. Delayed messages are not credited: their author
            # asked to be woken when they become due.
            try:
                author = self._actor(message.get("author"))
                at = _instant(message.get("at"), "message time").isoformat(timespec="seconds")
            except Denied:
                author, at = None, None
            if author is not None and allows(declaration.read, author):
                self._write_delivery(queue, seq, author, "append", at)
        if not self._due(message, stamp):
            # A future delivery writes no role wake, so a daemon caching its
            # next deadline would otherwise sleep through it. Bump the wake
            # directory to invalidate that cache; admission stays authoritative.
            pending = self.root / "wake" / "delivery-pending"
            mkdir(pending.parent)
            atomic_write(pending, canonical({"at": clock()}))
        if self._due(message, stamp) and declaration is not None:
            woken = [principal for principal in declaration.wake
                     if self._wakes(declaration, message, principal)]
            for ref in message["refs"]:
                target = self._message_by_id(ref)
                author = target.get("author") if target else None
                if (isinstance(author, str) and author.startswith("role:") and author not in woken
                        and allows(declaration.read, author)
                        and self._wakes(declaration, message, author)):
                    woken.append(author)
            for principal in woken:
                self._touch_wake(principal)

    def _recover_remove(self, intent: Mapping) -> None:
        """Finish a removal committed to the shared operation intent."""
        if set(intent) != {"kind", "message", "removed", "woken"}:
            raise Denied("Corrupt queue removal intent")
        message, removed, woken = intent["message"], intent["removed"], intent["woken"]
        if not isinstance(message, Mapping) or not isinstance(removed, Mapping):
            raise Denied("Corrupt queue removal intent")
        queue, seq = message.get("queue"), message.get("seq")
        if not isinstance(queue, str) or not NAME.fullmatch(queue) or type(seq) is not int or seq < 1:
            raise Denied("Corrupt queue removal intent")
        message_id = _id(message.get("id"), "removed message id")
        self._actor(message.get("author"))
        if (not isinstance(message.get("refs"), list) or len(message["refs"]) > MAX_REFS
                or any(not isinstance(ref, str) or not _ID.fullmatch(ref)
                       for ref in message["refs"])):
            raise Denied("Corrupt queue removal intent")
        if (set(removed) != {"by", "at", "id"} or removed.get("id") != message_id):
            raise Denied("Corrupt queue removal fact")
        self._actor(removed.get("by"))
        _instant(removed.get("at"), "removal time")
        if (not isinstance(woken, list)
                or any(not isinstance(role, str) for role in woken)
                or len(set(woken)) != len(woken)
                or any(not PRINCIPAL.fullmatch(role) or not role.startswith("role:")
                       or role == "role:*" for role in woken)):
            raise Denied("Corrupt queue removal wake list")

        live = self._message(queue, seq)
        if live is not None and canonical(live) != canonical(message):
            raise Denied("Queue removal intent does not match its message")
        pointer = self._id_pointer(message_id)
        if (pointer is None or pointer.get("queue") != queue or pointer.get("seq") != seq
                or set(pointer) - {"queue", "seq", "id_generated"}
                or ("id_generated" in pointer and type(pointer["id_generated"]) is not bool)):
            raise Denied("Queue removal intent does not match its id pointer")

        fact_path = self.root / self._relative(queue, "removed", f"{seq:020d}.json")
        if fact_path.exists() or fact_path.is_symlink():
            if self._removed(queue, seq) != dict(removed):
                raise Denied("Conflicting queue removal fact")
        else:
            # The durable intent precedes this first externally visible fact;
            # every subsequent write is replayable before a reader can proceed.
            atomic_write(fact_path, canonical(dict(removed)))
        atomic_write(self.root / self._relative("ids", message_id + ".json"),
                     canonical({"queue": queue, "seq": seq}))
        self._remove_message(queue, seq, message, pruned=False)
        for principal in woken:
            self._touch_wake(principal)

    def _remove_intent_started(self, intent: Mapping) -> bool:
        """Whether an interrupted removal has published any durable effect."""
        try:
            message = intent["message"]
            queue, seq = message["queue"], message["seq"]
            if (not isinstance(queue, str) or not NAME.fullmatch(queue)
                    or type(seq) is not int or seq < 1):
                return True
            fact = self.root / self._relative(queue, "removed", f"{seq:020d}.json")
            return (fact.exists() or fact.is_symlink()
                    or self._message(queue, seq) is None)
        except (KeyError, TypeError, Denied):
            return True  # unknown state is not safe to discard

    def _recover(self) -> None:
        path = self.root / self._relative("intent.json")
        if not path.exists():
            return
        intent = self._read_json(self._relative("intent.json"))
        if not isinstance(intent, Mapping):
            raise Denied("Corrupt queue operation intent")
        kind = intent.get("kind", "append")  # old on-disk intents were appends
        try:
            if kind == "remove":
                self._recover_remove(intent)
            elif kind == "append" and isinstance(intent.get("message"), Mapping):
                self._prepare_publish(intent["message"])
                self._publish(dict(intent["message"]), _instant(clock(), "now"),
                              id_generated=intent.get("id_generated") is True)
            else:
                raise Denied("Corrupt queue operation intent")
        except Denied:
            # A deterministic append refusal can discard its uncommitted
            # intent. A removal remains recoverable once its fact or body
            # state shows that recovery has begun; unknown state fails closed.
            if kind == "append" or (kind == "remove" and not self._remove_intent_started(intent)):
                path.unlink(missing_ok=True)
            raise
        path.unlink()

    def append(self, queue: str, body: Mapping, actor: str, *, refs=None, deliver_at=None,
               id=None, replaces=None, now=None) -> dict:
        """Append one message; ``replaces`` names an earlier message of the same
        author in the same queue that this one replaces (a rewrite or a withdrawal).

        A replaced message is no longer delivered to a reader that has not
        received it; every read of it carries ``replaced_by``. Only the latest
        version can be replaced, so versions form one chain.
        """
        declaration = self._grant(queue, actor, write=True)
        if replaces is not None:
            _id(replaces, "replaces")
        values = self._body(declaration, body)
        ref_ids = self._refs(refs)
        deliver = None if deliver_at is None else _instant(deliver_at, "deliver_at")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        if id is not None:
            _id(id, "id")
        with self._locked():
            if declaration.retain_last is not None and (deliver is not None or ref_ids):
                raise Denied(f"Queue {declaration.name} with retain_last does not accept "
                             "refs or delayed messages")
            # An identical retry returns the committed message without a new
            # write, even if a reference or replacement target is now gone.
            if id is not None:
                pointer = self._id_pointer(id)
                existing = self._message_by_id(id) if pointer is not None else None
                if pointer is not None and existing is None:
                    raise Denied(f"Message id {id} was removed and cannot be reused")
                if existing is not None:
                    same = (existing["queue"] == declaration.name
                            and existing["author"] == actor and existing["body"] == values
                            and existing["refs"] == list(ref_ids)
                            and existing["deliver_at"] == (None if deliver is None else deliver_at)
                            and existing.get("replaces") == replaces)
                    if not same:
                        raise Denied(f"Message id {id} already carries different content")
                    return existing
            self._check_refs(ref_ids, actor)
            if replaces is not None:
                if declaration.retain_last is not None:
                    raise Denied(f"Queue {declaration.name} with retain_last does not accept "
                                 "replacements")
                target = self._message_by_id(replaces)
                author = self._actor(target.get("author")) if target is not None else None
                if (target is None or target["queue"] != declaration.name
                        or not allows_authority(declaration.replace, actor, author)):
                    raise Denied(f"{actor} may not replace {replaces} in {declaration.name}")
            if replaces is not None:
                by = self._replaced_by(declaration.name, target["seq"])
                if by is not None:
                    raise Denied(f"Message {replaces} was already replaced by {by}; "
                                 "replace the latest version")
            id_generated = id is None
            message_id = id or secrets.token_hex(16)
            while self._id_pointer(message_id) is not None:
                if id is not None:
                    raise Denied(f"Message id {id} already exists")
                message_id = secrets.token_hex(16)
            seq = self._head(declaration.name) + 1
            message = {"queue": declaration.name, "seq": seq, "id": message_id,
                       "author": actor, "at": stamp.isoformat(timespec="seconds"),
                       "deliver_at": None if deliver is None else deliver_at,
                       "refs": list(ref_ids), "body": values}
            if replaces is not None:
                message["replaces"] = replaces
            self._prepare_publish(message)
            atomic_write(self.root / self._relative("intent.json"),
                         canonical({"message": message, "id_generated": id_generated}))
            self._recover()
            if declaration.retain_last is not None:
                self._retain_last(declaration.name, declaration)
            else:
                self._retain(declaration.name, declaration, stamp)
            return message

    def remove(self, message_id: str, actor: str, *, now=None) -> dict:
        """Remove one message under its queue's declared ``remove`` authority.

        A durable operation intent precedes the removal fact and body unlink;
        the next queue access recovers it before returning a body. An explicit
        removal keeps the id resolvable as a tombstone, like a caller-supplied
        id, so by-id reads can report who removed it instead of losing the id.
        A queue may declare removal wakes: the readers are selected from
        delivery facts before those facts are unlinked, and touched only
        after the removal commits, so a failed removal never wakes anyone.
        """
        message_id = _id(message_id, "message id")
        actor = self._actor(actor)
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        with self._locked():
            pointer = self._id_pointer(message_id)
            if pointer is None:
                raise Denied(f"No message {message_id}")
            queue, seq = pointer["queue"], pointer["seq"]
            message = self._message(queue, seq)
            if message is None:
                raise Denied(f"No message {message_id}")
            declaration = self._decl(message["queue"])
            author = self._actor(message.get("author"))
            if not allows_authority(declaration.remove, actor, author):
                raise Denied(f"{actor} may not remove {declaration.name}")
            woken = ()
            if declaration.remove_wake:
                # Delivery facts are the only proof a reader had the body and
                # _remove_message unlinks them, so select before removing it.
                woken = tuple(principal for principal in declaration.wake
                              if (principal.startswith("role:") and principal != "role:*"
                                  and allows(declaration.read, principal)
                                  and self.delivered(queue, seq, principal)))
            removed = {"by": actor, "at": stamp.isoformat(timespec="seconds"),
                       "id": message_id}
            # From this point the removal is committed: recovery completes its
            # fact, id tombstone, body cleanup and wakes before any later read.
            atomic_write(self.root / self._relative("intent.json"), canonical({
                "kind": "remove", "message": message, "removed": removed,
                "woken": list(woken),
            }))
            self._recover()
            return {"id": message_id, "seq": seq, "queue": queue, "removed": removed}

    # -- reading -----------------------------------------------------------------------------
    def _delivery_dir(self, queue: str, seq: int) -> Path:
        if type(seq) is not int or seq < 1:
            raise Denied("delivery sequence must be positive")
        return self.root / self._relative(queue, "delivery", f"{seq:020d}")

    def _delivery_path(self, queue: str, seq: int, actor: str) -> Path:
        return self._delivery_dir(queue, seq) / (self._actor(actor).replace(":", "_") + ".json")

    def _delivery(self, queue: str, seq: int, actor: str) -> dict | None:
        """One create-only fact, or None when absent; malformed facts fail closed."""
        actor = self._actor(actor)
        name = self._relative(queue, "delivery", f"{seq:020d}",
                              actor.replace(":", "_") + ".json")
        try:
            stored = self._optional_json(name)
        except Denied:
            raise
        except (ValueError, RecursionError) as exc:
            raise Denied("Corrupt delivery record") from exc
        if stored is None:
            return None
        unit = stored.get("unit") if isinstance(stored, Mapping) else None
        if (not isinstance(stored, Mapping) or set(stored) != _DELIVERY_KEYS
                or not isinstance(unit, str) or len(unit) > _DELIVERY_UNIT_MAX
                or "\x00" in unit):
            raise Denied("Corrupt delivery record")
        _instant(stored["at"], "delivery time")
        return dict(stored)

    def _write_delivery(self, queue: str, seq: int, actor: str, unit: str, at: str) -> dict:
        """Create one fact inside the lock; the first writer's bytes win."""
        if (not isinstance(unit, str) or len(unit) > _DELIVERY_UNIT_MAX
                or "\x00" in unit):
            raise Denied("delivery unit must be a bounded string")
        at = _instant(at, "delivery time").isoformat(timespec="seconds")
        existing = self._delivery(queue, seq, actor)
        if existing is not None:
            return existing
        # Retire joined continuations before the new fact becomes visible.
        self._invalidate_query_key(queue)
        record = {"unit": unit, "at": at}
        atomic_write(self._delivery_path(queue, seq, actor), canonical(record), exclusive=True)
        # Every fact write extends the derived runs; callers hold the queue
        # lock, so the index and the facts it summarizes move together.
        self._extend_skip(queue, seq, actor)
        return record

    def _skip_path(self, queue: str, actor: str) -> Path:
        return (self.root / self._relative(queue, "skip")
                / (self._actor(actor).replace(":", "_") + ".json"))

    def _skip_index(self, queue: str, actor: str, head: int, *,
                    stamp: dt.datetime | None = None,
                    compact: bool = False) -> tuple[tuple, tuple]:
        """Validated delivered runs and delayed gates for one reader.

        Each run is ``(start, end)``: every message in it has a delivery fact
        for ``actor``. Each gate is ``(seq, deliver_at)`` for a delivered
        delayed message in a run. ``until`` is the maximum gate deadline, or
        None when there are no gates. Missing or malformed state fails closed
        to empty runs, i.e. a full scan; no fact is inferred from the index.
        When ``stamp`` shows every gate elapsed (``until`` at or before it),
        gates are ignored for this observation without parsing deadlines or
        rewriting. With ``compact=True`` a legacy file without ``until`` gains
        one while keeping every gate; no lookup ever drops a gate.
        """
        name = self._relative(queue, "skip", self._actor(actor).replace(":", "_") + ".json")
        try:
            stored = self._optional_json(name)
        except (Denied, ValueError, RecursionError):
            return (), ()
        if (not isinstance(stored, Mapping)
                or set(stored) not in (_SKIP_KEYS, _SKIP_UNTIL_KEYS)):
            return (), ()
        raw_runs, raw_gates = stored["runs"], stored["gates"]
        if (not isinstance(raw_runs, list) or not isinstance(raw_gates, list)
                or len(raw_runs) > head or len(raw_gates) > head):
            return (), ()
        runs: list[tuple[int, int]] = []
        previous = 0
        for item in raw_runs:
            if (not isinstance(item, list) or len(item) != 2
                    or type(item[0]) is not int or type(item[1]) is not int
                    or item[0] <= previous or item[1] < item[0] or item[1] > head):
                return (), ()
            runs.append((item[0], item[1]))
            previous = item[1]
        legacy = "until" not in stored
        until_dt: dt.datetime | None = None
        if not legacy:
            raw_until = stored["until"]
            if raw_until is None:
                until_dt = None
            elif isinstance(raw_until, str):
                try:
                    until_dt = _instant(raw_until, "until")
                except Denied:
                    return (), ()
            else:
                return (), ()
        if stamp is not None and until_dt is not None and until_dt <= stamp:
            if _valid_gates(raw_gates, runs, head, parse=False) is None:
                return (), ()
            return tuple(runs), ()
        checked = _valid_gates(raw_gates, runs, head, parse=True)
        if checked is None:
            return (), ()
        gates = tuple((seq, deadline) for seq, deadline, _ in checked)
        if stamp is not None and compact and legacy:
            until = max(checked, key=lambda entry: entry[2])[1] if checked else None
            atomic_write(self._skip_path(queue, actor),
                         canonical({"runs": [list(run) for run in runs],
                                    "gates": [list(gate) for gate in gates],
                                    "until": until}))
        return tuple(runs), gates

    @staticmethod
    def _skip_to(index: tuple[tuple, tuple], seq: int, stamp: dt.datetime) -> int:
        """Skip delivered, due messages starting at ``seq + 1``.

        A delivered message with a future ``deliver_at`` is a head-of-line
        boundary at this observation time, so the scan stops just before it.
        All other messages in a delivered run are due at every ``now`` and can
        be crossed without changing what a scan sees.
        """
        runs, gates = index
        for start, end in runs:
            if end < seq + 1:
                continue
            if start > seq + 1:
                break
            for gate_seq, deadline in gates:
                if gate_seq > end:
                    break
                if gate_seq > seq and _instant(deadline, "deliver_at") > stamp:
                    return gate_seq - 1
            return end
        return seq

    def _extend_skip(self, queue: str, seq: int, actor: str) -> None:
        """Add one delivery to ``actor``'s runs; called under the lock.

        An out-of-order by-ID handoff joins neighbouring runs when the gap is
        filled. Each fact write touches one small index file, not the retained
        bodies. A message we cannot summarize leaves no index to skip with.
        """
        path = self._skip_path(queue, actor)
        try:
            message = self._message(queue, seq)
            if message is None:
                return
            runs, gates = self._skip_index(queue, actor, self._head(queue))
            runs, gates = list(runs), list(gates)
            gates = [gate for gate in gates if gate[0] != seq]
            deadline = message.get("deliver_at")
            if deadline is not None:
                _instant(deadline, "deliver_at")
                gates.append((seq, deadline))
            gates.sort()
            if gates:
                latest: str | None = gates[0][1]
                latest_dt = _instant(latest, "deliver_at")
                for _, at in gates[1:]:
                    at_dt = _instant(at, "deliver_at")
                    if at_dt > latest_dt:
                        latest, latest_dt = at, at_dt
                until: str | None = latest
            else:
                until = None
            before = next((i for i, run in enumerate(runs) if run[1] == seq - 1), None)
            after = next((i for i, run in enumerate(runs) if run[0] == seq + 1), None)
            if before is not None and after is not None:
                runs[before] = (runs[before][0], runs[after][1])
                del runs[after]
            elif before is not None:
                runs[before] = (runs[before][0], seq)
            elif after is not None:
                runs[after] = (seq, runs[after][1])
            else:
                runs.append((seq, seq))
                runs.sort()
            atomic_write(path, canonical({"runs": [list(run) for run in runs],
                                          "gates": [list(gate) for gate in gates],
                                          "until": until}))
        except (Denied, ValueError, RecursionError):
            path.unlink(missing_ok=True)  # a corrupt summary licenses no skip

    def _cursor_principal(self, name: str) -> str:
        """Decode the cursor filename convention back to a concrete principal."""
        if name in ("host", "operator"):
            return self._actor(name)
        if name.startswith("role_"):
            return self._actor("role:" + name[len("role_"):])
        raise Denied("Corrupt cursor principal")

    def read(self, queue: str, actor: str, *, cursor=None, limit=PAGE_DEFAULT,
             unit=None, now=None) -> dict:
        """Return one page of messages, recording delivery for the rows returned.

        ``cursor`` is only a page position; without it the scan starts at the
        retained prefix and skips messages already delivered to ``actor``.
        ``unit`` names the consuming operation when delivery is recorded.
        """
        declaration = self._grant(queue, actor, write=False)
        if type(limit) is not int or not 1 <= limit <= PAGE_MAX:
            raise Denied(f"limit must be from 1 to {PAGE_MAX}")
        if cursor is not None and (type(cursor) is not int or cursor < 0):
            raise Denied("cursor must be a nonnegative sequence")
        if cursor is not None and cursor > self._head(declaration.name):
            raise Denied("cursor is beyond the queue head")
        if unit is not None and (not isinstance(unit, str) or len(unit) > _DELIVERY_UNIT_MAX
                                 or "\x00" in unit):
            raise Denied("delivery unit must be a bounded string")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        with self._locked():
            head = self._head(declaration.name)
            seq = (cursor if cursor is not None
                   else max(self._retained(declaration.name), 0))
            # An explicit cursor pages history: delivered rows are returned.
            index = (self._skip_index(declaration.name, actor, head,
                                      stamp=stamp, compact=True)
                     if cursor is None else ((), ()))
            rows, delayed = [], False
            removed_ids = None
            # Bound the page by rows returned, not by positions examined:
            # already-delivered rows are skipped and must never push a later
            # undelivered message out of reach. The scan still stops at a
            # not-yet-due message (head-of-line) and at the queue head.
            while seq < head and len(rows) < limit:
                seq = self._skip_to(index, seq, stamp)
                if seq >= head:
                    break
                candidate = seq + 1
                message = self._message(declaration.name, candidate)
                if (message is not None and cursor is None
                        and self._replaced_by(declaration.name, candidate) is not None):
                    seq = candidate  # replaced: never delivered, never a head-of-line gate
                    continue
                if message is not None and not self._due(message, stamp):
                    delayed = True  # head-of-line: no page may cross it
                    break
                seq = candidate
                if message is None:
                    # History can name a removed message only while its
                    # validated fact and the pointer carrying its id survive.
                    fact = (self._removed(declaration.name, candidate)
                            if cursor is not None else None)
                    if fact is not None:
                        message_id = fact.get("id")
                        if message_id is None:
                            # A legacy fact has no inline id; find it only then.
                            if removed_ids is None:
                                removed_ids = self._removed_ids(declaration.name)
                            message_id = removed_ids.get((declaration.name, candidate))
                        if message_id is not None:
                            rows.append({"id": message_id, "seq": candidate,
                                         "queue": declaration.name, "removed": fact})
                    continue
                if cursor is None and not self._awaits(declaration.name, candidate, actor):
                    continue
                if unit is not None:
                    self._write_delivery(declaration.name, candidate, actor, unit,
                                         stamp.isoformat(timespec="seconds"))
                rows.append(self._view(message))
            if declaration.retain_last is not None:
                self._retain_last(declaration.name, declaration)
            else:
                self._retain(declaration.name, declaration, stamp)
            return {"messages": rows, "next": seq, "head": head,
                    "more": seq < head, "delayed": delayed}

    def pending(self, queue: str, actor: str, *, newest: int = PAGE_DEFAULT, now=None) -> dict:
        """Count the due messages a read would deliver to ``actor``.

        The scan starts at the retained prefix, skips gaps and messages already
        delivered to ``actor``, and ends at a not-yet-due message (head-of-line)
        or the queue head. A delivered prefix is skipped, not counted, so it
        cannot hide a later undelivered message. ``messages`` holds the oldest
        ``newest`` (0..PAGE_MAX) of the counted messages. Read-only: no lock,
        no delivery, no body or index write.
        """
        declaration = self._grant(queue, actor, write=False)
        if type(newest) is not int or not 0 <= newest <= PAGE_MAX:
            raise Denied(f"newest must be from 0 to {PAGE_MAX}")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        head = self._head(declaration.name)
        seq = max(self._retained(declaration.name), 0)
        index = self._skip_index(declaration.name, actor, head, stamp=stamp)
        count, rows = 0, []
        # Count undelivered messages, not examined positions: a delivered
        # run of any length cannot hide the next undelivered message.
        # A not-yet-due message still ends the contiguous run (head-of-line).
        while seq < head:
            seq = self._skip_to(index, seq, stamp)
            if seq >= head:
                break
            candidate = seq + 1
            message = self._message(declaration.name, candidate)
            if message is not None and self._replaced_by(declaration.name, candidate) is not None:
                seq = candidate  # replaced: as a read, skip it without gating
                continue
            if message is not None and not self._due(message, stamp):
                break  # head-of-line: a read stops here too, so do not cross it
            seq = candidate
            if message is None or not self._awaits(declaration.name, candidate, actor):
                continue
            count += 1
            if newest and len(rows) < newest:
                rows.append(message)
        more = count > len(rows) or seq < head
        return {"queue": declaration.name, "count": count, "more": more, "messages": rows,
                "through": seq}

    def due(self, queue: str, actor: str, *, now=None) -> bool:
        """Whether a due, wake-eligible message awaiting delivery wakes ``actor``.

        Delivery facts are the only reader state: a message wakes a reader once,
        when it is delivered. Besides the queue's ``wake`` list, a reply wakes
        the author of the message it refers to (see ``_wakes``), so a thread
        reaches whoever started it. An undelivered message stays read-pending;
        it just does not wake again. Read-only: no lock, no delivery, no body
        or index write.
        """
        declaration = self._grant(queue, actor, write=False)
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        head = self._head(declaration.name)
        seq = max(self._retained(declaration.name), 0)
        index = self._skip_index(declaration.name, actor, head, stamp=stamp)
        # Scan to the head, stopping at the first not-yet-due message. A long
        # delivered run is skipped, not counted, so it cannot hide a wake.
        while seq < head:
            seq = self._skip_to(index, seq, stamp) + 1
            if seq > head:
                break
            message = self._message(declaration.name, seq)
            if message is None or self._replaced_by(declaration.name, seq) is not None:
                continue
            if not self._due(message, stamp):
                return False  # head-of-line: a read stops here too
            if (self._wakes(declaration, message, actor)
                    and self._awaits(declaration.name, seq, actor)):
                return True
        return False

    def delivered(self, queue: str, seq: int, actor: str) -> bool:
        """Whether ``actor`` has a delivery fact for message ``seq``; read-only."""
        self._grant(queue, actor, write=False)
        if type(seq) is not int or seq < 1:
            raise Denied("delivery sequence must be positive")
        return self._delivery(queue, seq, actor) is not None

    def record_delivery(self, queue: str, seq: int, actor: str, unit: str,
                        *, now=None, handed=False) -> dict:
        """Record that ``seq`` was delivered to ``actor``; idempotent, first write wins.

        ``handed`` is set only by the opening handoff path, which has just
        serialized the body into a dispatched prompt. The handoff itself proves
        delivery, so a future ``deliver_at`` cannot veto that fact. Eligibility
        paths (append, ``queue_read``, ``message_read``, wake) never set it and
        still refuse to record delivery before the deadline.
        """
        declaration = self._grant(queue, actor, write=False)
        if type(seq) is not int or seq < 1:
            raise Denied("delivery sequence must be positive")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        if seq > self._head(declaration.name):
            raise Denied("delivery sequence is beyond the queue head")
        message = self._message(declaration.name, seq)
        if message is None:
            raise Denied("No message to deliver")
        if not handed and not self._due(message, stamp):
            raise Denied("Cannot record delivery for an undelivered message")
        if (not isinstance(unit, str) or len(unit) > _DELIVERY_UNIT_MAX
                or "\x00" in unit):
            raise Denied("delivery unit must be a bounded string")
        at = stamp.isoformat(timespec="seconds")
        with self._locked():
            return self._write_delivery(declaration.name, seq, actor, unit, at)

    def _migrate_cursors(self) -> dict:
        """Convert cursors to facts once; called under the queue lock."""
        marker = self._relative("delivery-migration.json")
        try:
            done = self._optional_json(marker)
        except Denied:
            raise
        except (ValueError, RecursionError) as exc:
            raise Denied("Corrupt delivery migration marker") from exc
        if done is not None:
            return {"migrated": 0}
        # Validate every cursor before writing anything: a malformed one must
        # leave the whole conversion unchanged for a later, resumable run.
        pending: list[tuple[str, str, int, Path]] = []
        for queue in sorted(self.queues):
            directory = self.root / self._relative(queue, "cursors")
            if not directory.exists():
                continue
            if directory.is_symlink() or not directory.is_dir():
                raise Denied("Corrupt cursor directory")
            files = sorted(path for path in directory.iterdir() if path.suffix == ".json")
            if len(files) > DELIVERY_MAX_PRINCIPALS:
                raise Denied("Cursor directory exceeds its bound")
            for path in files:
                if path.is_symlink() or not path.is_file():
                    raise Denied("Corrupt cursor file")
                principal = self._cursor_principal(path.stem)
                stored = self._optional_json(self._relative(queue, "cursors", path.name))
                seq = stored.get("seq") if isinstance(stored, Mapping) else None
                if type(seq) is not int or seq < 0:
                    raise Denied("Corrupt cursor")
                pending.append((queue, principal, seq, path))
        at = clock()
        for queue, principal, seq, path in pending:
            for candidate in range(1, min(seq, self._head(queue)) + 1):
                if self._message(queue, candidate) is not None:
                    self._write_delivery(queue, candidate, principal, "migration", at)
            path.unlink()
        root = self.root / "queues"
        if root.is_dir():
            for directory in sorted(root.glob("*/woken")):
                if directory.is_symlink() or not directory.is_dir():
                    raise Denied("Corrupt woken directory")
                files = sorted(path for path in directory.iterdir() if path.suffix == ".json")
                if len(files) > DELIVERY_MAX_PRINCIPALS:
                    raise Denied("Woken directory exceeds its bound")
                for path in files:
                    if path.is_symlink() or not path.is_file():
                        raise Denied("Corrupt woken file")
                    path.unlink()
        atomic_write(self.root / marker, canonical({"at": at}))
        return {"migrated": len(pending)}

    def migrate_cursors(self) -> dict:
        """Convert declared queues' cursors into delivery facts once."""
        with self._locked(migrate=False):
            return self._migrate_cursors()

    def next_delivery(self, queue: str, actor: str, *, now=None) -> dt.datetime | None:
        """The aware ``deliver_at`` of the first future message ``actor``'s
        due-scan would reach but that has not been delivered to it, or None.

        Schema: returns an aware ``datetime`` or None; ``now`` is an ISO time
        used for the due comparison. Bounds: scans exactly the range ``due``
        scans, from the retained prefix to the head, skipping retention gaps,
        stopping at the first not-due message (head-of-line), and examining at
        the queue head. Only messages that would wake ``actor``
        (see ``_wakes``) and have no delivery fact for it count. Trust:
        ``deliver_at`` is validated through ``_instant`` and the read grant is
        checked. Retry/cancellation: none. Evidence: the message's stored
        ``deliver_at`` field. Failure: raises ``Denied`` for an undeclared
        queue, an invalid actor, a missing read grant or a corrupt
        ``deliver_at``. Read-only: no lock, no delivery, no body or index write.
        """
        declaration = self._grant(queue, actor, write=False)
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        head = self._head(declaration.name)
        seq = max(self._retained(declaration.name), 0)
        index = self._skip_index(declaration.name, actor, head, stamp=stamp)
        # As in ``due``, delivered rows are skipped without ending the scan,
        # so a delivered run cannot hide a later actionable deadline.
        while seq < head:
            seq = self._skip_to(index, seq, stamp) + 1
            if seq > head:
                break
            message = self._message(declaration.name, seq)
            if message is None or self._replaced_by(declaration.name, seq) is not None:
                continue
            if not self._due(message, stamp):
                if (self._wakes(declaration, message, actor)
                        and self._awaits(declaration.name, seq, actor)):
                    return _instant(message["deliver_at"], "deliver_at")
                return None  # head-of-line: no later deadline can be reached
        return None

    def _read_by_id(self, id: str, actor: str) -> dict:
        """Grant-checked body lookup by id; callers decide its due contract.

        ``refs`` uses this listing path so an authorized reader can still
        follow a reference to a pending delayed message; only a reader handoff
        (``message``, including nested opening bodies) requires the body due.
        """
        message_id = _id(id, "message id")
        actor = self._actor(actor)
        message = self._message_by_id(message_id)
        if message is None:
            removed = self._removed_view(message_id, actor)
            if removed is not None:
                return removed
            raise Denied(f"No message {message_id}")
        self._grant(message["queue"], actor, write=False)
        return message

    def message(self, id: str, actor: str, *, unit=None, now=None) -> dict:
        """Resolve one readable, due message, optionally recording its delivery.

        ``unit`` names the consuming operation; without it no delivery fact is
        recorded. Recovery completes any committed queue operation under the
        lock before lookup. The body is handed over only at or after its
        ``deliver_at``; a body withheld by the deadline is neither returned nor
        credited.
        """
        actor = self._actor(actor)
        if unit is not None and (not isinstance(unit, str) or len(unit) > _DELIVERY_UNIT_MAX
                                 or "\x00" in unit):
            raise Denied("delivery unit must be a bounded string")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        # Complete any committed operation before resolving the id; otherwise
        # a by-id read could expose a body whose removal intent is pending.
        with self._locked(migrate=False):
            message = self._read_by_id(id, actor)
            if "removed" in message:
                return message  # no body, no due check and no delivery credit
            if not self._due(message, stamp):
                raise Denied("Message is not due yet")
            if unit is not None:
                self._write_delivery(message["queue"], message["seq"], actor, unit,
                                     stamp.isoformat(timespec="seconds"))
            return self._view(message)

    def refs(self, id: str, direction: str, actor: str, *, cursor=None, limit=PAGE_DEFAULT,
             unit=None, now=None) -> dict:
        """List readable references to ``id``, or those ``id`` refers to.

        Pending references stay discoverable, but their bodies are withheld
        until the release time. A due body handed back to a role is credited
        when ``unit`` names the consuming operation, as other read paths do.
        """
        actor = self._actor(actor)
        if direction not in ("to", "from"):
            raise Denied("direction must be 'to' or 'from'")
        if type(limit) is not int or not 1 <= limit <= PAGE_MAX:
            raise Denied(f"limit must be from 1 to {PAGE_MAX}")
        if cursor is not None and (not isinstance(cursor, str) or not _ID.fullmatch(cursor)):
            raise Denied("cursor must be a message id")
        if unit is not None and (not isinstance(unit, str) or len(unit) > _DELIVERY_UNIT_MAX
                                 or "\x00" in unit):
            raise Denied("delivery unit must be a bounded string")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        # Hold one lock for recovery, lookup and page construction so a committed
        # removal cannot race a reference listing that would otherwise expose it.
        with self._locked(migrate=False):
            message = self._read_by_id(id, actor)
            if direction == "from":
                ids = sorted(set(message.get("refs", ())))
            else:
                ids = sorted({entry["id"] for entry in self._refs_to(message["id"])
                              if isinstance(entry, dict) and isinstance(entry.get("id"), str)})
            head = ids[-1] if ids else None
            candidates = [item for item in ids if cursor is None or item > cursor]
            rows, last = [], cursor
            for item in candidates:
                if len(rows) == limit:
                    break
                last = item
                try:
                    referred = self._message_by_id(item)
                except Denied:
                    continue
                if referred is None:
                    removed = self._removed_view(item, actor)
                    if removed is not None:
                        rows.append(removed)
                    continue
                if not allows(self._decl(referred["queue"]).read, actor):
                    continue
                if not self._due(referred, stamp):
                    # Discovery without handoff: identify the pending reference,
                    # never expose the body or credit delivery before release.
                    rows.append({key: value for key, value in self._view(referred).items()
                                 if key != "body"})
                    continue
                if unit is not None:
                    self._write_delivery(referred["queue"], referred["seq"], actor, unit,
                                         stamp.isoformat(timespec="seconds"))
                rows.append(self._view(referred))
            more = head is not None and last is not None and last < head
            return {"messages": rows, "next": last, "head": head, "more": more}

    # -- retention ---------------------------------------------------------------------------
    def _remove_delivery(self, queue: str, seq: int) -> None:
        """Remove one message's bounded delivery directory and its facts."""
        directory = self._delivery_dir(queue, seq)
        if not directory.exists():
            return
        if directory.is_symlink() or not directory.is_dir():
            raise Denied("Corrupt delivery directory")
        entries = list(directory.iterdir())
        if len(entries) > DELIVERY_MAX_PRINCIPALS:
            raise Denied("Delivery directory exceeds its bound")
        for entry in entries:
            if entry.is_symlink() or not entry.is_file() or not entry.name.endswith(".json"):
                raise Denied("Corrupt delivery record")
        if entries:
            self._invalidate_query_key(queue)
        for entry in entries:
            entry.unlink()
        directory.rmdir()

    def _remove_skip(self, queue: str, seq: int) -> None:
        """Retire one removed message from every reader's derived runs."""
        directory = self.root / self._relative(queue, "skip")
        if not directory.exists():
            return
        if directory.is_symlink() or not directory.is_dir():
            raise Denied("Corrupt skip directory")
        # The removed seq may have been the last body: include it so its own
        # index entry stays readable and can be retired rather than left stale.
        head = max(self._head(queue), seq)
        for path in sorted(directory.glob("*.json")):
            try:
                actor = self._cursor_principal(path.stem)
            except Denied:
                path.unlink(missing_ok=True)  # an unnamed summary cannot be used
                continue
            runs, gates = self._skip_index(queue, actor, head)
            remaining = []
            for start, end in runs:
                if seq < start or seq > end:
                    remaining.append((start, end))
                    continue
                if start < seq:
                    remaining.append((start, seq - 1))
                if seq < end:
                    remaining.append((seq + 1, end))
            gates = [gate for gate in gates if gate[0] != seq]
            if remaining or gates:
                atomic_write(path, canonical({"runs": [list(run) for run in remaining],
                                              "gates": [list(gate) for gate in gates]}))
            else:
                path.unlink(missing_ok=True)

    def _retire_path(self, message_id: str) -> Path:
        """Durable intent licensing the retirement of one removed message."""
        return self.root / self._relative("retire", f"{message_id}.json")

    def _write_retire_intent(self, message_id: str, queue: str, seq: int,
                             id_generated: bool, refs: list, *, pruned: bool) -> None:
        """Record refs and the generated-id fact before any body unlink."""
        _id(message_id, "message id")
        if queue not in self.queues:
            raise Denied("Corrupt queue message")
        if type(seq) is not int or seq < 1:
            raise Denied("Corrupt queue message")
        if type(id_generated) is not bool or type(pruned) is not bool:
            raise Denied("Corrupt retirement intent")
        if (not isinstance(refs, list) or len(refs) > MAX_REFS
                or any(not isinstance(ref, str) or not _ID.fullmatch(ref)
                       for ref in refs)):
            raise Denied("Corrupt message refs")
        path = self._retire_path(message_id)
        atomic_write(path, canonical({"id": message_id, "queue": queue, "seq": seq,
                                      "id_generated": id_generated, "refs": list(refs), "pruned": pruned}))
        sync_dir(path.parent.parent)

    def _read_retire_intent(self, path: Path) -> dict | None:
        """Validate one intent strictly; malformed or unsafe ones license nothing."""
        if path.is_symlink() or not path.is_file() or not _ID.fullmatch(path.stem):
            return None
        try:
            raw = safe_read(self.root, self._relative("retire", path.name), MAX_MESSAGE_BYTES)
            stored = loads_finite(raw, object_pairs_hook=_unique_retention_keys)
        except (Denied, ValueError, RecursionError):
            return None
        if (not isinstance(stored, Mapping)
                or set(stored) not in (_RETIRE_KEYS, _RETIRE_KEYS - {"pruned"}, _LEGACY_RETIRE_KEYS)
                or stored["id"] != path.stem or not isinstance(stored["queue"], str)
                or stored["queue"] not in self.queues
                or type(stored["seq"]) is not int or stored["seq"] < 1
                or type(stored["id_generated"]) is not bool
                or type(stored.get("pruned", False)) is not bool):
            return None
        refs = stored.get("refs", [])
        if (not isinstance(refs, list) or len(refs) > MAX_REFS
                or any(not isinstance(ref, str) or not _ID.fullmatch(ref)
                       for ref in refs)):
            return None
        return {**stored, "refs": list(refs)}

    @staticmethod
    def _matches_retire_intent(pointer: Mapping, intent: Mapping) -> bool:
        """Whether a pointer still names the same slot and id kind."""
        return ((pointer["queue"], pointer["seq"]) == (intent["queue"], intent["seq"])
                and (pointer.get("id_generated") is True) == intent["id_generated"])

    def _retire_pointer(self, intent: Mapping) -> None:
        """Unlink a validated generated pointer, then its intent.

        Called only after the body and its dependent facts are gone. An absent
        pointer means an earlier pass finished the unlink and only the intent
        remains. A caller tombstone is never unlinked: an intent with
        ``id_generated`` False expires while keeping its pointer. A pointer
        that is corrupt or is not the pointer the intent names licenses no
        deletion, and keeps both records.
        """
        message_id = intent["id"]
        try:
            pointer = self._id_pointer(message_id)
        except Denied:
            return
        if pointer is not None:
            if not self._matches_retire_intent(pointer, intent):
                return
            if intent["id_generated"]:
                (self.root / self._relative("ids", message_id + ".json")).unlink(missing_ok=True)
        self._retire_path(message_id).unlink(missing_ok=True)

    def _reconcile_retirements(self, limit: int | None = None) -> int:
        """Replay cleanup for absent bodies; never unlink a live body here."""
        directory = self.root / self._relative("retire")
        if not directory.exists():
            return 0
        if directory.is_symlink() or not directory.is_dir():
            raise Denied("Corrupt retirement directory")
        with os.scandir(directory) as entries:
            names = [entry.name for entry in itertools.islice(
                entries, MAX_RETIRE_RECONCILE if limit is None else limit)]
        for name in names:
            if not name.endswith(".json"):
                continue
            path = directory / name
            intent = self._read_retire_intent(path)
            if intent is None:
                continue
            queue, seq, message_id = intent["queue"], intent["seq"], intent["id"]
            try:
                message = self._message(queue, seq)
                pointer = self._id_pointer(message_id)
                if pointer is not None and not self._matches_retire_intent(pointer, intent):
                    continue  # a changed pointer licenses nothing
                if message is not None:
                    if intent.get("pruned") and message["id"] == message_id:
                        # The prune did not happen. Cancel its evidence; normal
                        # retention must decide anew whether this body may go.
                        self._clear_pruned(queue, seq)
                        path.unlink()
                        sync_dir(directory)
                    continue
                if intent.get("pruned"):
                    state = self._retention(queue)
                    if seq > self._stored_head(queue):
                        continue
                    bodies = self.root / self._relative(queue, "messages")
                    if bodies.exists():
                        sync_dir(bodies)
                    if seq <= state.seq or self._removed(queue, seq) is not None:
                        self._clear_pruned(queue, seq)
                    elif not self._removed_record_present(queue, seq):
                        self._record_pruned(queue, seq)
                    else:
                        continue
                self._finish_retirement(intent)
            except Denied:
                continue  # unsafe state licenses no deletion; leave the intent
        return len(names)

    def _clear_pruned(self, queue: str, seq: int) -> None:
        if self._pruned(queue, seq):
            self._write_retention(queue, self._retention(queue))
            self._forget_pruned(queue, seq, seq)
        else:
            # Replay can find the marker absent after an unsynced unlink.
            directory = self.root / self._relative(queue, "pruned")
            if directory.exists():
                sync_dir(directory)

    def _finish_retirement(self, intent: Mapping) -> None:
        queue, seq = intent["queue"], intent["seq"]
        self._remove_delivery(queue, seq)
        self._remove_skip(queue, seq)
        self._replaced_path(queue, seq).unlink(missing_ok=True)
        for ref in intent["refs"]:
            self._remove_ref(ref, intent["id"])
        self._retire_pointer(intent)

    def _remove_message(self, queue: str, seq: int, message: Mapping, *,
                        pruned: bool = True) -> None:
        """Record exact evidence before unlink and keep dependent cleanup replayable."""
        if (not isinstance(message, Mapping) or message.get("queue") != queue
                or message.get("seq") != seq):
            raise Denied("Corrupt queue message")
        message_id = message.get("id")
        refs = message.get("refs", [])
        if (not isinstance(message_id, str) or not _ID.fullmatch(message_id)
                or not isinstance(refs, list) or len(refs) > MAX_REFS
                or any(not isinstance(ref, str) or not _ID.fullmatch(ref)
                       for ref in refs)):
            raise Denied("Corrupt queue message")
        try:
            pointer = self._id_pointer(message_id)
        except Denied:
            pointer = None  # never delete a pointer we cannot validate
        generated = (isinstance(pointer, Mapping) and pointer.get("id_generated") is True
                     and pointer.get("queue") == queue and pointer.get("seq") == seq)
        self._write_retire_intent(message_id, queue, seq, generated, list(refs), pruned=pruned)
        covered = False
        if pruned:
            if self._removed_record_present(queue, seq):
                raise Denied("Conflicting queue removal fact")
            covered = self._record_pruned(queue, seq)
        else:
            # The durable removal fact already explains this slot; discard any
            # marker left by an earlier interrupted retention attempt.
            self._clear_pruned(queue, seq)
        self._invalidate_query_key(queue)
        body = self.root / self._relative(queue, "messages", f"{seq:020d}.json")
        body.unlink(missing_ok=True)
        if pruned:
            sync_dir(body.parent)
            if covered:
                # Count retention can leave a referenced body below the prefix.
                self._clear_pruned(queue, seq)
        self._finish_retirement({"id": message_id, "queue": queue, "seq": seq,
                                 "id_generated": generated, "refs": list(refs)})

    def _remove_ref(self, target: str, message_id: str) -> None:
        entries = self._refs_to(target)
        remaining = [entry for entry in entries
                     if not (isinstance(entry, dict) and entry.get("id") == message_id)]
        removed = len(remaining) != len(entries)
        if not removed and entries:
            return
        path = self.root / self._relative("refs", target, "to.json")
        if removed:
            pointer = self._id_pointer(target)
            if isinstance(pointer, Mapping) and isinstance(pointer.get("queue"), str):
                self._invalidate_query_key(pointer["queue"])
        if remaining:
            atomic_write(path, canonical(remaining))
            return
        path.unlink(missing_ok=True)
        # A count-retained message kept only for this referrer is past its
        # queue's scan prefix, so nothing will reconsider it. Its last
        # referrer is gone: remove it here, where the ref was written, rather
        # than leave a file nothing can reach by sequence or by ref. The empty
        # index is also a valid replay state after a crash between unlink and
        # pruning, so continue cleanup even when this edge was already absent.
        try:
            message = self._message_by_id(target)
        except Denied:
            return
        if message is None:
            return
        declaration = self._decl(message["queue"])
        if (declaration.retain_last is None
                or message["seq"] > self._retained(message["queue"])):
            return
        self._remove_message(message["queue"], message["seq"], message)

    def _retained(self, queue: str) -> int:
        """Validated retained prefix of ``retain.json`` (0 when absent)."""
        return self._retention(queue).seq

    def _retain_last(self, queue: str, declaration: Queue) -> None:
        """Keep the newest count; refs to older bodies keep them id-addressable."""
        head = self._stored_head(queue)
        state, budget = self._prepare_retention(queue, head)
        prefix = state.seq
        for seq in range(prefix + 1, min(head - declaration.retain_last, prefix + budget) + 1):
            message = self._message(queue, seq)
            if message is not None:
                if not self._refs_to(message["id"]):
                    self._remove_message(queue, seq, message)
            elif not self._proven_gap(queue, seq):
                break
            prefix = seq
        if prefix != state.seq:
            self._finish_retention(queue, prefix, max(state.scanned, prefix), prefix + 1)

    def _retain(self, queue: str, declaration: Queue, stamp: dt.datetime) -> None:
        """Revisit a pinned prefix and scan new work, never using scan progress as proof."""
        head = self._stored_head(queue)
        state, budget = self._prepare_retention(queue, head)
        if not budget:
            return
        prefix, scanned, sweep = state.seq, state.scanned, state.sweep
        try:
            cutoff = stamp - dt.timedelta(days=declaration.retain_days)
        except OverflowError:
            return

        def retirement_status(message: dict, seq: int) -> str:
            try:
                if _instant(message["at"], "message time") > cutoff:
                    return "later"
            except (Denied, KeyError):
                return "corrupt"
            if any(reader == "role:*" for reader in declaration.read):
                return "unknown"
            if (self._replaced_by(queue, seq) is None
                    and any(not self.delivered(queue, seq, reader)
                            for reader in declaration.read)):
                return "undelivered"
            return "ready"

        new_prefix = prefix
        prefix_examined = prefix
        hard_stop = False
        deletable: list[dict] = []

        # Reconsider enough of the contiguous prefix to advance it when its
        # first blocker disappears. A reference stops this small phase but
        # does not prevent sweeping older high-water or scanning a new tail.
        prefix_budget = min(budget, MAX_RETENTION_SCAN // 4, scanned - prefix)
        for seq in range(prefix + 1, min(scanned, prefix + prefix_budget) + 1):
            budget -= 1
            message = self._message(queue, seq)
            if message is None:
                if not self._proven_gap(queue, seq):
                    hard_stop = True
                    break
                new_prefix = prefix_examined = seq
                continue
            status = retirement_status(message, seq)
            if status != "ready":
                hard_stop = True
                break
            if self._refs_to(message["id"]):
                prefix_examined = seq
                break
            deletable.append({"queue": queue, "seq": seq, "id": message["id"],
                              "refs": message.get("refs", [])})
            new_prefix = prefix_examined = seq

        # The prefix phase already examined everything through this point.
        # Continue a circular, bounded sweep through the previously-scanned
        # region so expired bodies left by a crash or old references are not
        # stranded behind the current prefix forever.
        sweep_cursor = max(sweep, prefix_examined + 1, new_prefix + 1)
        if sweep_cursor > scanned:
            sweep_cursor = new_prefix + 1
        if not hard_stop and scanned > new_prefix:
            middle_budget = min(MAX_RETENTION_SCAN // 2, budget)
            middle_end = min(scanned, sweep_cursor + middle_budget - 1)
            for seq in range(sweep_cursor, middle_end + 1):
                budget -= 1
                message = self._message(queue, seq)
                if message is None:
                    if not self._proven_gap(queue, seq):
                        hard_stop = True
                        break
                    sweep_cursor = seq + 1
                    continue
                status = retirement_status(message, seq)
                if status == "corrupt":
                    hard_stop = True
                    break
                if status == "ready" and not self._refs_to(message["id"]):
                    deletable.append({"queue": queue, "seq": seq, "id": message["id"],
                                      "refs": message.get("refs", [])})
                sweep_cursor = seq + 1

        tail_examined = scanned
        tail_blocked = new_prefix < scanned
        if not hard_stop and budget:
            tail_end = min(head, scanned + budget)
            for seq in range(scanned + 1, tail_end + 1):
                budget -= 1
                message = self._message(queue, seq)
                if message is None:
                    if self._proven_gap(queue, seq):
                        if not tail_blocked:
                            new_prefix = seq
                        tail_examined = seq
                        continue
                    break  # unexplained post-migration gap holds progress
                status = retirement_status(message, seq)
                if status != "ready":
                    break
                if self._refs_to(message["id"]):
                    tail_blocked = True
                    tail_examined = seq
                    continue
                deletable.append({"queue": queue, "seq": seq, "id": message["id"],
                                  "refs": message.get("refs", [])})
                if not tail_blocked:
                    new_prefix = seq
                tail_examined = seq

        for message in deletable:
            self._remove_message(queue, message["seq"], message)

        final_sweep = max(sweep_cursor, new_prefix + 1)
        if final_sweep > tail_examined:
            final_sweep = new_prefix + 1
        if (new_prefix, tail_examined, final_sweep) != (prefix, scanned, sweep):
            self._finish_retention(queue, new_prefix, tail_examined, final_sweep)
