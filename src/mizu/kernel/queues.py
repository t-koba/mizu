"""Declared message queues: authenticated append, delivery facts, refs and retention.

Layout under the project root:
  queues/<queue>/messages/<seq:020d>.json  immutable messages, create-only
  queues/<queue>/head.json                 last assigned sequence (derived)
  queues/<queue>/delivery/<seq:020d>/<principal>.json  create-only delivery facts
  queues/<queue>/prompt_notice/<seq:020d>/<principal>.json  retrieval notice for a handed prompt-budget stub
  queues/<queue>/skip/<principal>.json     derived delivered runs and deadline gates
  queues/<queue>/skip/ack.<principal>.json derived acknowledged runs bound to destination revision
  queues/<queue>/{cursors,woken}/          legacy reader state converted on first use
  queues/delivery-migration.json           one-time cursor/woken conversion marker
  queues/<queue>/retain.json               prefix, scan, sweep and revision, with bounded
                                           legacy migration or marker compaction progress
  queues/<queue>/pruned/<seq:020d>.json    exact prune fact, retired with the prefix
  queues/<queue>/replaced/<seq:020d>.json  derived: the id of the message that replaced <seq>
  queues/<queue>/removed/<seq:020d>.json   derived: who removed <seq> and when
  queues/<queue>/query-key.json           lazy continuation key, retired before message,
                                           incoming-reference or delivery-view changes
  queues/<queue>/query-fence-key.json     stable bounded-window continuation key
  queues/<queue>/query-generation.json     durable content-mutation token (incarnation plus
                                           counter), bumped before retroactive
                                           sequence-content changes (replacement appends
                                           mutate the predecessor and advance; ordinary
                                           appends, deliveries or reference-index updates
                                           never advance)
  queues/<queue>/citations.sqlite3        retained publication candidate slots and coverage
  queues/<queue>/query-index.sqlite3      opt-in scalar candidate/live keys and per-value witnesses
  queues/<queue>/operations/<op:020d>.json  immutable versioned request facts and fingerprint
  queues/<queue>/operation.json            operation head, clock and bounded expiry range
  queues/<queue>/dead-{0,1}/<seq>.json      dead identities rotating via dead.json
  queues/ids/<id>.json                     global id -> (queue, seq, operation and retired-ref pins)
  queues/ids-legacy/                       frozen index drained during identity migration
  queues/replacement-{previous,next}/      id reservations backed by the other live body
  queues/refs/<id>/to.json                 bounded {id, queue, seq, author} pointers to referrers;
                                           legacy pointers may omit author, which is unknown
  queues/intent.json                       one in-flight append/removal (crash recovery)
  queues/{retire-next.d,retire.d}/<id>.json durable retirement intents in reserved rotating buckets
  queues/retire-phase.bin                 empty selects retire.d; absent selects retire-next.d
  queues/retire-conflicts.d/               quarantined duplicates and legacy evidence, never cleanup authority
  queues/retire/                            legacy source; standard queue-root entries are preserved
  locks/queues.lock                        serialises writes
  wake/<role>                              touched on a due append or a declared
                                           removal wake for a reader of the message

Trust: queue declarations are operator configuration; writers supply only a
body and are bound to an authenticated principal by the caller. Validation is
fail-closed and carries no queue name, role name or message meaning. Message
files are create-only and complete; the queue lock serialises writes and the
bounded retention that appends and reads may run, completing an interrupted
queue operation before another read or write. An explicit removal first records
a shared operation intent; recovery writes the operation record and removal
fact, then unlinks the body and touches captured wakes. Per-message retirement
intents replay dependent index cleanup. Bounded operation expiry and a rotating
tombstone sweep release identities after their live dependencies end.
"""
from __future__ import annotations

import contextlib
from contextvars import ContextVar
import dataclasses
import datetime as dt
import errno
import itertools
import os
import re
import secrets
import sqlite3
import stat
from pathlib import Path
from types import MappingProxyType
from typing import Any, Iterator, Mapping, Sequence

from ..errors import Busy, ConfigError, Denied, LimitExceeded
from ..fs import (ATOMIC_WRITE_TEMP_PREFIX, atomic_write, can_reuse_lock, canonical, digest, identifier,
                  loads_finite, lock, mkdir, now as clock, rename_exclusive, safe_read,
                  safe_read_info, safe_read_stream, sync_dir)

#: Mechanism bounds: one MiB body (docs/kernel.md), pages of 64 capped at 512,
#: bounded reference indexes and retention work per append/read.
MAX_BODY_BYTES = 1024 * 1024
MAX_MESSAGE_BYTES = 1024 * 1024 + 65536
PAGE_MAX = 512
PAGE_DEFAULT = 64
MAX_REFS = 512
#: Fits MAX_REFS exact (id, queue, seq) retired-ref pins plus pointer fields.
MAX_ID_POINTER_BYTES = MAX_REFS * 128 + 512
#: Fixed identity and digest fields bound each prompt-budget retrieval notice.
MAX_PROMPT_NOTICE_BYTES = 512
MAX_RETENTION_SCAN = 256
#: Sequence positions backfilled per scoped query while holding the queue lock.
MAX_QUERY_INDEX_SCAN = 64
#: Per-message writes from opted-in indexes remain bounded by configuration.
MAX_QUERY_INDEXES = 128
#: Retirement intents reconciled per retention pass, never unbounded storage.
MAX_RETIRE_RECONCILE = MAX_RETENTION_SCAN
MAX_RETAIN_LAST = 64
DELIVERY_MAX_PRINCIPALS = 512
DEFAULT_RETAIN_DAYS = 30
DEFAULT_OPERATION_RETAIN_DAYS = 30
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
_NOTICE_KEYS = frozenset({"id", "body_digest", "refs_digest", "at", "unit"})
_REMOVED_KEYS = frozenset({"by", "at", "id"})
_BOUND_REMOVED_KEYS = _REMOVED_KEYS | {"binding"}
_LEGACY_REMOVAL_BINDING_KEYS = frozenset({"author", "body_digest", "refs_digest"})
_REMOVAL_BINDING_KEYS = _LEGACY_REMOVAL_BINDING_KEYS | {"deliver_at"}
#: Facts written before the id was carried inline; pointer lookup is a fallback.
_LEGACY_REMOVED_KEYS = frozenset({"by", "at"})
_LEGACY_OPERATION_KEYS = frozenset({
    "operation", "kind", "queue", "seq", "id", "author", "at", "fingerprint", "caller",
})
_OPERATION_TARGET_KEYS = frozenset({"predecessor_id", "predecessor_seq"})
_OPERATION_VERSION = 1
_SKIP_KEYS = frozenset({"runs", "gates"})
_SKIP_UNTIL_KEYS = frozenset({"runs", "gates", "until"})
_RETIRE_BUCKETS = ("retire-next.d", "retire.d")
_LEGACY_RETIRE_BUCKET = "retire"
# The legacy bucket collides with a legal queue name. Leave the queue's
# documented root entries in place while draining only its other entries.
_QUEUE_ROOT_ENTRIES = frozenset({
    "cursors", "dead-0", "dead-1", "dead.json", "delivery", "head.json",
    "messages", "operation.json", "operations", "prompt_notice", "pruned", "query-key.json",
    "query-generation.json", "query-fence-key.json",
    "citations.sqlite3", "citations.sqlite3-journal",
    "query-index.sqlite3", "query-index.sqlite3-journal",
    "removed", "replaced", "retain.json", "skip", "woken",
})
_RETIRE_KEYS = frozenset({"id", "queue", "seq", "id_generated", "refs", "pruned", "replaces"})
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


def _concrete_actor(value: Any, where: str) -> str:
    """Validate one concrete auditor/target principal (never the role wildcard)."""
    if not isinstance(value, str) or not PRINCIPAL.fullmatch(value) or value == "role:*":
        raise ConfigError(f"{where}: invalid auditor principal {value!r}")
    return value


def _delivery_audit(value: Any, where: str, read: tuple[str, ...]) -> Mapping[str, tuple[str, ...]]:
    """Validate a per-queue auditor -> delivery-target mapping against read grants."""
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise ConfigError(f"{where} must be a table of auditor to target principals")
    result: dict[str, tuple[str, ...]] = {}
    for auditor, targets in value.items():
        auditor = _concrete_actor(auditor, f"{where}.{auditor}")
        if not isinstance(targets, list) or not targets:
            raise ConfigError(f"{where}.{auditor} must be a non-empty list of principals")
        seen: list[str] = []
        for target in targets:
            target = _concrete_actor(target, f"{where}.{auditor}")
            if target == auditor:
                raise ConfigError(f"{where}.{auditor} must not list the auditor itself")
            seen.append(target)
        if len(set(seen)) != len(seen):
            raise ConfigError(f"{where}.{auditor} has duplicates")
        if not allows(read, auditor):
            raise ConfigError(f"{where}.{auditor} requires queue read access")
        for target in seen:
            if not allows(read, target):
                raise ConfigError(f"{where}.{auditor} target {target!r} requires queue read access")
        result[auditor] = tuple(sorted(seen))
    return MappingProxyType(result)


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
    removal_binding: bool = False
    operation_retain_days: int = DEFAULT_OPERATION_RETAIN_DAYS
    query_indexes: tuple[str, ...] = ()
    query_live_indexes: tuple[str, ...] = ()
    expire_unread: bool = False
    expire_with_ref_targets: tuple[str, ...] = ()
    ack_queue: str | None = None
    until_ack: bool = False
    generic_write: bool | None = None
    independent_delivery: bool = False
    snapshot_refs: tuple[str, ...] = ()
    publication_refs: tuple[str, ...] = ()
    delivery_audit: Mapping[str, tuple[str, ...]] = dataclasses.field(default_factory=dict)

    def pending_ack(self, actor: str) -> str | None:
        return self.ack_queue if self.until_ack and actor.startswith("role:") else None

    def reference_ids(self, body: Mapping, *, publications=False) -> Iterator[str]:
        # Historical events need not satisfy unrelated current schema fields.
        for ref in self.publication_refs if publications else self.snapshot_refs:
            selector, _, path = ref.rpartition(":")
            if selector:
                key, expected = selector.split("=")
                if self.fields[key].validate(body.get(key)) != expected:
                    continue
            name, _, member = path.partition(".")
            value = self.fields[name].validate(body.get(name))
            if value is None:
                continue
            if member:
                try:
                    obj = loads_finite(value, object_pairs_hook=_unique_retention_keys)
                except (ValueError, RecursionError) as exc:
                    raise Denied(f"Invalid JSON for reference {ref}") from exc
                if obj is None and not publications:
                    continue
                if not isinstance(obj, dict):
                    raise Denied(f"Invalid object for reference {ref}")
                optional = publications or member.endswith("?")
                member = member.removesuffix("?")
                if optional and member not in obj:
                    continue
                value = obj.get(member)
                if not isinstance(value, str) or not _DIGEST.fullmatch(value):
                    raise Denied(f"Invalid digest for reference {ref}")
            yield value


def _references(spec, fields, where, option):
    refs = spec.get(option, [])
    if (not isinstance(refs, list) or any(not isinstance(ref, str) for ref in refs)
            or len({ref.removesuffix("?") for ref in refs}) != len(refs)):
        raise ConfigError(f"{where}.{option} must list distinct paths")
    for ref in refs:
        selector, colon, path = ref.rpartition(":")
        if colon:
            key, _, expected = selector.partition("=")
            if (key not in fields or not fields[key].required
                    or not NAME.fullmatch(expected) or expected not in fields[key].values):
                raise ConfigError(f"Invalid selector for {where}.{option}")
        key, dot, member = path.partition(".")
        if option == "snapshot_refs":
            member = member.removesuffix("?")
        if (key not in fields or fields[key].type != ("string" if dot else "digest")
                or (dot and not NAME.fullmatch(member))):
            raise ConfigError(f"{where}.{option} requires digest fields or string.member")
    return tuple(refs)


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
                               "schema", "replace", "remove", "remove_wake", "removal_binding",
                               "operation_retain_days",
                               "query_indexes", "query_live_indexes", "expire_unread",
                               "expire_with_ref_targets", "ack_queue", "until_ack", "generic_write",
                               "independent_delivery",
                               "delivery_audit", "snapshot_refs", "publication_refs"}), where)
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
        removal_binding = spec.get("removal_binding", False)
        if type(removal_binding) is not bool:
            raise ConfigError(f"{where}.removal_binding must be a boolean")
        generic_write = spec.get("generic_write")
        if "generic_write" in spec and type(generic_write) is not bool:
            raise ConfigError(f"{where}.generic_write must be a boolean")
        independent_delivery = spec.get("independent_delivery", False)
        if type(independent_delivery) is not bool:
            raise ConfigError(f"{where}.independent_delivery must be a boolean")
        until_ack = spec.get("until_ack", False)
        if type(until_ack) is not bool:
            raise ConfigError(f"{where}.until_ack must be a boolean")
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
        def retention_days(key: str, default: int, *, allow_zero: bool = False) -> int:
            days = spec.get(key, default)
            minimum = 0 if allow_zero else 1
            if type(days) is not int or days < minimum:
                expectation = "a non-negative integer" if allow_zero else "a positive integer"
                raise ConfigError(f"{where}.{key} must be {expectation}")
            try:
                dt.timedelta(days=days)
            except OverflowError:
                raise ConfigError(f"{where}.{key} is out of range") from None
            return days

        days = retention_days("retain_days", DEFAULT_RETAIN_DAYS, allow_zero=True)
        expire_unread = spec.get("expire_unread", False)
        if type(expire_unread) is not bool:
            raise ConfigError(f"{where}.expire_unread must be a boolean")
        if expire_unread and (days == 0 or retain_last is not None):
            raise ConfigError(f"{where}.expire_unread requires positive retain_days and no retain_last")
        ref_targets = spec.get("expire_with_ref_targets", [])
        if (not isinstance(ref_targets, list)
                or any(not isinstance(target, str) or target not in raw for target in ref_targets)
                or len(set(ref_targets)) != len(ref_targets)):
            raise ConfigError(f"{where}.expire_with_ref_targets must list distinct declared queues")
        if ref_targets and (days == 0 or retain_last is not None):
            raise ConfigError(f"{where}.expire_with_ref_targets requires positive retain_days and no retain_last")
        ack_queue = spec.get("ack_queue")
        if "ack_queue" in spec and (not isinstance(ack_queue, str) or ack_queue not in raw):
            raise ConfigError(f"{where}.ack_queue must name a declared queue")
        operation_days = retention_days("operation_retain_days", DEFAULT_OPERATION_RETAIN_DAYS)
        schema = spec.get("schema", {})
        if not isinstance(schema, Mapping):
            raise ConfigError(f"{where}.schema must be a table")
        fields = {_name(_key, f"{where}.schema"): _field(_key, value, f"{where}.schema.{_key}")
                  for _key, value in schema.items()}
        indexes = spec.get("query_indexes", [])
        if (not isinstance(indexes, list) or len(indexes) > MAX_QUERY_INDEXES
                or any(not isinstance(key, str) or key not in fields or fields[key].type == "list"
                       for key in indexes)
                or len(set(indexes)) != len(indexes)):
            raise ConfigError(f"{where}.query_indexes must list at most {MAX_QUERY_INDEXES} "
                              "distinct declared scalar fields")
        live_indexes = spec.get("query_live_indexes", [])
        if (not isinstance(live_indexes, list) or len(live_indexes) > len(indexes)
                or any(not isinstance(key, str) or key not in indexes for key in live_indexes)
                or len(set(live_indexes)) != len(live_indexes)):
            raise ConfigError(f"{where}.query_live_indexes must be a distinct subset of query_indexes")
        result[name] = Queue(name=name, write=write, read=read, wake=wake, retain_days=days,
                             retain_last=retain_last,
                             snapshot_refs=_references(spec, fields, where, "snapshot_refs"),
                             publication_refs=_references(spec, fields, where, "publication_refs"),
                             fields=MappingProxyType(fields),
                             replace=replace, remove=remove, remove_wake=remove_wake,
                             removal_binding=removal_binding, operation_retain_days=operation_days,
                             query_indexes=tuple(sorted(indexes)),
                             query_live_indexes=tuple(sorted(live_indexes)),
                             expire_unread=expire_unread, expire_with_ref_targets=tuple(ref_targets),
                             ack_queue=ack_queue, until_ack=until_ack, generic_write=generic_write,
                             independent_delivery=independent_delivery,
                             delivery_audit=_delivery_audit(spec.get("delivery_audit"), f"{where}.delivery_audit", read))
    for name, decl in result.items():
        ack = decl.ack_queue
        if ack is None:
            if decl.until_ack:
                raise ConfigError(f"queues.{name}.until_ack needs ack_queue")
            continue
        if ack == name:
            raise ConfigError(f"queues.{name}.ack_queue must not name itself")
        dest = result[ack]
        if dest.ack_queue is not None:
            raise ConfigError(
                f"queues.{ack} is an acknowledgement destination and must not set ack_queue")
        if ("host" not in dest.write or any(p.startswith("role:") for p in dest.write)
                or "operator" in dest.write):
            raise ConfigError(
                f"queues.{ack}.write must be host-only for acknowledgement destination")
        if "host" not in dest.read:
            raise ConfigError(
                f"queues.{ack}.read must include host for acknowledgement destination")
        if "host" not in decl.read:
            raise ConfigError(
                f"queues.{name}.read must include host for acknowledgement source")
        if dest.retain_last is not None:
            raise ConfigError(
                f"queues.{ack}.retain_last cannot be used for acknowledgement refs")
        if decl.until_ack and dest.retain_days and name not in dest.expire_with_ref_targets:
            raise ConfigError(f"queues.{ack} must retain acknowledgements while {name} is live")
        protocol_fields = {"source_queue": "string", "source_id": "id",
                           "source_digest": "digest", "source_refs_digest": "digest",
                           "ack_token": "digest", "principal": "principal"}
        if dest.fields:
            if any(field not in protocol_fields for field, spec in dest.fields.items()
                   if spec.required):
                raise ConfigError(
                    f"queues.{ack}.schema has a required field the acknowledgement cannot supply")
            for field, kind in protocol_fields.items():
                spec = dest.fields.get(field)
                if spec is None or spec.type != kind or not spec.required:
                    raise ConfigError(
                        f"queues.{ack}.schema must require acknowledgement field {field!r} as {kind}")
                if (field == "source_queue" and spec.values and name not in spec.values):
                    raise ConfigError(
                        f"queues.{ack}.schema.source_queue must allow {name!r}")
                if (field == "source_queue" and spec.max is not None
                        and len(name) > spec.max):
                    raise ConfigError(
                        f"queues.{ack}.schema.source_queue is too short for {name!r}")
    return MappingProxyType(result)


@dataclasses.dataclass(frozen=True)
class AckSource:
    queue: str
    id: str
    body_digest: str
    refs_digest: str
    ack_queue: str

    def token(self, role):
        return digest(canonical(["queue-message-ack-v1", role, self.queue, self.id,
                                 self.body_digest, self.refs_digest]))

    @classmethod
    def bind(cls, message, destination):
        return cls(message["queue"], message["id"], digest(canonical(message["body"])),
                   digest(canonical(message["refs"])), destination)

    def body(self, actor, token):
        return {"source_queue": self.queue, "source_id": self.id,
                "source_digest": self.body_digest, "source_refs_digest": self.refs_digest,
                "ack_token": token, "principal": actor}

    def matches(self, receipt, actor, token):
        return (receipt["queue"] == self.ack_queue and receipt["id"] == token[:32]
                and receipt["author"] == "host" and receipt["refs"] == [self.id]
                and receipt.get("deliver_at") is None and "replaces" not in receipt
                and receipt["body"] == self.body(actor, token))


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


@dataclasses.dataclass(frozen=True)
class _QueryKeys:
    """One indexed source and its independent coverage and per-value witness."""

    db: sqlite3.Connection
    live: bool = False

    def _execute(self, sql: str, params: tuple = ()) -> sqlite3.Cursor:
        # Only the fixed internal table prefix is interpolated.
        return self.db.execute(sql.format(p="live_" if self.live else ""), params)

    def create(self) -> None:
        self._execute("CREATE TABLE {p}coverage (field TEXT PRIMARY KEY, kind TEXT NOT NULL, "
                      "head INTEGER NOT NULL, epoch TEXT NOT NULL) WITHOUT ROWID")
        self._execute("CREATE TABLE {p}keys (seq INTEGER NOT NULL, field TEXT NOT NULL, value BLOB, "
                      "PRIMARY KEY (seq, field)) WITHOUT ROWID")
        self._execute("CREATE INDEX {p}candidates ON {p}keys (field, value, seq)")
        self._execute("CREATE TABLE {p}witness (field TEXT NOT NULL, value BLOB NOT NULL, "
                      "count INTEGER NOT NULL, PRIMARY KEY (field, value)) WITHOUT ROWID")

    def declare(self, declaration: Queue) -> tuple[str, ...]:
        names = declaration.query_live_indexes if self.live else declaration.query_indexes
        fields = {name: declaration.fields[name].type for name in names}
        for name, kind in self._execute("SELECT field, kind FROM {p}coverage").fetchall():
            if fields.get(name) == kind:
                del fields[name]
            else:
                self._execute("DELETE FROM {p}keys WHERE field=?", (name,))
                self._execute("DELETE FROM {p}witness WHERE field=?", (name,))
                self._execute("DELETE FROM {p}coverage WHERE field=?", (name,))
        for name, kind in fields.items():
            self._execute("INSERT INTO {p}coverage VALUES (?, ?, 0, ?)",
                          (name, kind, secrets.token_hex(16)))
        return names

    def record(self, seq: int, field: str, value: bytes) -> None:
        old = self._execute("SELECT value FROM {p}keys WHERE seq=? AND field=?", (seq, field)).fetchone()
        if old is not None:
            if old[0] == value:
                return
            self._decrement(field, old[0])
        self._execute("INSERT OR REPLACE INTO {p}keys VALUES (?, ?, ?)", (seq, field, value))
        self._execute("INSERT INTO {p}witness VALUES (?, ?, 1) "
                      "ON CONFLICT (field, value) DO UPDATE SET count=count+1", (field, value))

    def _decrement(self, field: str, value: bytes | None) -> None:
        if value is not None:
            self._execute("UPDATE {p}witness SET count=count-1 WHERE field=? AND value=?", (field, value))
            self._execute("DELETE FROM {p}witness WHERE field=? AND value=? AND count<=0", (field, value))

    def expire(self, start: int, stop: int) -> None:
        for field, value in self._execute("SELECT field, value FROM {p}keys WHERE seq BETWEEN ? AND ?",
                                          (start, stop)):
            self._decrement(field, value)
        self._execute("DELETE FROM {p}keys WHERE seq BETWEEN ? AND ?", (start, stop))

    def appended(self, seq: int) -> None:
        self._execute("UPDATE {p}coverage SET head=? WHERE head=?", (seq, seq - 1))

    def cover(self, store: QueueStore, declaration: Queue, field: QueueField,
              head: int, retention: _Retention) -> str:
        # ``head`` is the coverage target: the live head for unbounded reads
        # and the pinned fence for bounded windows. The durable coverage head
        # may already lie beyond a fence after an unbounded read indexed
        # further; that still covers the fence and must not backfill above it.
        if retention.legacy_next is not None:
            raise Busy("Queue retention history is still being reconciled")
        queue, name = declaration.name, field.name
        actual = store._stored_head(queue)
        if type(actual) is not int or not 0 <= actual <= INTEGER_LIMIT:
            raise Denied("Corrupt queue sequence boundary")
        if type(head) is not int or not 0 <= head <= actual:
            raise Denied("Invalid queue query index coverage")
        with self.db:
            self.declare(declaration)
            covered, epoch = self._execute("SELECT head, epoch FROM {p}coverage WHERE field=?", (name,)).fetchone()
            if (type(covered) is not int or not 0 <= covered <= actual
                    or not isinstance(epoch, str) or not _ID.fullmatch(epoch)):
                raise Denied("Invalid queue query index coverage")
            if covered >= head:
                if (not self.live
                        and self.sequences(name, None, retention.seq, head).fetchone() is not None):
                    raise Denied("Queue query index cannot scope a historical removal")
                return epoch
            start = max(covered, retention.seq)
            stop = min(head, start + MAX_QUERY_INDEX_SCAN)
            for seq in range(start + 1, stop + 1):
                message = store._message(queue, seq)
                if message is not None:
                    self.record(seq, name, store._index_value(field, message.get("body")))
                elif store._removed_record_present(queue, seq):
                    if store._removed(queue, seq) is None:
                        raise Denied("Corrupt queue removal fact")
                    if not self.live:
                        # Preserve a key already recorded by removal. SQL NULL
                        # marks a historical removal whose key is unknown.
                        self._execute("INSERT OR IGNORE INTO keys VALUES (?, ?, NULL)", (seq, name))
                elif not store._pruned(queue, seq):
                    raise Denied(f"Unexplained queue sequence gap at {seq}")
            if stop != covered:
                self._execute("UPDATE {p}coverage SET head=? WHERE field=?", (stop, name))
        if stop < head:
            raise Busy("Queue query index backfill is incomplete; retry")
        if not self.live and self.sequences(name, None, retention.seq, head).fetchone() is not None:
            raise Denied("Queue query index cannot scope a historical removal")
        return epoch

    def sequences(self, field: str, value: bytes | None, prefix: int, start: int) -> sqlite3.Cursor:
        return self._execute("SELECT seq FROM {p}keys INDEXED BY {p}candidates "
                             "WHERE field=? AND value IS ? AND seq>? AND seq<=? ORDER BY seq DESC",
                             (field, value, prefix, start))

    def count(self, field: str, value: bytes) -> int:
        """Read the maintained candidate total for a scope in bounded work."""
        found = self._execute("SELECT count FROM {p}witness WHERE field=? AND value=?", (field, value)).fetchone()
        expected = found[0] if found is not None else 0
        if type(expected) is not int or expected < 0:
            raise Denied("Queue query index witness is corrupt")
        return expected

    def count_range(self, field: str, value: bytes | None, low_exclusive: int, high_inclusive: int) -> int:
        """Count indexed candidates in ``(low_exclusive, high_inclusive]`` in bounded work."""
        if type(low_exclusive) is not int or type(high_inclusive) is not int:
            raise Denied("Corrupt queue query index range")
        if high_inclusive < low_exclusive:
            return 0
        try:
            found = self._execute(
                "SELECT COUNT(*) FROM {p}keys INDEXED BY {p}candidates "
                "WHERE field=? AND value IS ? AND seq>? AND seq<=?",
                (field, value, low_exclusive, high_inclusive)).fetchone()
        except Exception as exc:
            raise Denied("Queue query index is unavailable") from exc
        if found is None or type(found[0]) is not int or found[0] < 0:
            raise Denied("Queue query index witness is corrupt")
        return found[0]


#: Bounded header bytes read only to classify a message author. The author
#: key precedes the body in canonical JSON, so this prefix never scales with
#: body size.
_AUTHOR_PREFIX_BYTES = 4096
#: Bounded tail bytes used to recover a message id without decoding the
#: body. Canonical keys sort the body before the id, queue and refs, and the
#: suffix after the body stays below ``MAX_REFS`` id references plus small
#: fields, so this tail never scales with large body size.
_MESSAGE_SUFFIX_BYTES = 32768


class _CandidateUnavailable(Denied):
    """Database failure, distinct from unsafe paths and queue validation."""


@dataclasses.dataclass(frozen=True)
class _AuthorKeys:
    """Maintained author candidates for body-free metadata-only queue queries."""

    db: sqlite3.Connection

    def create(self) -> None:
        self.db.execute("CREATE TABLE author_coverage "
                        "(slot INTEGER PRIMARY KEY CHECK(slot=1), head INTEGER NOT NULL) WITHOUT ROWID")
        self.db.execute("CREATE TABLE author_keys "
                        "(seq INTEGER PRIMARY KEY, id TEXT NOT NULL, author TEXT NOT NULL) WITHOUT ROWID")
        self.db.execute("CREATE INDEX author_candidates ON author_keys(author, seq)")

    def covered(self) -> int | None:
        rows = self.db.execute("SELECT slot, head FROM author_coverage").fetchall()
        if not rows:
            return None
        if (len(rows) != 1 or type(rows[0][0]) is not int or rows[0][0] != 1
                or type(rows[0][1]) is not int or rows[0][1] < 0):
            raise Denied("Queue author index is corrupt")
        return rows[0][1]

    def cover_to(self, head: int) -> None:
        if type(head) is not int or head < 0:
            raise Denied("Queue author index coverage is corrupt")
        if self.covered() is None:
            self.db.execute("INSERT INTO author_coverage VALUES (1, ?)", (head,))
        else:
            self.db.execute("UPDATE author_coverage SET head=? WHERE slot=1", (head,))

    def advance_append(self, seq: int) -> None:
        """Advance only across a contiguous append, never over legacy history."""
        covered = self.covered()
        if covered is None and seq == 1:
            self.cover_to(0)
            covered = 0
        if covered == seq - 1:
            self.cover_to(seq)

    def record(self, seq: int, message_id: str, author: str) -> None:
        if (type(seq) is not int or seq < 1 or not isinstance(message_id, str)
                or not _ID.fullmatch(message_id) or not isinstance(author, str)
                or not PRINCIPAL.fullmatch(author) or author == "role:*"):
            raise Denied("Queue author index record is corrupt")
        self.db.execute("INSERT OR REPLACE INTO author_keys VALUES (?, ?, ?)",
                        (seq, message_id, author))

    def forget(self, seq: int) -> None:
        self.db.execute("DELETE FROM author_keys WHERE seq=?", (seq,))

    def expire(self, start: int, stop: int) -> None:
        self.db.execute("DELETE FROM author_keys WHERE seq BETWEEN ? AND ?", (start, stop))

    def expire_through(self, prefix: int) -> None:
        self.db.execute("DELETE FROM author_keys WHERE seq<=?", (prefix,))

    def has(self, author: str, low_exclusive: int, start: int) -> sqlite3.Cursor:
        if not isinstance(author, str) or type(low_exclusive) is not int or type(start) is not int:
            raise Denied("Corrupt queue author index range")
        try:
            return self.db.execute("SELECT 1 FROM author_keys INDEXED BY author_candidates "
                                   "WHERE author=? AND seq>? AND seq<=? LIMIT 1",
                                   (author, low_exclusive, start))
        except Exception as exc:
            raise Denied("Queue author index is unavailable") from exc

    def sequences(self, author: str, low_exclusive: int, start: int) -> sqlite3.Cursor:
        if not isinstance(author, str) or type(low_exclusive) is not int or type(start) is not int:
            raise Denied("Corrupt queue author index range")
        try:
            return self.db.execute("SELECT seq, id, author FROM author_keys INDEXED BY author_candidates "
                                   "WHERE author=? AND seq>? AND seq<=? ORDER BY seq DESC",
                                   (author, low_exclusive, start))
        except Exception as exc:
            raise Denied("Queue author index is unavailable") from exc


class ExpectedReferenceUnavailable(Denied):
    """The exact reference is gone, differs, or is no longer the guarded tail."""


@dataclasses.dataclass(frozen=True)
class _IdlePrefix:
    head: int
    observed: dt.datetime
    earliest: tuple[dt.datetime, int] | None


class QueueStore:
    def __init__(self, root: Path, queues: Mapping[str, Queue]):
        self.root = Path(root)
        self.queues = dict(queues)
        self._idle_prefix: dict[tuple[str, str], _IdlePrefix] = {}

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

    def _query_generation_path(self, queue: str) -> Path:
        return self.root / self._relative(queue, "query-generation.json")

    def _query_fence_key_path(self, queue: str) -> Path:
        return self.root / self._relative(queue, "query-fence-key.json")

    def _query_generation(self, queue: str, *, create: bool = True) -> str:
        """Durable content-mutation token for bounded queue queries.

        The token is ``"<incarnation>:<counter>"`` where ``incarnation`` is a
        per-queue random 32-hex epoch created with the file and ``counter``
        advances before any retroactive change to retained sequence content
        (explicit removals, retention pruning, tombstone expiry/pruning,
        predecessor ``replaced_by`` changes from replacement appends and
        other mutations of already-assigned sequences). Ordinary appends
        without predecessor mutation, delivery facts and reference-index
        updates never advance it; the existing continuation key already
        rotates for those joined views. A missing file creates a fresh
        incarnation at counter zero so deletion cannot repeat a previously
        issued revision; corrupt state fails closed rather than resetting.
        """
        name = self._relative(queue, "query-generation.json")
        stored = self._retention_json(name, "Corrupt queue query generation")
        if stored is None:
            if not create:
                return ""
            incarnation = secrets.token_hex(16)
            atomic_write(self._query_generation_path(queue),
                         canonical({"incarnation": incarnation, "generation": 0}))
            return f"{incarnation}:0"
        if (set(stored) != {"incarnation", "generation"}
                or not isinstance(stored["incarnation"], str)
                or _ID.fullmatch(stored["incarnation"]) is None
                or type(stored["generation"]) is not int
                or not 0 <= stored["generation"] <= INTEGER_LIMIT):
            raise Denied("Corrupt queue query generation")
        return f"{stored['incarnation']}:{stored['generation']}"

    def _bump_query_generation(self, queue: str) -> str:
        """Advance the content token before a retroactive mutation.

        Bump-first is crash-safe in the stale direction: a crash between the
        bump and the mutation leaves a spurious advance (extra staleness),
        while the mutation itself is replayed from its durable intent. A
        missing bump would hide a retroactive change, so callers bump before
        the body, marker or tombstone mutation under the queue lock. A
        missing file creates a fresh incarnation at counter one so deletion
        cannot hide the mutation; corrupt state fails closed.
        """
        if queue not in self.queues:
            return f"{'0' * 32}:0"
        name = self._relative(queue, "query-generation.json")
        stored = self._retention_json(name, "Corrupt queue query generation")
        if stored is None:
            incarnation = secrets.token_hex(16)
            atomic_write(self._query_generation_path(queue),
                         canonical({"incarnation": incarnation, "generation": 1}))
            return f"{incarnation}:1"
        if (set(stored) != {"incarnation", "generation"}
                or not isinstance(stored["incarnation"], str)
                or _ID.fullmatch(stored["incarnation"]) is None
                or type(stored["generation"]) is not int
                or not 0 <= stored["generation"] <= INTEGER_LIMIT):
            raise Denied("Corrupt queue query generation")
        generation = stored["generation"]
        if generation >= INTEGER_LIMIT:
            raise Denied("Queue query generation exhausted")
        following = generation + 1
        atomic_write(self._query_generation_path(queue),
                     canonical({"incarnation": stored["incarnation"], "generation": following}))
        return f"{stored['incarnation']}:{following}"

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

    @contextlib.contextmanager
    def _query_index(self, queue: str, *, create: bool) -> Iterator[sqlite3.Connection | None]:
        """Open the queue-owned index under the queue lock, never follow links."""
        path = self.root / self._relative(queue, "query-index.sqlite3")
        try:
            if not create and not self._present(path):
                yield None
                return
            self._retire_directory(path.parent.parent)
            self._retire_directory(path.parent)
            for suffix in ("", "-journal", "-wal", "-shm"):
                try:
                    entry = path.with_name(path.name + suffix).lstat()
                except FileNotFoundError:
                    continue
                if (suffix in ("-wal", "-shm") or not stat.S_ISREG(entry.st_mode)
                        or entry.st_nlink != 1
                        or getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
                    raise Denied("Unsafe queue query index path")
            if create:
                mkdir(path.parent)
            mode = "rwc" if create else "rw"
            uri = path.absolute().as_uri() + f"?mode={mode}"
            with contextlib.closing(sqlite3.connect(uri, uri=True, timeout=0)) as db:
                db.execute("PRAGMA trusted_schema=OFF")
                db.execute("PRAGMA synchronous=EXTRA")
                version, = db.execute("PRAGMA user_version").fetchone()
                if version == 0 and create:
                    with db:
                        db.execute("BEGIN")
                        _QueryKeys(db).create()
                        _QueryKeys(db, live=True).create()
                        db.execute("PRAGMA user_version=3")
                    sync_dir(path.parent)
                    sync_dir(path.parent.parent)
                    version = 3
                if version in (1, 2):
                    with db:
                        db.execute("BEGIN")
                        if version == 1:
                            # Count retained keys (including tombstones), not
                            # messages, to restore the old per-scope witness.
                            db.execute("CREATE TABLE IF NOT EXISTS witness "
                                       "(field TEXT NOT NULL, value BLOB NOT NULL, "
                                       "count INTEGER NOT NULL, PRIMARY KEY (field, value)) WITHOUT ROWID")
                            db.execute("DELETE FROM witness")
                            db.execute("INSERT INTO witness(field, value, count) "
                                       "SELECT field, value, COUNT(*) FROM keys "
                                       "WHERE value IS NOT NULL GROUP BY field, value")
                        # Existing keys mix bodies and tombstones. Leave them
                        # intact and start live coverage empty for bounded backfill.
                        _QueryKeys(db, live=True).create()
                        db.execute("PRAGMA user_version=3")
                    sync_dir(path.parent)
                    sync_dir(path.parent.parent)
                    version = 3
                if version != 3:
                    raise Denied("Unknown queue query index format")
                yield db
        except (sqlite3.Error, OSError) as exc:
            raise Denied("Queue query index unavailable") from exc

    @staticmethod
    def _index_value(field: QueueField, body: Any) -> bytes:
        if not isinstance(body, dict):
            raise Denied("Corrupt queue message body")
        value = body.get(field.name)
        return canonical(None if value is None else field.validate(value))

    def _drop_query_index(self, queue: str) -> None:
        path = self.root / self._relative(queue, "query-index.sqlite3")
        with self._query_index(queue, create=False) as db:
            if db is None:
                return
        for suffix in ("", "-journal"):
            entry_path = path.with_name(path.name + suffix)
            try:
                entry = entry_path.lstat()
            except FileNotFoundError:
                continue
            if (not stat.S_ISREG(entry.st_mode) or entry.st_nlink != 1
                    or getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
                raise Denied("Unsafe queue query index path")
            self._unlink_synced(entry_path)

    def _index_message(self, declaration: Queue | None, message: Mapping, *, append: bool) -> None:
        seq = message["seq"]
        self._index_author(message, append=append)
        if declaration is None:
            if not append:
                # A pending removal can replay after a declaration disappears.
                with self._query_index(message["queue"], create=False) as db:
                    if db is not None:
                        with db:
                            _QueryKeys(db, live=True).expire(seq, seq)
            return
        if not declaration.query_indexes:
            self._drop_query_index(declaration.name)
            return
        if not append and seq <= self._retained(declaration.name):
            return
        with self._query_index(declaration.name, create=True) as db, db:
            for live in (False, True):
                keys = _QueryKeys(db, live)
                names = keys.declare(declaration)
                if live and not append:
                    # The operation intent prevents queries until the body is
                    # unlinked. Replay cannot reinsert an already removed key.
                    keys.expire(seq, seq)
                    continue
                for name in names:
                    keys.record(seq, name, self._index_value(declaration.fields[name], message["body"]))
                if append and names:
                    keys.appended(seq)

    def _expire_query_keys(self, queue: str, start: int, stop: int) -> None:
        # Include databases left by a declaration change; keys and witnesses
        # do not outlive their retained positions.
        with self._query_index(queue, create=False) as db:
            if db is not None:
                with db:
                    _QueryKeys(db).expire(start, stop)
                    _QueryKeys(db, live=True).expire(start, stop)
        with self._author_index(queue, create=False) as odb:
            if odb is not None:
                with odb:
                    _AuthorKeys(odb).expire(start, stop)

    def _author_index(self, queue: str, *, create: bool):
        return self._candidate_index(queue, "author-index", create=create)

    @contextlib.contextmanager
    def _candidate_index(self, queue: str, kind: str, *, create: bool) -> Iterator[sqlite3.Connection | None]:
        """Open a queue-owned candidate index under the queue lock."""
        path = self.root / self._relative(queue, kind + ".sqlite3")
        try:
            if not create and not self._present(path):
                yield None
                return
            self._retire_directory(path.parent.parent)
            self._retire_directory(path.parent)
            for suffix in ("", "-journal", "-wal", "-shm"):
                try:
                    entry = path.with_name(path.name + suffix).lstat()
                except FileNotFoundError:
                    continue
                if (suffix in ("-wal", "-shm") or not stat.S_ISREG(entry.st_mode)
                        or entry.st_nlink != 1
                        or getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
                    raise Denied("Unsafe queue candidate index path")
            if create:
                mkdir(path.parent)
            mode = "rwc" if create else "rw"
            uri = path.absolute().as_uri() + f"?mode={mode}"
            with contextlib.closing(sqlite3.connect(uri, uri=True, timeout=0)) as db:
                db.execute("PRAGMA trusted_schema=OFF")
                db.execute("PRAGMA synchronous=EXTRA")
                version, = db.execute("PRAGMA user_version").fetchone()
                if version == 0 and create:
                    with db:
                        db.execute("BEGIN")
                        if kind == "citations":
                            db.execute("CREATE TABLE coverage (id INTEGER PRIMARY KEY CHECK(id=1), "
                                       "stamp TEXT NOT NULL, total INTEGER NOT NULL)")
                            db.execute("CREATE TABLE candidates (seq INTEGER PRIMARY KEY, hash TEXT NOT NULL)")
                        else:
                            _AuthorKeys(db).create()
                        db.execute("PRAGMA user_version=1")
                    sync_dir(path.parent)
                    sync_dir(path.parent.parent)
                    version = 1
                if version != 1:
                    raise _CandidateUnavailable("Unknown queue candidate index format")
                yield db
        except sqlite3.Error as exc:
            raise _CandidateUnavailable(f"Queue {kind} unavailable") from exc
        except OSError as exc:
            raise Denied(f"Queue {kind} unavailable") from exc

    def _index_author(self, message: Mapping, *, append: bool) -> None:
        """Maintain current author candidates without reading message bodies.

        Only the small candidate sidecar and id/replacement pointers are
        touched. Entries name current (not replaced, removed or pruned)
        messages so exact author metadata queries avoid sequence/body scans.
        """
        queue, seq = message.get("queue"), message.get("seq")
        message_id, author = message.get("id"), message.get("author")
        if (not isinstance(queue, str) or not NAME.fullmatch(queue)
                or type(seq) is not int or not 1 <= seq <= INTEGER_LIMIT
                or not isinstance(message_id, str) or not _ID.fullmatch(message_id)
                or not isinstance(author, str)):
            raise Denied("Corrupt queue message for author index")
        replaces = message.get("replaces")
        if replaces is not None:
            _id(replaces, "replaced message id")
        # The metadata index is on-demand. Until a metadata query needs it,
        # appends pay no index cost; once present, append/replay keeps its
        # contiguous coverage current without skipping older history.
        with self._author_index(queue, create=False) as db:
            if db is None:
                return
            with db:
                keys = _AuthorKeys(db)
                if not append:
                    keys.forget(seq)
                    return
                if replaces is not None:
                    target = self._id_pointer(replaces)
                    if target is None or target.get("queue") != queue:
                        raise Denied("Queue author index does not match its replacement")
                    predecessor = target.get("seq")
                    if type(predecessor) is not int or not 1 <= predecessor <= INTEGER_LIMIT:
                        raise Denied("Queue author index does not match its replacement")
                    keys.forget(predecessor)
                keys.record(seq, message_id, author)
                keys.advance_append(seq)

    def _author_absent(self, queue: str, seq: int, retention: _Retention) -> None:
        """Fail closed like a sequence scan when a retained body is missing."""
        if self._removed_record_present(queue, seq):
            fact = self._removed(queue, seq)
            if fact is None:
                raise Denied("Corrupt queue removal fact")
            if fact.get("id") is None:
                raise Denied("Legacy removal fact is missing its id")
            return
        if self._pruned(queue, seq):
            return
        if (retention.legacy_next is not None
                and retention.legacy_next <= seq <= retention.legacy_scanned):
            return
        raise Denied(f"Unexplained queue sequence gap at {seq}")

    def _author_prefix(self, queue: str, seq: int) -> str:
        """Read one bounded file prefix for the author principal only.

        The author key precedes the body in canonical JSON, so the bounded
        prefix never scales with body size.
        """
        name = self._relative(queue, "messages", f"{seq:020d}.json")
        raw = safe_read_stream(self.root, name, MAX_MESSAGE_BYTES,
                               lambda stream: stream.read(_AUTHOR_PREFIX_BYTES))
        boundary = raw.find(b',"body":')
        if boundary < 0:
            raise Denied("Queue author index cannot read its message author")
        try:
            header = loads_finite(raw[:boundary] + b"}")
        except (ValueError, RecursionError) as exc:
            raise Denied("Queue author index cannot read its message author") from exc
        if not isinstance(header, dict) or set(header) != {"at", "author"}:
            raise Denied("Queue author index cannot read its message author")
        _instant(header.get("at"), "message time")
        return self._actor(header.get("author"))

    def _message_suffix_id(self, queue: str, seq: int) -> str:
        """Recover one message id from a bounded tail without decoding its body.

        Canonical keys sort the body before the id, queue and refs, so the
        suffix after the body stays bounded by ``MAX_REFS`` references plus
        small fields. Only the last ``_MESSAGE_SUFFIX_BYTES`` are read; a short
        record may include body bytes, but work never scales with a large body.
        The actual top-level id is the last id-shaped field in the tail and is
        verified against its small pointer.
        """
        name = self._relative(queue, "messages", f"{seq:020d}.json")

        def consume(stream):
            try:
                stream.seek(0, os.SEEK_END)
                size = stream.tell()
            except OSError as exc:
                raise Denied("Queue author index cannot read its message id") from exc
            start = max(0, size - _MESSAGE_SUFFIX_BYTES)
            try:
                stream.seek(start, os.SEEK_SET)
            except OSError as exc:
                raise Denied("Queue author index cannot read its message id") from exc
            return stream.read(_MESSAGE_SUFFIX_BYTES + 1)

        raw = safe_read_stream(self.root, name, MAX_MESSAGE_BYTES, consume)
        # Canonical message keys sort the top-level id after the body, so its
        # occurrence is the last id-shaped field in this bounded tail. Do not
        # probe body text that happens to contain id-shaped JSON fragments.
        matches = re.findall(rb'"id"\s*:\s*"([0-9a-f]{32})"', raw)
        if not matches:
            raise Denied("Queue author index cannot read its message id")
        candidate = matches[-1].decode("ascii")
        pointer = self._id_pointer(candidate)
        if pointer is None or (pointer.get("queue"), pointer.get("seq")) != (queue, seq):
            raise Denied("Queue author index cannot read its message id")
        return candidate

    def _author_cover(self, queue: str, head: int, retention: _Retention) -> int:
        """Backfill current-author candidates without decoding message bodies.

        Each call classifies at most ``MAX_QUERY_INDEX_SCAN`` retained
        sequences using bounded sidecar, pointer, replacement, prefix and
        suffix reads. Coverage advances before returning, so repeated queries
        never repeat classified history. The returned watermark lets callers
        serve the unindexed tail with a bounded metadata scan while backfill
        proceeds; corruption fails closed.
        """
        with self._author_index(queue, create=True) as db:
            assert db is not None
            with db:
                keys = _AuthorKeys(db)
                covered = keys.covered()
                if covered is None:
                    covered = retention.seq
                    keys.cover_to(covered)
                if covered > head:
                    raise Denied("Queue author index coverage is beyond the queue head")
                if covered < retention.seq:
                    keys.expire_through(retention.seq)
                    covered = retention.seq
                    keys.cover_to(covered)
                if covered >= head:
                    return covered
                target = min(head, covered + MAX_QUERY_INDEX_SCAN)
                state = self._operation_state(queue)
                for seq in range(covered + 1, target + 1):
                    if seq <= retention.seq:
                        continue
                    if not self._present(self._body_path(queue, seq)):
                        self._author_absent(queue, seq, retention)
                        continue
                    if self._replaced_by(queue, seq) is not None:
                        continue
                    # Recover the id from a bounded tail, then prefer the
                    # small operation fact for the author so steady
                    # backfills cost no prefix reads. Expired or legacy
                    # pointers fall back to one bounded prefix read.
                    message_id = self._message_suffix_id(queue, seq)
                    pointer = self._id_pointer(message_id)
                    if pointer is None or (pointer.get("queue"),
                                            pointer.get("seq")) != (queue, seq):
                        raise Denied("Queue author index does not match its message")
                    author = None
                    operation = pointer.get("operation")
                    if type(operation) is int and operation > state["floor"]:
                        fact = self._operation_fact(queue, operation)
                        if fact.get("seq") != seq or fact.get("id") != message_id:
                            raise Denied("Queue author index does not match its message")
                        if fact.get("kind") in ("append", "replace"):
                            author = fact.get("author")
                    if author is None:
                        author = self._author_prefix(queue, seq)
                    keys.record(seq, message_id, author)
                keys.cover_to(target)
            return target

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

    # -- operation journal and identity retirement -------------------------------------------
    @staticmethod
    def _unlink_synced(path: Path) -> None:
        path.unlink(missing_ok=True)
        if path.parent.exists():
            sync_dir(path.parent)

    @staticmethod
    def _write_once(path: Path, value: dict) -> None:
        if path.parent.is_symlink() or path.parent.parent.is_symlink():
            raise Denied("Unsafe queue metadata directory")
        atomic_write(path, canonical(value), exclusive=True)
        sync_dir(path.parent.parent)

    @staticmethod
    def _operation_kind(message: Mapping, removing: bool) -> str:
        return "remove" if removing else "replace" if message.get("replaces") else "append"

    def _fingerprint(self, message: Mapping, removed: Mapping | None = None) -> str:
        request = {key: message[key] for key in ("queue", "id")}
        request["kind"] = self._operation_kind(message, removed is not None)
        if removed is not None:
            request["author"] = removed["by"]
            # Preserve the fingerprint of unbound (including legacy) removals.
            if "binding" in removed:
                request["binding"] = removed["binding"]
        else:
            request.update({key: message.get(key) for key in
                            ("author", "body", "refs", "deliver_at", "replaces")})
        return digest(canonical(request))

    def _operation_state(self, queue: str) -> dict:
        error = "Corrupt queue operation boundary"
        state = self._retention_json(self._relative(queue, "operation.json"), error)
        if state is None:
            return {"head": 0, "floor": 0, "at": None}
        if (not {"head", "floor", "at"} <= set(state)
                or set(state) - {"head", "floor", "at", "compact_from"}
                or any(type(state[k]) is not int for k in set(state) - {"at"})
                or not 0 <= state["floor"] <= state["head"] <= INTEGER_LIMIT
                or ("compact_from" in state and not max(1, state["floor"] - MAX_RETENTION_SCAN + 1)
                    <= state["compact_from"] <= state["floor"])):
            raise Denied(error)
        _instant(state["at"], "operation head time")
        return state

    def _validate_operation(self, fact: Any, queue: str) -> dict:
        error = "Corrupt queue operation record"
        if not isinstance(fact, dict):
            raise Denied(error)
        version = fact.get("version")
        kind = fact.get("kind")
        versioned_replace = kind == "replace" and "version" in fact
        expected = (_LEGACY_OPERATION_KEYS | {"version"} | _OPERATION_TARGET_KEYS
                    if versioned_replace else _LEGACY_OPERATION_KEYS)
        if (set(fact) != expected
                or (versioned_replace and (type(version) is not int or version != _OPERATION_VERSION))
                or fact.get("queue") != queue or kind not in ("append", "replace", "remove")
                or any(type(fact[k]) is not int or not 1 <= fact[k] <= INTEGER_LIMIT
                       for k in ("operation", "seq"))
                or not isinstance(fact["fingerprint"], str)
                or not _DIGEST.fullmatch(fact["fingerprint"])
                or type(fact["caller"]) is not bool):
            raise Denied(error)
        _id(fact["id"], "operation id")
        self._actor(fact["author"])
        _instant(fact["at"], "operation time")
        if versioned_replace:
            _id(fact["predecessor_id"], "replacement predecessor id")
            if (fact["predecessor_id"] == fact["id"]
                    or type(fact["predecessor_seq"]) is not int
                    or not 1 <= fact["predecessor_seq"] < fact["seq"]):
                raise Denied(error)
        return fact

    def _operation_name(self, queue: str, number: int) -> str:
        return self._relative(queue, "operations", f"{number:020d}.json")

    def _operation_fact(self, queue: str, number: int) -> dict:
        fact = self._validate_operation(self._retention_json(self._operation_name(queue, number),
                                        "Corrupt queue operation record"), queue)
        if fact["operation"] != number:
            raise Denied("Queue operation record has the wrong sequence")
        return fact

    def _new_operation(self, message: Mapping, stamp: dt.datetime, removed: Mapping | None = None,
                       *, caller: bool = False, predecessor: Mapping | None = None) -> dict:
        queue = message["queue"]
        state = self._operation_state(queue)
        if state["at"] is not None:
            stamp = max(stamp, _instant(state["at"], "operation head time"))
        target = None
        if removed is None and message.get("replaces") is not None:
            target = (predecessor if predecessor is not None else
                      self._message_by_id(message["replaces"]))
            if (target is None or target.get("id") != message["replaces"]
                    or target.get("queue") != queue or type(target.get("seq")) is not int
                    or not 1 <= target["seq"] < message["seq"]):
                raise Denied("Replacement operation does not match its predecessor")
        elif predecessor is not None:
            raise Denied("Replacement operation has an unexpected predecessor")
        kind = self._operation_kind(message, removed is not None)
        return self._validate_operation({
            **({"version": _OPERATION_VERSION} if kind == "replace" else {}),
            "queue": queue, "seq": message["seq"], "id": message["id"],
            "operation": state["head"] + 1, "at": stamp.isoformat(timespec="seconds"),
            "kind": kind,
            "author": message["author"] if removed is None else removed["by"],
            "fingerprint": self._fingerprint(message, removed), "caller": caller,
            **({"predecessor_id": target["id"], "predecessor_seq": target["seq"]}
               if target is not None else {}),
        }, queue)

    def _commit_operation(self, fact: dict, message: Mapping | None = None) -> None:
        queue, number = fact["queue"], fact["operation"]
        fact = self._validate_operation(fact, queue)
        if fact.get("version") == _OPERATION_VERSION and fact["kind"] == "replace":
            if (message is None or message.get("queue") != queue
                    or message.get("seq") != fact["seq"] or message.get("id") != fact["id"]
                    or message.get("replaces") != fact["predecessor_id"]):
                raise Denied("Replacement operation does not match its request")
            target = self._message_by_id(fact["predecessor_id"])
            if (target is None or target.get("queue") != queue
                    or target.get("seq") != fact["predecessor_seq"]
                    or self._replaced_by(queue, fact["predecessor_seq"]) not in (None, fact["id"])):
                raise Denied("Replacement operation does not match its predecessor")
        state = self._operation_state(queue)
        if (number not in (state["head"], state["head"] + 1) or number <= state["floor"]
                or (state["at"] is not None and _instant(fact["at"], "operation time")
                    < _instant(state["at"], "operation head time"))
                or (number == state["head"] and self._operation_fact(queue, number) != fact)):
            raise Denied("Queue operation intent does not follow its boundary")
        self._write_once(self.root / self._operation_name(queue, number), fact)
        atomic_write(self.root / self._relative(queue, "operation.json"),
                     canonical({**state, "head": number, "at": fact["at"]}))

    def _retry_append(self, request: dict) -> dict | None:
        message_id = request["id"]
        pointer = self._id_pointer(message_id)
        if pointer is None:
            return None
        queue = pointer["queue"]
        if queue != request["queue"]:
            raise Denied(f"Message id {message_id} already exists in another queue")
        message = self._message_by_id(message_id)
        fact = self._pointer_operation(message_id, pointer, "operation", self._operation_state(queue))
        if message is None and (fact is None or not fact["caller"]):
            raise Denied(f"Message id {message_id} was removed and cannot be reused while reserved")
        fingerprint = fact["fingerprint"] if fact is not None else self._fingerprint(message)
        if message is not None and fact is not None and fingerprint != self._fingerprint(message):
            raise Denied("Queue operation record does not match its body")
        if fingerprint != self._fingerprint(request):
            raise Denied(f"Message id {message_id} already carries different content")
        if (fact is not None and "predecessor_id" in fact
                and request.get("replaces") != fact["predecessor_id"]):
            raise Denied("Queue operation record does not match its request")
        if message is not None:
            return self._view(message)
        receipt = {key: fact[key] for key in ("id", "queue", "seq", "operation", "kind", "at")}
        if "predecessor_id" in fact:
            receipt.update({key: fact[key] for key in ("predecessor_id", "predecessor_seq")})
        return receipt

    def _pointer_operation(self, message_id: str, pointer: dict, key: str, state: dict) -> dict | None:
        number = pointer.get(key)
        if number is None or number <= state["floor"]:
            return None
        if number > state["head"]:
            raise Denied("Message id index names an unpublished operation")
        fact = self._operation_fact(pointer["queue"], number)
        if (fact["id"] != message_id or fact["seq"] != pointer["seq"]
                or (fact["kind"] == "remove") != (key == "removal")):
            raise Denied("Message id index does not match its operation")
        return fact

    def _expire_operations(self, queue: str, stamp: dt.datetime, age: dt.timedelta, budget: int) -> tuple[dict, int]:
        state = self._operation_state(queue)
        path = self.root / self._relative(queue, "operation.json")
        if "compact_from" not in state:
            first = state["floor"] + 1
            stop = first
            while stop <= min(state["head"], first + budget - 1):
                fact = self._operation_fact(queue, stop)
                if stamp - _instant(fact["at"], "operation time") < age:
                    break
                # Whichever expires last (body or final operation) enrolls
                # the slot, so young tombstones do not churn in the sweep.
                message_id, seq = fact["id"], fact["seq"]
                pointer = self._id_pointer(message_id)
                if (pointer is not None and (pointer["queue"], pointer["seq"]) == (queue, seq)
                        and self._last_operation(pointer) == stop
                        and not self._present(self._body_path(queue, seq))):
                    self._queue_tombstone(queue, seq, message_id)
                stop += 1
            if stop == first:
                return state, 0
            examined = stop - first
            state.update(floor=stop - 1, compact_from=first)
        else:
            examined = 0
        # Publish the exact range before unlink, including on recovery after a
        # failed directory sync. A missing unlicensed record never advances it.
        atomic_write(path, canonical(state))
        directory = path.parent / "operations"
        if directory.is_symlink():
            raise Denied("Unsafe queue operation directory")
        unlinked = state["floor"] - state["compact_from"] + 1
        for number in range(state.pop("compact_from"), state["floor"] + 1):
            (self.root / self._operation_name(queue, number)).unlink(missing_ok=True)
        if directory.exists():
            sync_dir(directory)
        atomic_write(path, canonical(state))
        return state, examined + unlinked

    def _replacement_link(self, message_id: str, direction: str) -> Path:
        return self.root / self._relative("replacement-" + direction, _id(message_id, "replacement id") + ".json")

    def _link_replacement(self, message_id: str, direction: str, source: Mapping) -> None:
        self._write_once(self._replacement_link(message_id, direction),
                         {key: source[key] for key in ("queue", "seq", "id")})

    def _unlink_replacement(self, message_id: str, direction: str, source: Mapping) -> None:
        path = self._replacement_link(message_id, direction)
        stored = self._retention_json(path.relative_to(self.root).as_posix(), "Corrupt replacement dependency")
        if stored is not None and stored != {key: source[key] for key in ("queue", "seq", "id")}:
            raise Denied("Conflicting replacement dependency")
        self._unlink_synced(path)

    @staticmethod
    def _present(path: Path) -> bool:
        try:
            path.lstat()
        except FileNotFoundError:
            return False
        return True

    def _replacement_holds(self, message_id: str) -> bool:
        return any(self._present(self._replacement_link(message_id, direction))
                   for direction in ("previous", "next"))

    @staticmethod
    def _batch(directory: Path, budget: int) -> list[str]:
        if directory.is_symlink():
            raise Denied("Unsafe queue metadata directory")
        try:
            with os.scandir(directory) as entries:
                return [entry.name for entry in itertools.islice(entries, budget)]
        except FileNotFoundError:
            return []

    def _queue_directory_exists(self) -> bool:
        path = self.root / self._relative()
        try:
            entry = path.lstat()
        except FileNotFoundError:
            return False
        if (not stat.S_ISDIR(entry.st_mode)
                or getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
            raise Denied("Unsafe queue metadata directory")
        return True

    def _identity_migration_state(self) -> dict | None:
        if not self._queue_directory_exists():
            return None
        state = self._retention_json(self._relative("identity-migration.json"),
                                     "Corrupt queue identity migration")
        if state is None:
            return None
        if (not isinstance(state, dict) or set(state) - {"at", "done", "scan"}
                or not {"at", "done"} <= set(state)
                or type(state["done"]) is not bool):
            raise Denied("Corrupt queue identity migration")
        _instant(state["at"], "identity migration time")
        scan = state.get("scan")
        if scan is not None:
            if not isinstance(scan, dict):
                raise Denied("Corrupt queue identity migration")
            for queue, nxt in scan.items():
                if (not isinstance(queue, str) or not NAME.fullmatch(queue)
                        or type(nxt) is not int or not 1 <= nxt <= INTEGER_LIMIT + 1):
                    raise Denied("Corrupt queue identity migration")
        return state

    def _identity_migration_required(self) -> bool:
        if not self._queue_directory_exists():
            return False
        current, legacy = (self.root / self._relative(part) for part in ("ids", "ids-legacy"))
        if self._present(current) or self._present(legacy):
            return True
        return any(self._present(self.root / self._relative(queue, part))
                   for queue in self.queues for part in ("head.json", "messages"))

    def identity_migration_status(self) -> dict:
        """Read-only migration state and bounded-scan progress for project status."""
        state = self._identity_migration_state()
        legacy = self.root / self._relative("ids-legacy")
        if state is None:
            pending = self._identity_migration_required()
            status = "pending" if pending else "not_started" if self.queues else "not_applicable"
            progress = ({"phase": "not_started", "legacy_ids_remaining": self._present(legacy),
                         "next_sequence_by_queue": {}} if pending else None)
            return {"status": status, "progress": progress}
        if state["done"]:
            if self._present(legacy):
                raise Denied("Unexpected legacy queue identities after migration")
            return {"status": "complete", "progress": None}
        scan = state.get("scan")
        scan = {} if scan is None else scan
        if any(queue not in self.queues for queue in scan):
            raise Denied("Corrupt queue identity migration")
        return {"status": "pending",
                "progress": {"legacy_ids_remaining": self._present(legacy),
                             "next_sequence_by_queue": dict(scan)}}

    def _identity_migration_needs_maintenance(self, state: dict | None = None) -> bool:
        if state is None:
            state = self._identity_migration_state()
        if state is None:
            return self._identity_migration_required()
        if state["done"]:
            if self._present(self.root / self._relative("ids-legacy")):
                raise Denied("Unexpected legacy queue identities after migration")
            return "scan" in state
        return True

    def maintain_identity_migration(self, *, now: str | None = None) -> bool:
        """Advance one bounded identity-discovery pass without queue traffic.

        The project daemon calls this even while the project is paused or
        disarmed. Ordinary queue operations keep their existing opportunistic
        progress; this owner path ensures quiet stores cannot stay write-gated.
        """
        if not self._identity_migration_needs_maintenance():
            return True
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        try:
            with self._locked(migrate=False):
                state = self._identity_migration_state()
                if not self._identity_migration_needs_maintenance(state):
                    return True
                done, _ = self._migrate_identities(stamp, max(1, MAX_RETENTION_SCAN // 8))
                return done
        except Busy:
            return False

    def _migrate_identities(self, stamp: dt.datetime, budget: int) -> tuple[bool, int]:
        """Drain the frozen legacy directory and discover captured message high-water.

        Bounded, replayable migration over every captured sequence (including
        count-retained history): each pass examines at most ``budget`` slots
        across legacy ids and message sequences. It reconstructs missing id
        pointers with migration grace, verifies known identities and
        operation/relationship metadata, and never releases a new caller id
        until discovery completes.
        """
        name = self._relative("identity-migration.json")
        state = self._identity_migration_state()
        current, legacy = (self.root / self._relative(part) for part in ("ids", "ids-legacy"))
        if state is None:
            if any(path.is_symlink() or (path.exists() and not path.is_dir())
                   for path in (current, legacy)):
                raise Denied("Unsafe queue identity directory")
            if current.exists() and not legacy.exists():
                current.rename(legacy)
                sync_dir(legacy.parent)
            scan = {queue: 1 for queue in sorted(self.queues)}
            state = {"at": stamp.isoformat(timespec="seconds"), "done": False, "scan": scan}
            if not legacy.exists() and all(self._stored_head(q) < 1 for q in scan):
                state["done"] = True
            atomic_write(self.root / name, canonical(state))
        scan = state.get("scan")
        if state["done"]:
            if self._present(legacy):
                raise Denied("Unexpected legacy queue identities after migration")
            if "scan" in state:
                # The completed roster has no further use; do not bind
                # retained migration metadata to today's declarations.
                atomic_write(self.root / name, canonical({"at": state["at"], "done": True}))
            return True, 0
        if scan is None:
            scan = {queue: 1 for queue in sorted(self.queues)}
            state = {"at": state["at"], "done": False, "scan": scan}
            atomic_write(self.root / name, canonical(state))
        if any(queue not in self.queues for queue in scan):
            raise Denied("Corrupt queue identity migration")
        for queue in sorted(self.queues):
            if queue not in scan:
                scan[queue] = 1
        drain_budget = max(1, budget // 2)
        names = self._batch(legacy, drain_budget)
        for entry in names:
            path = legacy / entry
            if entry.startswith(ATOMIC_WRITE_TEMP_PREFIX) and path.is_file() and not path.is_symlink():
                self._unlink_synced(path)
                continue
            if not entry.endswith(".json"):
                raise Denied("Corrupt legacy queue identity entry")
            message_id = _id(path.stem, "legacy id")
            old = self._pointer_at("ids-legacy", message_id)
            if old is None:
                raise Denied("Missing legacy queue identity")
            pointer = self._pointer_at("ids", message_id) or old
            queue, seq = old["queue"], old["seq"]
            if (pointer["queue"], pointer["seq"]) != (queue, seq) or seq > self._stored_head(queue):
                raise Denied("Conflicting legacy queue identity")
            message = self._message(queue, seq)
            if message is not None:
                if message.get("id") != message_id:
                    raise Denied("Legacy queue identity does not match its body")
                self._refs(message.get("refs", ()))
                by = self._replaced_by(queue, seq)
                if by is not None:
                    self._link_replacement(by, "previous", message)
                if message.get("replaces") is not None:
                    self._link_replacement(message["replaces"], "next", message)
            else:
                fact = self._removed(queue, seq)
                if self._removed_record_present(queue, seq):
                    if fact is None or fact.get("id", message_id) != message_id:
                        raise Denied("Conflicting legacy removal fact")
                    if "id" not in fact:
                        self._invalidate_query_key(queue)
                        if seq > self._retained(queue):
                            self._bump_query_generation(queue)
                        atomic_write(self.root / self._relative(queue, "removed", f"{seq:020d}.json"),
                                     canonical({**fact, "id": message_id}))
            if "operation" not in pointer:
                pointer = {**pointer, "legacy_at": state["at"]}
            if current.is_symlink():
                raise Denied("Unsafe queue identity directory")
            atomic_write(current / entry, canonical(pointer))
            sync_dir(current.parent)
            if message is None and ("legacy_at" in pointer or self._last_operation(pointer)
                                    <= self._operation_state(queue)["floor"]):
                self._queue_tombstone(queue, seq, message_id)
            self._unlink_synced(path)
        drain_complete = len(names) < drain_budget
        scan_budget = max(0, budget - len(names))
        for queue in sorted(self.queues):
            if scan_budget <= 0:
                break
            nxt = scan[queue]
            head = self._head(queue)
            while nxt <= head and scan_budget > 0:
                message = self._message(queue, nxt)
                if message is not None:
                    message_id = self._validate_retained_message(message)
                    pointer = self._id_pointer(message_id)
                    if pointer is None:
                        if current.is_symlink():
                            raise Denied("Unsafe queue identity directory")
                        self._write_once(self.root / self._relative("ids", message_id + ".json"),
                                         {"queue": queue, "seq": nxt, "legacy_at": state["at"]})
                        by = self._replaced_by(queue, nxt)
                        if by is not None:
                            self._link_replacement(by, "previous", message)
                        if message.get("replaces") is not None:
                            self._link_replacement(message["replaces"], "next", message)
                    else:
                        if (pointer["queue"], pointer["seq"]) != (queue, nxt):
                            raise Denied("Conflicting legacy queue identity")
                        by = self._replaced_by(queue, nxt)
                        if by is not None:
                            self._link_replacement(by, "previous", message)
                        if message.get("replaces") is not None:
                            self._link_replacement(message["replaces"], "next", message)
                else:
                    if self._removed_record_present(queue, nxt):
                        fact = self._removed(queue, nxt)
                        if fact is None:
                            raise Denied("Corrupt queue removal fact")
                        if "id" in fact:
                            message_id = fact["id"]
                            pointer = self._id_pointer(message_id)
                            if pointer is None:
                                if current.is_symlink():
                                    raise Denied("Unsafe queue identity directory")
                                self._write_once(self.root / self._relative("ids", message_id + ".json"),
                                                 {"queue": queue, "seq": nxt, "legacy_at": state["at"]})
                                enroll = True
                            else:
                                if (pointer["queue"], pointer["seq"]) != (queue, nxt):
                                    raise Denied("Conflicting legacy queue identity")
                                enroll = "legacy_at" in pointer
                            # Re-enrol after a crash between the pointer write
                            # and tombstone write, and accept an existing exact
                            # tombstone after a crash before migration advances.
                            if enroll:
                                self._queue_tombstone(queue, nxt, message_id)
                scan[queue] = nxt + 1
                nxt += 1
                scan_budget -= 1
        scan_complete = all(scan[q] > self._head(q) for q in sorted(self.queues))
        used = len(names) + (max(0, budget - len(names)) - scan_budget)
        if drain_complete and scan_complete:
            if legacy.exists():
                try:
                    legacy.rmdir()
                    sync_dir(legacy.parent)
                except OSError as exc:
                    if exc.errno != errno.ENOTEMPTY:
                        raise
                    atomic_write(self.root / name, canonical({**state, "scan": scan}))
                    return False, used
            atomic_write(self.root / name, canonical({"at": state["at"], "done": True}))
            return True, used
        atomic_write(self.root / name, canonical({**state, "scan": scan}))
        return False, used

    def _dead_phase(self, queue: str) -> int:
        phase = self._retention_json(self._relative(queue, "dead.json"), "Corrupt tombstone cursor")
        if phase is None:
            return 0
        if set(phase) != {"phase"} or type(phase["phase"]) is not int or phase["phase"] not in (0, 1):
            raise Denied("Corrupt tombstone cursor")
        return phase["phase"]

    def _dead_directory(self, queue: str, phase: int) -> Path:
        return self.root / self._relative(queue, f"dead-{phase}")

    @staticmethod
    def _last_operation(pointer: dict) -> int:
        return pointer.get("removal", pointer.get("operation", 0))

    def _queue_tombstone(self, queue: str, seq: int, message_id: str) -> None:
        name = f"{seq:020d}.json"
        phase = self._dead_phase(queue)
        active = self._dead_directory(queue, phase) / name
        self._write_once(active if self._present(active) else self._dead_directory(queue, 1 - phase) / name,
                         {"id": message_id})

    def _tombstone_eligible(self, message_id: str, pointer: dict, state: dict,
                            stamp: dt.datetime, age: dt.timedelta, *,
                            releasing: tuple[str, str, int] | None = None) -> bool:
        queue, seq = pointer["queue"], pointer["seq"]
        # A removed tail stays visible while any exact outgoing target identity
        # remains, so scoped readers cannot mistake the surviving prefix for a
        # complete thread. A coupled source may discount only its own ref.
        referrers = self._refs_to(message_id)
        if releasing is None:
            if referrers:
                return False
        elif (len(referrers) != 1 or not isinstance(referrers[0], dict)
              or (referrers[0].get("id"), referrers[0].get("queue"),
                  referrers[0].get("seq")) != releasing):
            return False
        if (self._present(self._body_path(queue, seq))
                or self._retire_pending(message_id)
                or any((target := self._id_pointer(ref)) is not None
                       and (target["queue"], target["seq"]) == (ref_queue, ref_seq)
                       for ref, ref_queue, ref_seq in pointer.get("retained_refs", ()))
                or self._replacement_holds(message_id)
                or ("legacy_at" not in pointer and not {"operation", "removal"} & pointer.keys())
                or ("legacy_at" in pointer and stamp - _instant(pointer["legacy_at"], "legacy id time") < age)
                or any(self._pointer_operation(message_id, pointer, key, state) is not None
                       for key in ("operation", "removal"))
                or seq > self._stored_head(queue)):
            return False
        if not self._removed_record_present(queue, seq):
            return True
        fact = self._removed(queue, seq)
        return (fact is not None and fact.get("id") == message_id
                and bool({"removal", "legacy_at"} & pointer.keys()))

    def _retire_tombstone(self, queue: str, seq: int, message_id: str, state: dict,
                          stamp: dt.datetime, age: dt.timedelta, *, dequeue: bool = False) -> bool:
        pointer = self._id_pointer(message_id)
        if pointer is None or (pointer["queue"], pointer["seq"]) != (queue, seq):
            return True  # replay after pointer unlink, possibly after id reuse
        if not self._tombstone_eligible(message_id, pointer, state, stamp, age):
            return False
        removed_path = self.root / self._relative(queue, "removed", f"{seq:020d}.json")
        if self._present(removed_path):
            if seq > self._retained(queue):
                # _record_pruned advances the content token before its marker;
                # that also precedes removing this tombstone fact.
                self._record_pruned(queue, seq)
            self._invalidate_query_key(queue)
        self._unlink_synced(removed_path)
        self._expire_query_keys(queue, seq, seq)
        if dequeue:
            for phase in (0, 1):
                self._unlink_synced(self._dead_directory(queue, phase) / f"{seq:020d}.json")
        self._unlink_synced(self.root / self._relative("ids", message_id + ".json"))
        return True

    def _sweep_tombstones(self, queue: str, state: dict, stamp: dt.datetime,
                          age: dt.timedelta, budget: int) -> int:
        phase = self._dead_phase(queue)
        directory = self._dead_directory(queue, phase)
        names = self._batch(directory, budget)
        examined = len(names)
        if not names:
            if directory.exists():
                directory.rmdir()
                sync_dir(directory.parent)
            phase = 1 - phase
            directory = self._dead_directory(queue, phase)
            names = self._batch(directory, max(0, budget - examined))
            examined += len(names)
            if not names:
                return examined
            atomic_write(self.root / self._relative(queue, "dead.json"), canonical({"phase": phase}))
        for entry in names:
            path = directory / entry
            if entry.startswith(ATOMIC_WRITE_TEMP_PREFIX) and path.is_file() and not path.is_symlink():
                self._unlink_synced(path)
                continue
            fact = self._retention_json(path.relative_to(self.root).as_posix(), "Corrupt identity tombstone")
            if (not re.fullmatch(r"[0-9]{20}\.json", entry) or not fact or set(fact) != {"id"}
                    or not 1 <= (seq := int(path.stem)) <= INTEGER_LIMIT):
                raise Denied("Corrupt identity tombstone")
            message_id = _id(fact["id"], "tombstone id")
            if not self._retire_tombstone(queue, seq, message_id, state, stamp, age):
                self._write_once(self._dead_directory(queue, 1 - phase) / entry, fact)
            self._unlink_synced(path)
        return examined

    def _maintain_operations(self, declaration: Queue, stamp: dt.datetime,
                             allowance: int | None = None) -> tuple[bool, int]:
        if allowance is None:
            allowance = MAX_RETENTION_SCAN
        remaining = max(0, allowance)
        quantum = max(1, allowance // 8)
        done, used = self._migrate_identities(stamp, min(remaining, quantum))
        remaining -= used
        age = dt.timedelta(days=declaration.operation_retain_days)
        state, used = self._expire_operations(declaration.name, stamp, age, min(remaining, quantum))
        remaining -= used
        if done:
            used = self._sweep_tombstones(declaration.name, state, stamp, age, min(remaining, quantum))
            remaining -= used
        return done, max(0, remaining)

    # -- writing -----------------------------------------------------------------------------
    def _validate_retained_message(self, message: dict) -> str:
        if not isinstance(message.get("refs"), list) or not isinstance(message.get("body"), dict):
            raise Denied("Corrupt queue message")
        _id(message.get("id"), "message id")
        self._actor(message.get("author"))
        self._refs(message["refs"])
        _instant(message.get("at"), "message time")
        if message.get("deliver_at") is not None:
            _instant(message["deliver_at"], "deliver_at")
        if message.get("replaces") is not None:
            _id(message["replaces"], "replaced message id")
        return message["id"]

    _independent_history = ContextVar("independent_history", default=None)

    @contextlib.contextmanager
    def _preflight_history(self, queue):
        """Under the queue lock, a standalone append cannot change another history."""
        intent = self._retention_json("queues/intent.json", "Invalid queue intent", MAX_MESSAGE_BYTES)
        if intent is None:
            yield None
            return
        message = intent.get("message")
        if (not can_reuse_lock(self.root / "locks/queues.lock") or not isinstance(message, dict)
                or intent.get("kind", "append") != "append" or not isinstance(message.get("queue"), str)
                or message["queue"] == queue
                or message.get("refs") != [] or "replaces" in message):
            raise Denied("Queue mutation awaits recovery")
        token = self._independent_history.set((self.root, queue))
        try:
            yield intent
        finally:
            self._independent_history.reset(token)

    def _check_history_intent(self, queue):
        if (self._independent_history.get() != (self.root, queue)
                and self._present(self.root / "queues/intent.json")):
            raise Denied("Pending queue operation")

    def _history(self, queue: str) -> tuple[int, int] | None:
        base = self.root / self._relative()
        if not self._retire_directory(base):
            return
        self._check_history_intent(queue)
        directory = base / queue
        if not self._retire_directory(directory):
            return
        error = "Incomplete retained queue history"
        stored = self._retention_json(self._relative(queue, "head.json"), error)
        head = stored.get("seq") if stored is not None else 0
        if type(head) is not int or not 0 <= head <= INTEGER_LIMIT:
            raise Denied(error)
        prefix = self._retention(queue, head).seq
        return head, prefix

    def retained_bodies(self, declaration: Queue) -> Iterator[Mapping]:
        history = self._history(declaration.name)
        if history is not None:
            for row in self._retained_rows(declaration.name, *history):
                yield row["body"]

    def _retained_row(self, queue, seq):
        error = "Incomplete retained queue history"
        row = self._retention_json(self._relative(queue, "messages", f"{seq:020d}.json"),
                                   error, MAX_MESSAGE_BYTES)
        if (not row or row.get("queue") != queue or type(row.get("seq")) is not int
                or row["seq"] != seq):
            raise Denied(error)
        self._validate_retained_message(row)
        return row

    def _retained_rows(self, queue, head, prefix, *, names=None, records=None):
        """Prove coverage by counting disjoint slots; include bodies below the prefix."""
        directory = self.root / self._relative(queue)
        error = "Incomplete retained queue history"
        covered = 0
        kinds = ("messages", "removed", "pruned")
        for index, kind in enumerate(kinds):
            if not self._retire_directory(directory / kind):
                continue
            with os.scandir(directory / kind) as entries:
                for entry in entries:
                    if names is not None and next(names, None) is None:
                        raise LimitExceeded("Queue history name budget exhausted")
                    if not re.fullmatch(r"[0-9]{20}\.json", entry.name):
                        raise Denied(error)
                    seq = int(entry.name[:-5])
                    if not 1 <= seq <= head:
                        raise Denied(error)
                    if seq > prefix:
                        if any(self._present(directory / other / entry.name)
                               for other in kinds[:index]):
                            raise Denied(error)
                        covered += 1
                    if kind != "messages":
                        fact = self._removed(queue, seq) if kind == "removed" else self._pruned(queue, seq)
                        if not fact:
                            raise Denied(error)
                        continue
                    if records is not None and next(records, None) is None:
                        raise LimitExceeded("Queue history record budget exhausted")
                    yield self._retained_row(queue, seq)
        if covered != head - prefix:
            raise Denied(error)

    def _citation_stamp(self, declaration, head):
        # Bodies are immutable. Bind negative results to the message directory,
        # sequence boundary and exact interpretation, not query-visible ranges.
        path = self.root / self._relative(declaration.name, "messages")
        info = path.lstat() if self._retire_directory(path) else None
        identity = [info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns] if info else None
        return digest(canonical([declaration.name, head, identity, declaration.publication_refs,
                                 {k: dataclasses.asdict(v) for k, v in declaration.fields.items()}]))

    @staticmethod
    def _record_citations(db, declaration, row):
        citations = tuple(declaration.reference_ids(row["body"], publications=True))
        if citations:
            db.execute("INSERT INTO candidates VALUES (?,?)", (row["seq"], digest(canonical(row))))
        return citations

    def _update_citations(self, declaration, row, before, *, append):
        """Never advance across a gap. An interrupted mutation forces bounded rebuild."""
        queue, seq = row["queue"], row["seq"]
        # Let SQLite roll back candidates and coverage together before ignoring
        # failure. The old stamp cannot cover a skipped append's new head.
        with (contextlib.suppress(_CandidateUnavailable),
              self._candidate_index(queue, "citations", create=append and seq == 1) as db):
            if db is None:
                return
            with db:
                state = db.execute("SELECT stamp,total FROM coverage WHERE id=1").fetchone()
                if not append:
                    removed = db.execute("DELETE FROM candidates WHERE seq=?", (seq,)).rowcount
                if state and state[0] == before:
                    total = state[1]
                    if type(total) is not int or total < 0 or (append and total >= seq):
                        raise _CandidateUnavailable("Invalid queue citation count")
                elif append and seq == 1 and not state and before is None:
                    total = 0
                else:
                    return
                if append:
                    # Replay under a changed declaration may no longer parse.
                    try:
                        if self._record_citations(db, declaration, row):
                            total += 1
                    except Denied:
                        return
                else:
                    total -= removed
                stamp = self._citation_stamp(declaration, seq if append else self._stored_head(queue))
                db.execute("REPLACE INTO coverage VALUES (1,?,?)", (stamp, total))

    def publication_pins(self, declaration, *, names, records):
        """Caller holds queues.lock. Only a complete bounded scan can seed old stores."""
        queue = declaration.name
        history = self._history(queue)
        if history is None:
            return
        head, prefix = history
        stamp = self._citation_stamp(declaration, head)
        with self._candidate_index(queue, "citations", create=True) as db, db:
            state = db.execute("SELECT stamp,total FROM coverage WHERE id=1").fetchone()
            if state and state[0] == stamp:
                total = 0
                for seq, expected in db.execute("SELECT seq,hash FROM candidates"):
                    if next(names, None) is None or next(records, None) is None:
                        raise LimitExceeded("Queue citation budget exhausted")
                    if not 1 <= seq <= head:
                        raise Denied("Invalid queue citation position")
                    row = self._retained_row(queue, seq)
                    citations = tuple(declaration.reference_ids(row["body"], publications=True))
                    if not citations or digest(canonical(row)) != expected:
                        raise Denied("Changed queue citation")
                    yield from citations
                    total += 1
                if total != state[1]:
                    raise Denied("Incomplete queue citation index")
                return
            # Roll back on exhaustion or invalid history. Bound stale cleanup too.
            for _ in db.execute("SELECT seq FROM candidates"):
                if next(names, None) is None:
                    raise LimitExceeded("Queue citation rebuild budget exhausted")
            db.execute("DELETE FROM candidates")
            total = 0
            for row in self._retained_rows(queue, head, prefix, names=names, records=records):
                if citations := self._record_citations(db, declaration, row):
                    total += 1
                    yield from citations
            db.execute("REPLACE INTO coverage VALUES (1,?,?)", (stamp, total))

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
        try:
            path.lstat()
        except FileNotFoundError:
            return None
        return self._read_json(name)

    def _body_path(self, queue: str, seq: int) -> Path:
        return self.root / self._relative(queue, "messages", f"{seq:020d}.json")

    def _message(self, queue: str, seq: int) -> dict | None:
        path = self._body_path(queue, seq)
        if not self._present(path):
            return None
        message = self._read_json(path.relative_to(self.root).as_posix())
        if (not isinstance(message, Mapping) or message.get("queue") != queue
                or type(message.get("seq")) is not int or message["seq"] != seq):
            raise Denied("Corrupt queue message")
        return dict(message)

    def _pointer_at(self, directory: str, message_id: str) -> dict | None:
        pointer = self._retention_json(self._relative(directory, message_id + ".json"),
                                       "Corrupt message id index", MAX_ID_POINTER_BYTES)
        if pointer is None:
            return None
        queue, seq = pointer.get("queue"), pointer.get("seq")
        if (not isinstance(queue, str) or not NAME.fullmatch(queue)
                or type(seq) is not int or not 1 <= seq <= INTEGER_LIMIT
                or set(pointer) - {"queue", "seq", "id_generated", "operation", "removal",
                                   "legacy_at", "retained_refs"}
                or ("id_generated" in pointer and type(pointer["id_generated"]) is not bool)
                or any(type(pointer[key]) is not int or not 1 <= pointer[key] <= INTEGER_LIMIT
                       for key in ("operation", "removal") if key in pointer)
                or ("operation" in pointer and "removal" in pointer
                    and pointer["operation"] >= pointer["removal"])):
            raise Denied("Corrupt message id index")
        if "retained_refs" in pointer:
            refs = pointer["retained_refs"]
            if not isinstance(refs, list) or len(refs) > MAX_REFS:
                raise Denied("Corrupt message id retention references")
            for target in refs:
                if (not isinstance(target, list) or len(target) != 3
                        or not isinstance(target[0], str) or not _ID.fullmatch(target[0])
                        or target[0] == message_id
                        or not isinstance(target[1], str) or not NAME.fullmatch(target[1])
                        or type(target[2]) is not int or not 1 <= target[2] <= INTEGER_LIMIT):
                    raise Denied("Corrupt message id retention references")
        if "legacy_at" in pointer:
            _instant(pointer["legacy_at"], "legacy id time")
        return pointer

    def _id_pointer(self, message_id: str) -> dict | None:
        message_id = _id(message_id, "message id")
        return (self._pointer_at("ids", message_id)
                or self._pointer_at("ids-legacy", message_id))

    def _message_by_id(self, message_id: str) -> dict | None:
        pointer = self._id_pointer(message_id)
        if pointer is None:
            return None
        self._decl(pointer["queue"])
        message = self._message(pointer["queue"], pointer["seq"])
        if message is not None and message.get("id") != message_id:
            raise Denied("Message id index does not match its body")
        return message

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

    @staticmethod
    def _removal_binding(message: Mapping) -> dict:
        """Bind source content and availability metadata for a retained tombstone."""
        return {"author": message["author"], "body_digest": digest(canonical(message["body"])),
                "refs_digest": digest(canonical(message["refs"])),
                "deliver_at": message.get("deliver_at")}

    @classmethod
    def _removal_binding_matches(cls, message: Mapping, binding: Mapping) -> bool:
        """Validate old content-only bindings and new bindings with delivery time."""
        expected = cls._removal_binding(message)
        if binding.keys() == _LEGACY_REMOVAL_BINDING_KEYS:
            expected.pop("deliver_at")
        return dict(binding) == expected

    def _validate_removed(self, fact: Any) -> dict:
        if not isinstance(fact, dict) or fact.keys() not in (
                _REMOVED_KEYS, _LEGACY_REMOVED_KEYS, _BOUND_REMOVED_KEYS):
            raise Denied("Corrupt queue removal fact")
        self._actor(fact["by"])
        _instant(fact["at"], "removal time")
        if "id" in fact:
            _id(fact["id"], "removed message id")
        if "binding" in fact:
            binding = fact["binding"]
            if (not isinstance(binding, dict)
                    or binding.keys() not in (_LEGACY_REMOVAL_BINDING_KEYS, _REMOVAL_BINDING_KEYS)
                    or any(not isinstance(binding[key], str) or not _DIGEST.fullmatch(binding[key])
                           for key in ("body_digest", "refs_digest"))):
                raise Denied("Corrupt queue removal binding")
            if "deliver_at" in binding and binding["deliver_at"] is not None:
                _instant(binding["deliver_at"], "removal binding delivery time")
            self._actor(binding["author"])
        return fact

    def _removed(self, queue: str, seq: int) -> dict | None:
        """A validated removal fact, or None; corrupt facts license nothing."""
        name = self._relative(queue, "removed", f"{seq:020d}.json")
        try:
            stored = self._retention_json(name, "Corrupt queue removal fact")
            return self._validate_removed(stored) if stored is not None else None
        except (Denied, LimitExceeded):
            return None

    def _retention_json(self, name: str, error: str, limit: int = 512) -> dict | None:
        try:
            (self.root / name).lstat()
        except FileNotFoundError:
            return None
        try:
            stored = loads_finite(safe_read(self.root, name, limit), object_pairs_hook=_unique_retention_keys)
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
            if seq > state.seq:
                self._bump_query_generation(queue)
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
        self._expire_query_keys(queue, state.compact_from, state.seq)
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

    def _prepare_retention(self, queue: str, head: int,
                            allowance: int | None = None) -> tuple[_Retention, int]:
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
        # Share the remaining record budget with operation maintenance: body
        # retention uses whatever is left. Legacy root discovery adds only a
        # fixed pass over standard queue-layout entries.
        if allowance is None:
            allowance = MAX_RETENTION_SCAN
        remaining = max(0, allowance)
        reconciled = self._reconcile_retirements(min(MAX_RETIRE_RECONCILE, max(1, remaining // 2)))
        if reconciled:
            state = self._retention(queue, head)
        return state, max(0, remaining - reconciled)

    def _proven_gap(self, queue: str, seq: int) -> bool:
        if self._removed_record_present(queue, seq):
            return self._removed(queue, seq) is not None
        return self._pruned(queue, seq)

    def _is_migration_pending(self) -> bool:
        """Whether identity discovery still holds history/removed rows."""
        try:
            state = self._retention_json(self._relative("identity-migration.json"),
                                         "Corrupt queue identity migration")
        except Denied:
            raise
        except (ValueError, RecursionError):
            raise Denied("Corrupt queue identity migration")
        if state is None:
            return (self.root / self._relative("ids-legacy")).exists()
        if not isinstance(state, dict) or type(state.get("done")) is not bool:
            raise Denied("Corrupt queue identity migration")
        if not state["done"]:
            return True
        return (self.root / self._relative("ids-legacy")).exists()

    def _removed_view(self, message_id: str, actor: str) -> dict | None:
        """The minimal view of an authorized removal, or None when unresolved."""
        pointer = self._id_pointer(message_id)
        if pointer is None:
            return None
        queue, seq = pointer["queue"], pointer["seq"]
        fact = self._removed(queue, seq)
        if (fact is None or fact.get("id") != message_id
                or not allows(self._decl(queue).read, actor)):
            return None
        return {"id": message_id, "seq": seq, "queue": queue, "removed": fact}

    def _view(self, message: dict) -> dict:
        """A returned message, carrying ``replaced_by`` once a later message replaced it."""
        by = self._replaced_by(message["queue"], message["seq"])
        return message if by is None else {**message, "replaced_by": by}

    def _awaits(self, message: Mapping, actor: str, ack: str | None) -> bool:
        """Check a live, unreplaced candidate when no run covers it."""
        if ack is None:
            return not self.delivered(message["queue"], message["seq"], actor)
        source = AckSource.bind(message, ack)
        token = source.token(actor.removeprefix("role:"))
        pointer = self._id_pointer(token[:32])
        if pointer is None or pointer["queue"] != ack:
            return True
        receipt = self._message(ack, pointer["seq"])
        return receipt is None or not source.matches(receipt, actor, token)

    def _index_ack(self, message, receipt):
        """Reuse the referenced body already read during append/recovery."""
        queue = message["queue"]
        declaration = self.queues[queue]
        if not declaration.until_ack:
            return
        actor = receipt["body"].get("principal")
        if not isinstance(actor, str) or not PRINCIPAL.fullmatch(actor) or actor == "role:*":
            return
        ack = declaration.pending_ack(actor)
        if ack != receipt["queue"]:
            return
        source = AckSource.bind(message, ack)
        if source.matches(receipt, actor, source.token(actor.removeprefix("role:"))):
            self._extend_skip(queue, message["seq"], actor, ack=ack, message=message)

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
        name = self._relative("refs", message_id, "to.json")
        if not self._present(self.root / name):
            return []
        try:
            entries = loads_finite(safe_read(self.root, name, MAX_MESSAGE_BYTES),
                                   object_pairs_hook=_unique_retention_keys)
        except (ValueError, RecursionError) as exc:
            raise Denied("Corrupt reference index") from exc
        if not isinstance(entries, list) or len(entries) > MAX_REFS:
            raise Denied("Corrupt reference index")
        return entries

    def _check_expected_ref(self, ref_id: str, expected_ref: tuple, actor: str) -> None:
        source = self._message_by_id(ref_id)
        if source is None or (source["queue"], digest(canonical(source["body"])),
                              digest(canonical(source["refs"]))) != expected_ref:
            raise ExpectedReferenceUnavailable("Exact append reference is unavailable")
        self._grant(source["queue"], actor, write=False)

    def _referrer_entries(self, ref_id: str) -> list[tuple[str, str, int, str | None]]:
        """Validate the bounded index against its live message bodies."""
        ids, slots, entries = set(), set(), []
        for entry in self._refs_to(ref_id):
            if not isinstance(entry, dict) or set(entry) not in (
                    {"id", "queue", "seq"}, {"id", "queue", "seq", "author"}):
                raise Denied("Corrupt reference pointer")
            referrer = _id(entry["id"], "referrer id")
            name, seq = entry["queue"], entry["seq"]
            if (not isinstance(name, str) or not NAME.fullmatch(name)
                    or type(seq) is not int or not 1 <= seq <= INTEGER_LIMIT):
                raise Denied("Corrupt reference pointer")
            author = entry.get("author")
            if "author" in entry:
                self._actor(author)
            slot = (name, seq)
            if referrer in ids or slot in slots:
                raise Denied("Conflicting reference pointer")
            message = self._message_by_id(referrer)
            refs = None if message is None else message.get("refs")
            if (message is None or message.get("queue") != name or message.get("seq") != seq
                    or not isinstance(refs, list) or ref_id not in refs
                    or (author is not None and message.get("author") != author)):
                raise Denied("Conflicting reference pointer")
            ids.add(referrer)
            slots.add(slot)
            entries.append((referrer, name, seq, author))
        return entries

    def _referrer_queues(self, ref_id: str) -> set[str]:
        return {queue for _, queue, _, _ in self._referrer_entries(ref_id)}

    def _check_expected_tail(self, queue: str, ref_id: str) -> None:
        if queue in self._referrer_queues(ref_id):
            raise ExpectedReferenceUnavailable("Exact append reference is no longer the tail")

    def _check_expected_referrers(self, queue: str, ref_id: str,
                                 expected: tuple[str, ...]) -> None:
        actual = {identifier for identifier, source, _, _ in self._referrer_entries(ref_id)
                  if source == queue}
        if actual != set(expected):
            raise ExpectedReferenceUnavailable("Exact append reference has unexpected same-queue referrers")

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
        path = self.root / self._relative("refs", target, "to.json")
        if entries is not None:
            pointer = self._id_pointer(target)
            if (not isinstance(pointer, Mapping)
                    or not isinstance(pointer.get("queue"), str)):
                raise Denied("Corrupt reference target pointer")
            self._invalidate_query_key(pointer["queue"])
            atomic_write(path, canonical(entries))
        else:
            sync_dir(path.parent)
        sync_dir(path.parent.parent)

    def _prepare_publish(self, message: Mapping) -> None:
        """Refuse deterministic publish failures before recording an intent."""
        for ref in message["refs"]:
            self._updated_refs(ref, message)

    @staticmethod
    def _deadline(message: Mapping) -> dt.datetime | None:
        value = message.get("deliver_at")
        return None if value is None else _instant(value, "deliver_at")

    def _due(self, message: Mapping, stamp: dt.datetime) -> bool:
        deadline = self._deadline(message)
        return deadline is None or deadline <= stamp

    def _touch_wake(self, principal: str) -> None:
        """Touch one concrete role's wake directory; shared by append and removal."""
        role = identifier(principal[5:])
        wake = self.root / "wake" / role
        mkdir(wake.parent)
        atomic_write(wake, canonical({"at": clock()}))

    def _publish(self, message: dict, stamp: dt.datetime, operation: dict, *,
                 id_generated: bool, legacy: bool) -> None:
        queue, seq, message_id = message["queue"], message["seq"], message["id"]
        path = self.root / self._relative(queue, "messages", f"{seq:020d}.json")
        declaration = self.queues.get(queue)
        citing = declaration and declaration.publication_refs
        before = None
        if citing and (seq != 1 or self._present(path.parent)):
            before = self._citation_stamp(declaration, seq - 1)
        atomic_write(path, canonical(message), exclusive=True)
        for ref in message["refs"]:
            self._add_ref(ref, message)
        replaced = message.get("replaces")
        if replaced is not None:
            target = self._id_pointer(replaced)
            if target is None or target["queue"] != queue:
                raise Denied("Corrupt replacement target pointer")
            if type(target.get("seq")) is int and target["seq"] > self._retained(queue):
                # The predecessor's ``replaced_by`` changes retroactively.
                self._bump_query_generation(queue)
            self._link_replacement(replaced, "next", message)
            self._link_replacement(message_id, "previous", {**target, "id": replaced})
            self._write_once(self._replaced_path(queue, target["seq"]), {"by": message_id})
        pointer = {"queue": queue, "seq": seq, "operation": operation["operation"]}
        if id_generated:
            pointer["id_generated"] = True
        path = self.root / self._relative("ids", message_id + ".json")
        if legacy and (old := self._pointer_at("ids", message_id)):
            if old != pointer and old != {k: v for k, v in pointer.items() if k != "operation"}:
                raise Denied("Conflicting legacy append pointer")
            atomic_write(path, canonical(pointer))
        else:
            self._write_once(path, pointer)
        self._index_message(declaration, message, append=True)
        if seq > self._stored_head(queue):
            atomic_write(self.root / self._relative(queue, "head.json"), canonical({"seq": seq}))
        if citing:
            self._update_citations(declaration, message, before, append=True)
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
                self._write_delivery(queue, seq, author, "append", at, replay=True, message=message)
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
                if target and len(message["refs"]) == 1:
                    self._index_ack(target, message)
                author = target.get("author") if target else None
                if (isinstance(author, str) and author.startswith("role:") and author not in woken
                        and allows(declaration.read, author)
                        and self._wakes(declaration, message, author)):
                    woken.append(author)
            for principal in woken:
                self._touch_wake(principal)

    def _recover_remove(self, intent: Mapping) -> None:
        """Finish a removal committed to the shared operation intent."""
        message, removed, woken = intent["message"], intent["removed"], intent["woken"]
        queue, seq, message_id = message["queue"], message["seq"], message["id"]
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
        if (pointer is None or pointer["queue"] != queue or pointer["seq"] != seq
                or pointer.get("removal", intent["operation"]["operation"])
                != intent["operation"]["operation"]):
            raise Denied("Queue removal intent does not match its id pointer")

        fact_path = self.root / self._relative(queue, "removed", f"{seq:020d}.json")
        if self._present(fact_path):
            if self._removed(queue, seq) != removed:
                raise Denied("Conflicting queue removal fact")
        elif live is None:
            raise Denied("Missing body and removal fact for pending remove")
        self._index_message(self.queues.get(queue), message, append=False)
        self._commit_operation(intent["operation"])
        self._write_once(fact_path, removed)
        pointer.pop("id_generated", None)
        pointer["removal"] = intent["operation"]["operation"]
        atomic_write(self.root / self._relative("ids", message_id + ".json"), canonical(pointer))
        self._remove_message(queue, seq, message, pruned=False)
        for principal in woken:
            self._touch_wake(principal)

    def _recover(self) -> None:
        name = self._relative("intent.json")
        path = self.root / name
        intent = self._retention_json(name, "Corrupt queue operation intent", MAX_MESSAGE_BYTES)
        if intent is None:
            return
        if not isinstance(intent.get("message"), dict):
            raise Denied("Corrupt queue operation intent")
        kind = intent.get("kind", "append")
        message = intent["message"]
        queue, seq = message.get("queue"), message.get("seq")
        if (not isinstance(queue, str) or not NAME.fullmatch(queue)
                or type(seq) is not int or not 1 <= seq <= INTEGER_LIMIT
                or not isinstance(message.get("body"), dict) or not isinstance(message.get("refs"), list)):
            raise Denied("Corrupt queue operation intent")
        message_id = _id(message.get("id"), "operation message id")
        author = self._actor(message.get("author"))
        self._refs(message["refs"])
        _instant(message.get("at"), "message time")
        if message.get("deliver_at") is not None:
            _instant(message["deliver_at"], "deliver_at")
        if message.get("replaces") is not None:
            _id(message["replaces"], "replaced message id")
        removed = intent.get("removed")
        if kind == "remove":
            if set(intent) - {"operation"} != {"kind", "message", "removed", "woken"}:
                raise Denied("Corrupt queue removal intent")
            self._validate_removed(removed)
            if removed.get("id") != message_id:
                raise Denied("Corrupt queue removal intent")
            # Only unbound legacy intents may acquire an operation on replay.
            if "binding" in removed and ("operation" not in intent
                                         or not self._removal_binding_matches(message, removed["binding"])):
                raise Denied("Queue removal intent has an invalid binding")
            author = removed["by"]
        elif (kind != "append" or set(intent) - {"kind", "message", "id_generated", "legacy", "operation"}
              or any(type(intent[key]) is not bool for key in ("id_generated", "legacy") if key in intent)):
            raise Denied("Corrupt queue append intent")
        caller = kind == "append" and not intent.get("id_generated", False)
        if "operation" not in intent:  # pre-operation-retention intent
            if kind == "append":
                try:
                    self._prepare_publish(message)
                except Denied:
                    if (seq > self._stored_head(queue) and self._message(queue, seq) is None
                            and self._id_pointer(message_id) is None):
                        self._unlink_synced(path)
                    raise
                intent["legacy"] = True
            stamp = _instant(clock(), "migration time")
            intent["operation"] = self._new_operation(message, stamp, removed, caller=caller)
            atomic_write(path, canonical(intent))
        operation = self._validate_operation(intent["operation"], queue)
        if (operation["id"] != message_id or operation["seq"] != seq
                or operation["kind"] != self._operation_kind(message, kind == "remove")
                or operation["caller"] != caller or operation["author"] != author
                or operation["fingerprint"] != self._fingerprint(message, removed)):
            raise Denied("Operation record does not match its intent")
        if kind == "remove":
            self._recover_remove(intent)
        else:
            self._prepare_publish(message)
            self._commit_operation(operation, message)
            self._publish(message, _instant(clock(), "now"), operation,
                          id_generated=not caller, legacy=intent.get("legacy", False))
        self._unlink_synced(path)

    def append(self, queue: str, body: Mapping, actor: str, *, refs=None, deliver_at=None,
               id=None, replaces=None, now=None, _expected_ref=None, _expected_tail=None,
               _expected_referrers=None) -> dict:
        """Append one message; ``replaces`` names an earlier message of the same
        author in the same queue that this one replaces (a rewrite or a withdrawal).

        A replaced message is no longer delivered to a reader that has not
        received it; every read of it carries ``replaced_by``. Only the latest
        version can be replaced, so versions form one chain.

        The internal ``_expected_tail=(queue, id)`` requires the sole ref and
        its ``_expected_ref`` (queue, body digest, refs digest) to match. Under
        the append lock, even an exact retry requires the live exact reference
        to have no incoming reference from its own queue. Alternatively,
        ``_expected_referrers=(queue, id, ids)`` requires that same exact source
        and an exact set of same-queue incoming referrer IDs. Both guards run
        under the append lock, including on exact caller-ID retries, and are
        bounded by the queue reference-index limit. Malformed or conflicting
        pointers and unexpected same-queue referrer sets fail closed; cross-queue
        referrers are excluded.
        """
        declaration = self._grant(queue, actor, write=True)
        if replaces is not None:
            _id(replaces, "replaces")
        values = self._body(declaration, body)
        if declaration.snapshot_refs:
            tuple(declaration.reference_ids(values))
        if declaration.publication_refs:
            tuple(declaration.reference_ids(values, publications=True))
        ref_ids = self._refs(refs)
        if _expected_ref is not None and len(ref_ids) != 1:
            raise Denied("A conditional append requires exactly one reference")
        if _expected_tail is not None and (
                not isinstance(_expected_tail, tuple) or len(_expected_tail) != 2
                or ref_ids != (_expected_tail[1],)
                or not isinstance(_expected_ref, tuple) or len(_expected_ref) != 3
                or _expected_ref[0] != _expected_tail[0]):
            raise Denied("A tail guard requires the exact reference in the guarded queue")
        if _expected_referrers is not None:
            if (_expected_tail is not None or not isinstance(_expected_referrers, tuple)
                    or len(_expected_referrers) != 3):
                raise Denied("An incoming-referrer guard requires one exact reference")
            guarded_queue, guarded_id, expected_ids = _expected_referrers
            if (not isinstance(guarded_queue, str) or not NAME.fullmatch(guarded_queue)
                    or ref_ids != (guarded_id,)
                    or not isinstance(_expected_ref, tuple) or len(_expected_ref) != 3
                    or _expected_ref[0] != guarded_queue
                    or not isinstance(expected_ids, tuple) or len(expected_ids) > MAX_REFS):
                raise Denied("An incoming-referrer guard requires one exact reference")
            for referrer_id in expected_ids:
                _id(referrer_id, "expected referrer id")
                if referrer_id == guarded_id:
                    raise Denied("An incoming-referrer guard cannot name its target")
            if len(set(expected_ids)) != len(expected_ids):
                raise Denied("An incoming-referrer guard cannot repeat a referrer")
        deliver = None if deliver_at is None else _instant(deliver_at, "deliver_at")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        if id is not None:
            _id(id, "id")
        with self._locked():
            if _expected_referrers is not None:
                self._check_expected_ref(ref_ids[0], _expected_ref, actor)
                self._check_expected_referrers(*_expected_referrers)
            elif _expected_tail is not None:
                self._check_expected_ref(ref_ids[0], _expected_ref, actor)
                self._check_expected_tail(*_expected_tail)
            request = {"queue": queue, "author": actor, "id": id, "body": values,
                       "refs": list(ref_ids), "deliver_at": deliver_at, "replaces": replaces}
            if id is not None and self._message_by_id(id) is not None:
                return self._retry_append(request)
            migration_done, remaining = self._maintain_operations(declaration, stamp)
            if id is not None:
                retry = self._retry_append(request)
                if retry is not None:
                    return retry
            if not migration_done:
                raise Busy("Queue identity migration is still discovering dependencies")
            if declaration.retain_last is not None and (deliver is not None or ref_ids):
                raise Denied(f"Queue {declaration.name} with retain_last does not accept "
                             "refs or delayed messages")
            if _expected_ref is None:
                self._check_refs(ref_ids, actor)
            elif _expected_tail is None and _expected_referrers is None:
                # An exact-reference-only append can still retry by receipt.
                self._check_expected_ref(ref_ids[0], _expected_ref, actor)
            target = None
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
            while (self._id_pointer(message_id) is not None or self._retire_pending(message_id)
                   or self._replacement_holds(message_id) or self._refs_to(message_id)):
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
            operation = self._new_operation(message, stamp, caller=not id_generated,
                                            predecessor=target)
            atomic_write(self.root / self._relative("intent.json"), canonical({
                "message": message, "id_generated": id_generated, "operation": operation,
            }))
            self._recover()
            if declaration.retain_last is not None:
                self._retain_last(declaration.name, declaration, remaining)
            else:
                self._retain(declaration.name, declaration, stamp, remaining)
            return message

    def append_generic(self, queue: str, body: Mapping, actor: str, *, refs=None,
                       deliver_at=None, id=None, replaces=None, now=None) -> dict:
        """Append through the model-facing generic path.

        The queue must explicitly declare ``generic_write = true``; an absent
        field fails closed and never inherits from ``write``. The same
        authenticated actor, queue write grant and schema checks as the
        trusted :meth:`append` path still apply.
        """
        declaration = self._grant(queue, actor, write=True)
        if declaration.generic_write is not True:
            raise Denied(f"Queue {declaration.name} does not allow generic writes")
        return self.append(queue, body, actor, refs=refs, deliver_at=deliver_at,
                           id=id, replaces=replaces, now=now)

    def _removal_target(self, message_id, expected=None):
        """Under queues.lock: conditional withdrawal tolerates absence, not ID reuse."""
        pointer = self._id_pointer(message_id)
        if pointer is not None:
            message = self._message(pointer["queue"], pointer["seq"])
            if message is not None and message.get("id") == message_id:
                if expected is not None and self._fingerprint(message) != self._fingerprint(expected):
                    raise Denied("Message does not match expected append request")
                return message
            if message is not None or "removal" not in pointer:
                raise Denied(f"No message {message_id}")
        if expected is None:
            raise Denied(f"No message {message_id}")
        return None

    def remove(self, message_id: str, actor: str, *, now=None, expected=None) -> dict | None:
        """Remove one message under its queue's declared ``remove`` authority.

        A durable operation intent precedes the removal fact and body unlink;
        the next consuming access recovers it before returning a body.
        A queue may declare removal wakes: the readers are selected from
        delivery facts before those facts are unlinked, and touched only
        after the removal commits, so a failed removal never wakes anyone.
        """
        message_id = _id(message_id, "message id")
        actor = self._actor(actor)
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        with self._locked():
            message = self._removal_target(message_id, expected)
            if message is None:
                return None
            queue, seq = message["queue"], message["seq"]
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
            self._maintain_operations(declaration, stamp)
            removed = {"by": actor, "at": stamp.isoformat(timespec="seconds"),
                       "id": message_id}
            if declaration.removal_binding:
                removed["binding"] = self._removal_binding(message)
            operation = self._new_operation(message, stamp, removed)
            # From this point the removal is committed: recovery completes its
            # fact, id tombstone, body cleanup and wakes before any later read.
            atomic_write(self.root / self._relative("intent.json"), canonical({
                "kind": "remove", "message": message, "removed": removed,
                "woken": list(woken), "operation": operation,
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

    def _write_delivery(self, queue: str, seq: int, actor: str, unit: str, at: str, *,
                        replay: bool = False, message=None) -> dict:
        """Create one fact inside the lock; the first writer's bytes win."""
        if (not isinstance(unit, str) or len(unit) > _DELIVERY_UNIT_MAX
                or "\x00" in unit):
            raise Denied("delivery unit must be a bounded string")
        at = _instant(at, "delivery time").isoformat(timespec="seconds")
        existing = self._delivery(queue, seq, actor)
        if existing is not None:
            if replay:
                directory = self._delivery_dir(queue, seq)
                sync_dir(directory)
                sync_dir(directory.parent)
                self._extend_skip(queue, seq, actor, message=message)
            return existing
        # Retire joined continuations before the new fact becomes visible.
        self._invalidate_query_key(queue)
        record = {"unit": unit, "at": at}
        self._write_once(self._delivery_path(queue, seq, actor), record)
        # Every fact write extends the derived runs; callers hold the queue
        # lock, so the index and the facts it summarizes move together.
        self._extend_skip(queue, seq, actor, message=message)
        # A body delivery supersedes any prompt-budget retrieval notice for
        # the same message and reader: the notice never counts as delivery.
        try:
            self._notice_path(queue, seq, actor).unlink(missing_ok=True)
            _parent = self._notice_path(queue, seq, actor).parent
            try:
                _parent.rmdir()
            except OSError:
                pass
            else:
                try:
                    sync_dir(_parent.parent)
                except Exception:
                    pass
        except (Denied, ValueError, RecursionError, OSError):
            pass
        return record

    def _notice_dir(self, queue: str, seq: int) -> Path:
        if type(seq) is not int or seq < 1:
            raise Denied("delivery sequence must be positive")
        return self.root / self._relative(queue, "prompt_notice", f"{seq:020d}")

    def _notice_path(self, queue: str, seq: int, actor: str) -> Path:
        return self._notice_dir(queue, seq) / (self._actor(actor).replace(":", "_") + ".json")

    def _notice(self, queue: str, seq: int, actor: str) -> dict | None:
        """One retrieval-notice fact, or None when absent; corrupt never suppresses."""
        actor = self._actor(actor)
        name = self._relative(queue, "prompt_notice", f"{seq:020d}",
                              actor.replace(":", "_") + ".json")
        try:
            stored = self._retention_json(name, "Corrupt prompt-budget notice",
                                          MAX_PROMPT_NOTICE_BYTES)
        except (Denied, LimitExceeded, ValueError, RecursionError):
            return None
        if stored is None:
            return None
        try:
            if (not isinstance(stored, Mapping) or set(stored) != _NOTICE_KEYS):
                return None
            _id(stored["id"], "notice message id")
            for key in ("body_digest", "refs_digest"):
                value = stored[key]
                if not isinstance(value, str) or not _DIGEST.fullmatch(value):
                    return None
            _instant(stored["at"], "notice time")
            unit = stored["unit"]
            if (not isinstance(unit, str) or len(unit) > _DELIVERY_UNIT_MAX
                    or "\x00" in unit):
                return None
        except (Denied, ValueError, RecursionError):
            return None
        return dict(stored)

    def _has_valid_prompt_notice(self, queue: str, seq: int, actor: str, message: Mapping) -> bool:
        """Whether a stored notice names this exact live body and suppresses its wake."""
        try:
            stored = self._notice(queue, seq, actor)
        except (Denied, ValueError, RecursionError, OSError):
            return False
        if stored is None:
            return False
        try:
            if stored["id"] != message.get("id"):
                return False
            body = message.get("body")
            refs = message.get("refs")
            if not isinstance(body, dict) or not isinstance(refs, list):
                return False
            if stored["body_digest"] != digest(canonical(body)):
                return False
            if stored["refs_digest"] != digest(canonical(refs)):
                return False
        except (Denied, ValueError, RecursionError):
            return False
        return True

    def record_prompt_notice(self, queue: str, seq: int, actor: str, unit: str, *,
                             id: str, body_digest: str, refs_digest: str, now=None) -> dict | None:
        """Record that a prompt-budget stub for ``seq`` was handed to ``actor``.

        The notice suppresses only the repeat wake for that exact unchanged
        stub; it never counts as delivery and carries no acknowledgement.
        The opening already supplied the exact digests, so this records
        without rereading the omitted body: ``due`` validates the stored
        digests against the live message, so stale or corrupt bindings fail
        open. A later body handoff or read supersedes it via ``_write_delivery``.
        """
        declaration = self._grant(queue, actor, write=False)
        if type(seq) is not int or seq < 1:
            raise Denied("delivery sequence must be positive")
        _id(id, "notice message id")
        for value in (body_digest, refs_digest):
            if not isinstance(value, str) or not _DIGEST.fullmatch(value):
                raise Denied("Invalid notice digest")
        if (not isinstance(unit, str) or len(unit) > _DELIVERY_UNIT_MAX
                or "\x00" in unit):
            raise Denied("delivery unit must be a bounded string")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        with self._locked():
            if seq > self._head(declaration.name):
                raise Denied("notice sequence is beyond the queue head")
            # No second body read: the handed opening already supplied the
            # exact digests. Only pin that the stored body still exists so no
            # notice sidecar can be created after concurrent retirement;
            # ``due`` validates the stored digests against the live message,
            # so a changed or corrupt binding simply never suppresses the wake.
            body_path = self._body_path(declaration.name, seq)
            try:
                entry = body_path.lstat()
            except FileNotFoundError:
                raise Denied("No message for retrieval notice") from None
            except OSError as exc:
                raise Denied("Unsafe or unavailable message path") from exc
            if not stat.S_ISREG(entry.st_mode) or entry.st_nlink != 1:
                raise Denied("Corrupt queue message")
            if body_path.parent.is_symlink() or body_path.parent.parent.is_symlink():
                raise Denied("Unsafe queue message path")
            if self._delivery(declaration.name, seq, actor) is not None:
                # Already delivered: the body fact supersedes any notice.
                try:
                    self._notice_path(declaration.name, seq, actor).unlink(missing_ok=True)
                except OSError:
                    pass
                return None
            at = stamp.isoformat(timespec="seconds")
            record = {"id": id, "body_digest": body_digest, "refs_digest": refs_digest,
                      "at": at, "unit": unit}
            if len(canonical(record)) > MAX_PROMPT_NOTICE_BYTES:
                raise Denied("Retrieval notice exceeds its format bound")
            path = self._notice_path(declaration.name, seq, actor)
            try:
                existing = self._notice(declaration.name, seq, actor)
            except (Denied, ValueError, RecursionError, OSError):
                existing = None
            if existing is not None and dict({k: existing[k] for k in ("id", "body_digest", "refs_digest")}) == {"id": id, "body_digest": body_digest, "refs_digest": refs_digest}:
                return existing
            # Bound principals per message like delivery facts; a corrupt
            # directory fails closed without writing.
            try:
                parent = path.parent
                if self._present(parent):
                    if parent.is_symlink() or not parent.is_dir():
                        raise Denied("Corrupt notice directory")
                    entries = []
                    for entry in parent.iterdir():
                        if len(entries) >= DELIVERY_MAX_PRINCIPALS:
                            raise Denied("Notice directory exceeds its bound")
                        if (entry.is_symlink() or not entry.is_file()
                                or not entry.name.endswith(".json")):
                            raise Denied("Corrupt notice record")
                        entries.append(entry)
                    if len(entries) >= DELIVERY_MAX_PRINCIPALS and not self._present(path):
                        raise Denied("Notice directory exceeds its bound")
                else:
                    mkdir(parent)
            except Denied:
                raise
            except OSError as exc:
                raise Denied("Cannot record retrieval notice") from exc
            if existing is not None:
                atomic_write(path, canonical(record))
                sync_dir(path.parent.parent)
            else:
                self._write_once(path, record)
            return record

    def _remove_prompt_notices(self, queue: str, seq: int) -> None:
        """Remove one message's bounded notice directory with its message."""
        directory = self._notice_dir(queue, seq)
        if not self._present(directory):
            return
        if directory.is_symlink() or not directory.is_dir():
            raise Denied("Corrupt notice directory")
        entries = []
        for entry in directory.iterdir():
            if len(entries) >= DELIVERY_MAX_PRINCIPALS:
                raise Denied("Notice directory exceeds its bound")
            if entry.is_symlink() or not entry.is_file() or not entry.name.endswith(".json"):
                raise Denied("Corrupt notice record")
            entries.append(entry)
        for entry in entries:
            entry.unlink()
        directory.rmdir()
        sync_dir(directory.parent)

    def _skip_path(self, queue: str, actor: str, ack=None) -> Path:
        prefix = "ack." if ack else ""
        return (self.root / self._relative(queue, "skip")
                / (prefix + self._actor(actor).replace(":", "_") + ".json"))

    def _save_skip(self, path, runs, gates, ack):
        latest = max(gates, key=lambda gate: _instant(gate[1], "deliver_at"), default=None)
        data = {"runs": runs, "gates": gates, "until": latest[1] if latest else None}
        if ack:
            data["ack"] = [ack, self._query_generation(ack)]
        atomic_write(path, canonical(data))

    def _skip_index(self, queue: str, actor: str, head: int, *,
                    stamp: dt.datetime | None = None,
                    compact: bool = False, ack=None) -> tuple[tuple, tuple]:
        """Validated delivery or acknowledgement runs and delayed gates for one reader.

        Each run is ``(start, end)``: every message in it has the selected fact
        for ``actor``. Each gate is ``(seq, deliver_at)`` for a delivered
        delayed message in a run. ``until`` is the maximum gate deadline, or
        None when there are no gates. Missing or malformed state fails closed
        to empty runs, i.e. a full scan; no fact is inferred from the index.
        When ``stamp`` shows every gate elapsed (``until`` at or before it),
        gates are ignored for this observation without parsing deadlines or
        rewriting. With ``compact=True`` a legacy file without ``until`` gains
        one while keeping every gate; no lookup ever drops a gate.
        """
        path = self._skip_path(queue, actor, ack)
        try:
            stored = self._optional_json(path.relative_to(self.root).as_posix())
            if ack and isinstance(stored, dict):
                revision = self._query_generation(ack, create=False)
                if not revision or stored.pop("ack", None) != [ack, revision]:
                    return (), ()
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
            self._save_skip(path, runs, gates, ack)
        return tuple(runs), gates

    @staticmethod
    def _skip_to(index: tuple[tuple, tuple], seq: int, stamp: dt.datetime, *,
                 independent: bool = False) -> int:
        """Skip delivered, due messages starting at ``seq + 1``.

        A delivered message with a future ``deliver_at`` is a head-of-line
        boundary at this observation time, so the scan stops just before it.
        All other messages in a delivered run are due at every ``now`` and can
        be crossed without changing what a scan sees. With ``independent``
        an opt-in independent queue skips delivered runs without gate
        head-of-line checks: future rows never block later ones.
        """
        runs, gates = index
        for start, end in runs:
            if end < seq + 1:
                continue
            if start > seq + 1:
                break
            if independent:
                return end
            for gate_seq, deadline in gates:
                if gate_seq > end:
                    break
                if gate_seq > seq and _instant(deadline, "deliver_at") > stamp:
                    return gate_seq - 1
            return end
        return seq

    def _extend_skip(self, queue: str, seq: int, actor: str, *, ack=None, message=None) -> None:
        """Add one fact to ``actor``'s runs; called under the lock.

        An out-of-order by-ID handoff joins neighbouring runs when the gap is
        filled. Each fact write touches one small index file, not the retained
        bodies. A message we cannot summarize leaves no index to skip with.
        """
        path = self._skip_path(queue, actor, ack)
        try:
            if message is None:
                message = self._message(queue, seq)
            if message is None:
                return
            runs, gates = self._skip_index(queue, actor, self._head(queue), ack=ack)
            if any(start <= seq <= end for start, end in runs):
                sync_dir(path.parent)
                return
            runs, gates = list(runs), list(gates)
            gates = [gate for gate in gates if gate[0] != seq]
            deadline = message.get("deliver_at")
            if deadline is not None:
                gates.append((seq, deadline))
            gates.sort()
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
            self._save_skip(path, runs, gates, ack)
            sync_dir(path.parent.parent)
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
        retained prefix and skips messages no longer pending for ``actor``.
        By default a future row ends the page (head-of-line); an opt-in
        independent queue skips future rows instead, while an explicit cursor
        keeps head-of-line history semantics. ``unit`` names the consuming
        operation when delivery is recorded.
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
            migration_done, remaining = self._maintain_operations(declaration, stamp)
            head = self._head(declaration.name)
            seq = (cursor if cursor is not None
                   else max(self._retained(declaration.name), 0))
            # An explicit cursor pages history: delivered rows are returned.
            ack = declaration.pending_ack(actor)
            index = (self._skip_index(declaration.name, actor, head, ack=ack,
                                      stamp=stamp, compact=True)
                     if cursor is None else ((), ()))
            rows, delayed = [], False
            # Bound the page by rows returned, not by positions examined:
            # already-delivered rows are skipped and must never push a later
            # undelivered message out of reach. By default the scan still
            # stops at a not-yet-due message (head-of-line) and at the queue
            # head. An opt-in independent queue instead skips future rows so
            # an earlier deadline never blocks a later due message; explicit
            # cursor pages keep head-of-line history semantics and never
            # expose a future body.
            independent = declaration.independent_delivery and cursor is None
            while seq < head and len(rows) < limit:
                seq = self._skip_to(index, seq, stamp, independent=independent)
                if seq >= head:
                    break
                candidate = seq + 1
                message = self._message(declaration.name, candidate)
                if (message is not None and cursor is None
                        and self._replaced_by(declaration.name, candidate) is not None):
                    seq = candidate  # replaced: never delivered, never a head-of-line gate
                    continue
                if message is not None and not self._due(message, stamp):
                    if independent:
                        seq = candidate  # skip: no delivery, no body, no gate
                        continue
                    delayed = True  # head-of-line: no page may cross it
                    break
                seq = candidate
                if message is None:
                    # History names a removed message only with its complete
                    # inline fact; legacy facts without an id never produce a
                    # partial row.
                    fact = (self._removed(declaration.name, candidate)
                            if cursor is not None else None)
                    if fact is not None:
                        message_id = fact.get("id")
                        if message_id is None:
                            if not migration_done:
                                raise Busy("Queue identity migration is still discovering dependencies")
                            raise Denied("Legacy removal fact is missing its id")
                        rows.append({"id": message_id, "seq": candidate,
                                     "queue": declaration.name, "removed": fact})
                    continue
                if cursor is None and not self._awaits(message, actor, ack):
                    continue
                if unit is not None:
                    self._write_delivery(declaration.name, candidate, actor, unit,
                                         stamp.isoformat(timespec="seconds"), message=message)
                rows.append(self._view(message))
            # Do not prune an undiscovered legacy body: it may be the only
            # durable source of an id and its dependencies. Appends already
            # wait for this migration; keep retention consistent with that hold.
            if migration_done:
                if declaration.retain_last is not None:
                    self._retain_last(declaration.name, declaration, remaining)
                else:
                    self._retain(declaration.name, declaration, stamp, remaining)
            return {"messages": rows, "next": seq, "head": head,
                    "more": seq < head, "delayed": delayed}

    def pending(self, queue: str, actor: str, *, newest: int = PAGE_DEFAULT, now=None,
                prefer_unnoticed: bool = False) -> dict:
        """Count due pending messages and select a bounded opening view.

        The scan starts at the retained prefix, skips gaps and settled rows, and ends at a not-yet-due message (head-of-line)
        or the queue head. An opt-in independent queue instead skips future
        rows to the head, so an earlier deadline never blocks later due rows. A delivered prefix is skipped, not counted, so it
        cannot hide a later undelivered message. By default, ``messages`` holds
        the oldest ``newest`` (0..PAGE_MAX) counted messages. With
        ``prefer_unnoticed``, messages without a valid prompt notice are selected
        whenever any exist; noticed messages fill the view only when none do.
        The result stays in sequence order and the count still includes every
        pending message.
        Read-only: no lock, delivery, body or index write.
        """
        declaration = self._grant(queue, actor, write=False)
        if type(newest) is not int or not 0 <= newest <= PAGE_MAX:
            raise Denied(f"newest must be from 0 to {PAGE_MAX}")
        if type(prefer_unnoticed) is not bool:
            raise Denied("prefer_unnoticed must be a boolean")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        head = self._head(declaration.name)
        seq = max(self._retained(declaration.name), 0)
        ack = declaration.pending_ack(actor)
        index = self._skip_index(declaration.name, actor, head, stamp=stamp, ack=ack)
        count, rows, noticed = 0, [], []
        # Count undelivered messages, not examined positions: a delivered
        # run of any length cannot hide the next undelivered message.
        # By default a not-yet-due message still ends the contiguous run
        # (head-of-line). An independent queue skips future rows instead so
        # an earlier deadline never hides a later due message; skipped rows
        # are neither counted nor exposed.
        independent = declaration.independent_delivery
        while seq < head:
            seq = self._skip_to(index, seq, stamp, independent=independent)
            if seq >= head:
                break
            candidate = seq + 1
            message = self._message(declaration.name, candidate)
            if message is not None and self._replaced_by(declaration.name, candidate) is not None:
                seq = candidate  # replaced: as a read, skip it without gating
                continue
            if message is not None and not self._due(message, stamp):
                if independent:
                    seq = candidate  # skip: no count, no body, no gate
                    continue
                break  # head-of-line: a read stops here too, so do not cross it
            seq = candidate
            if message is None or not self._awaits(message, actor, ack):
                continue
            count += 1
            if not newest:
                continue
            if not prefer_unnoticed:
                if len(rows) < newest:
                    rows.append(message)
                continue
            if len(rows) >= newest:
                continue
            if self._has_valid_prompt_notice(declaration.name, candidate, actor, message):
                if len(noticed) < newest:
                    noticed.append(message)
            else:
                rows.append(message)
        if prefer_unnoticed and not rows:
            rows = noticed[:newest]
        more = count > len(rows) or seq < head
        return {"queue": declaration.name, "count": count, "more": more, "messages": rows,
                "through": seq}

    def due(self, queue: str, actor: str, *, now=None) -> bool:
        """Whether a due, wake-eligible message awaiting delivery wakes ``actor``.

        Delivery (or the selected acknowledgement) ends a wake; a handed
        prompt-budget stub additionally records a retrieval notice bound to
        the exact body so the same unchanged stub does not wake again. The
        notice never counts as delivery. Besides the queue's ``wake`` list,
        a reply wakes the author of the message it refers to (see ``_wakes``),
        so a thread reaches whoever started it. An undelivered message stays
        read-pending; it just does not wake again. Read-only: no lock, no
        delivery, no body or index write.
        """
        return self._scan_wakes(queue, actor, now, due_only=True)[0]

    def _still_idle(self, prefix: _IdlePrefix, queue: str, actor: str, head: int,
                    retained: int, stamp: dt.datetime) -> bool:
        # Delivery facts are monotone. Ack removal can reopen work, so
        # acknowledgement scans never reuse an idle prefix.
        if stamp < prefix.observed or head < prefix.head:
            return False
        if prefix.earliest is None:
            return True
        deadline, seq = prefix.earliest
        if stamp >= deadline or seq <= retained:
            return False
        message = self._message(queue, seq)
        return (message is not None and self._replaced_by(queue, seq) is None
                and self._awaits(message, actor, None)
                and self._deadline(message) == deadline)

    def _scan_wakes(self, queue: str, actor: str, now, *,
                    due_only: bool) -> tuple[bool, dt.datetime | None]:
        """Stop at a wake for due(), or find the reachable deadline for next_delivery()."""
        declaration = self._grant(queue, actor, write=False)
        stamp = _instant(now if now is not None else clock(), "now")
        queue = declaration.name
        head = self._head(queue)
        seq = max(self._retained(queue), 0)
        independent = declaration.independent_delivery
        # Explicit wake membership bounds the keys and makes eligibility
        # independent of referenced messages in other queues. Concurrent scans
        # publish whole immutable observations; each reuse validates its own.
        ack = declaration.pending_ack(actor)
        cacheable = independent and actor in declaration.wake and ack is None
        key = (queue, actor)
        earliest = None
        if cacheable and (prefix := self._idle_prefix.get(key)) is not None:
            if self._still_idle(prefix, queue, actor, head, seq, stamp):
                seq = max(seq, prefix.head)
                earliest = prefix.earliest
            else:
                self._idle_prefix.pop(key, None)
        if seq < head:
            index = self._skip_index(queue, actor, head, stamp=stamp, ack=ack)
        while seq < head:
            seq = self._skip_to(index, seq, stamp, independent=independent) + 1
            if seq > head:
                break
            message = self._message(queue, seq)
            if message is None or self._replaced_by(queue, seq) is not None:
                continue
            deadline = self._deadline(message)
            if deadline is not None and deadline > stamp:
                if ((not due_only or cacheable) and self._wakes(declaration, message, actor)
                        and self._awaits(message, actor, ack)):
                    if earliest is None or deadline < earliest[0]:
                        earliest = deadline, seq
                if not independent:
                    break  # FIFO stops even at a delivered or ineligible future row.
                continue
            if not due_only:
                # Deadline queries need no delivery or notice reads for due rows.
                if cacheable and self._wakes(declaration, message, actor):
                    cacheable = False
                continue
            if self._wakes(declaration, message, actor) and self._awaits(message, actor, ack):
                # Never cache across a notice: its binding must be checked live.
                if not self._has_valid_prompt_notice(queue, seq, actor, message):
                    return True, None
                cacheable = False
        if cacheable:
            self._idle_prefix[key] = _IdlePrefix(head, stamp, earliest)
        return False, earliest[0] if earliest else None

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
        with self._locked():
            message = self._message(declaration.name, seq)
            if message is None:
                raise Denied("No message to deliver")
            if not handed and not self._due(message, stamp):
                raise Denied("Cannot record delivery for an undelivered message")
            return self._write_delivery(declaration.name, seq, actor, unit,
                                        stamp.isoformat(timespec="seconds"), message=message)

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
                if (message := self._message(queue, candidate)) is not None:
                    self._write_delivery(queue, candidate, principal, "migration", at, message=message)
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
        scans, from the retained prefix to the head, skipping retention gaps.
        By default it stops at the first not-due message (head-of-line) and
        examines at the queue head; an opt-in independent queue instead scans
        to the head and returns the minimum future deadline. Only messages
        that would wake ``actor`` (see ``_wakes``) and have no delivery fact
        for it count. Trust: ``deliver_at`` is validated through ``_instant``
        and the read grant is checked. Retry/cancellation: none. Evidence:
        the message's stored ``deliver_at`` field. Failure: raises ``Denied``
        for an undeclared queue, an invalid actor, a missing read grant or a
        corrupt ``deliver_at``. Read-only: no lock, no delivery, no body or
        index write.
        """
        return self._scan_wakes(queue, actor, now, due_only=False)[1]

    def _read_by_id(self, id: str, actor: str, stamp: dt.datetime) -> dict:
        """Grant-checked body lookup by id; callers decide its due contract.

        ``refs`` uses this listing path so an authorized reader can still
        follow a reference to a pending delayed message; only a reader handoff
        (``message``, including nested opening bodies) requires the body due.
        """
        message_id = _id(id, "message id")
        pointer = self._id_pointer(message_id)
        if pointer is None:
            raise Denied(f"No message {message_id}")
        queue, seq = pointer["queue"], pointer["seq"]
        declaration = self._decl(queue)
        if not allows(declaration.read, actor):
            if self._present(self._body_path(queue, seq)):
                self._grant(queue, actor, write=False)
            raise Denied(f"No message {message_id}")
        self._maintain_operations(declaration, stamp)
        message = self._message_by_id(message_id)
        if message is None:
            removed = self._removed_view(message_id, actor)
            if removed is not None:
                return removed
            # Reconstruct a missing inline id on demand when the pointer names
            # this exact slot; history without an id still fails closed below.
            try:
                pointer = self._id_pointer(message_id)
            except Denied:
                pointer = None
            if pointer is not None:
                fact = self._removed(pointer["queue"], pointer["seq"])
                if fact is not None and "id" not in fact:
                    self._invalidate_query_key(pointer["queue"])
                    atomic_write(self.root / self._relative(pointer["queue"], "removed",
                                                             f"{pointer['seq']:020d}.json"),
                                 canonical({**fact, "id": message_id}))
                    return {"id": message_id, "seq": pointer["seq"],
                            "queue": pointer["queue"],
                            "removed": {**fact, "id": message_id}}
            raise Denied(f"No message {message_id}")
        return message

    def message(self, id: str, actor: str, *, unit=None, now=None,
                no_recovery: bool = False) -> dict:
        """Resolve one readable, due message, optionally recording its delivery.

        ``unit`` names the consuming operation; without it no delivery fact is
        recorded. By default, recovery completes any committed queue operation
        under the lock before lookup. An inspection may pass ``no_recovery`` to
        refuse a pending operation with ``Busy`` instead; this mode cannot
        record a delivery. The body is handed over only at or after its
        ``deliver_at``; a body withheld by the deadline is neither returned nor
        credited.
        """
        actor = self._actor(actor)
        if type(no_recovery) is not bool:
            raise Denied("no_recovery must be a boolean")
        if no_recovery and unit is not None:
            raise Denied("non-recovering message lookup cannot record delivery")
        if unit is not None and (not isinstance(unit, str) or len(unit) > _DELIVERY_UNIT_MAX
                                 or "\x00" in unit):
            raise Denied("delivery unit must be a bounded string")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        # Normal reads complete committed operations before resolving an id;
        # exact inspection instead refuses to expose another operation's result.
        with self._locked(migrate=False, no_recovery=no_recovery):
            message = self._read_by_id(id, actor, stamp)
            if "removed" in message:
                return message  # no body, no due check and no delivery credit
            if not self._due(message, stamp):
                raise Denied("Message is not due yet")
            if unit is not None:
                self._write_delivery(message["queue"], message["seq"], actor, unit,
                                     stamp.isoformat(timespec="seconds"), message=message)
            return self._view(message)

    def peek_ref(self, id: str, actor: str, *, max_bytes: int, now=None) -> dict:
        """Bounded opening lookup for one referenced message record.

        Under the queue lock, resolves id for actor and checks the
        immutable message record file size before reading or parsing it,
        via safe_read_info with the smaller of ``max_bytes`` and the
        intrinsic message-record bound. Returns a dict with ``record``
        (due view or None), ``record_bytes`` (actual file bytes loaded,
        zero when refused), ``size_refused`` and ``due`` (None when size
        prevented learning the deadline).

        A delayed record is read only when its complete file fits the
        remaining allowance; its bytes are charged, but its body is not
        returned or credited. Readable due records return their view
        (including replaced_by when replaced). Missing, unreadable or
        removed targets raise Denied without loading record bytes,
        matching the opening unavailable path. A record that was read
        but fails decoded validation reports an unavailable result that
        still charges its file bytes, without exposing its content.
        Recovery completes a committed operation before the lookup, as
        other reads do.
        """
        actor = self._actor(actor)
        if type(max_bytes) is not int or max_bytes < 0:
            raise Denied("reference read budget must be a non-negative integer")
        stamp = _instant(now, "now") if now is not None else _instant(clock(), "now")
        with self._locked(migrate=False):
            message_id = _id(id, "message id")
            pointer = self._id_pointer(message_id)
            if pointer is None:
                raise Denied(f"No message {message_id}")
            queue, seq = pointer["queue"], pointer["seq"]
            declaration = self._decl(queue)
            if not allows(declaration.read, actor):
                if self._present(self._body_path(queue, seq)):
                    self._grant(queue, actor, write=False)
                raise Denied(f"No message {message_id}")
            self._maintain_operations(declaration, stamp)
            name = self._relative(queue, "messages", f"{seq:020d}.json")
            limit = min(max_bytes, MAX_MESSAGE_BYTES)
            try:
                raw, _ = safe_read_info(self.root, name, limit)
            except LimitExceeded as exc:
                if max_bytes >= MAX_MESSAGE_BYTES:
                    raise Denied("Queue message exceeds its intrinsic record bound") from exc
                return {"record": None, "record_bytes": 0,
                        "size_refused": True, "due": None}
            try:
                message = loads_finite(raw, object_pairs_hook=_unique_retention_keys)
                if (not isinstance(message, Mapping) or message.get("queue") != queue
                        or type(message.get("seq")) is not int or message["seq"] != seq):
                    raise Denied("Corrupt queue message")
                record = dict(message)
                if record.get("id") != message_id:
                    raise Denied("Message id index does not match its body")
                due = self._due(record, stamp)
                view = self._view(record) if due else None
            except (Denied, ValueError, RecursionError, OSError, LimitExceeded):
                return {"record": None, "record_bytes": len(raw),
                        "size_refused": False, "due": None}
            return {"record": view,
                    "record_bytes": len(raw), "size_refused": False, "due": due}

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
            message = self._read_by_id(id, actor, stamp)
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
                    # No silent omission: an authorized removed referrer with a
                    # present fact must resolve, not disappear.
                    try:
                        pointer = self._id_pointer(item)
                    except Denied:
                        continue
                    if pointer is not None:
                        queue, seq = pointer["queue"], pointer["seq"]
                        fact = self._removed(queue, seq)
                        if (fact is not None and fact.get("id") == item
                                and allows(self._decl(queue).read, actor)):
                            # Unreachable with the strict view above, kept for
                            # explicitness.
                            raise Denied("Legacy removal fact is missing its id")
                        if (fact is not None and fact.get("id") is None
                                and allows(self._decl(queue).read, actor)):
                            if self._is_migration_pending():
                                raise Busy("Queue identity migration is still discovering dependencies")
                            raise Denied("Legacy removal fact is missing its id")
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
                                         stamp.isoformat(timespec="seconds"), message=referred)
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
        sync_dir(directory.parent)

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
                ack = None
                actor = self._cursor_principal(path.stem.removeprefix("ack."))
                if path.stem.startswith("ack."):
                    ack = self._decl(queue).pending_ack(actor)
                    if not ack:
                        path.unlink(missing_ok=True)
                        continue
            except Denied:
                path.unlink(missing_ok=True)  # an unnamed summary cannot be used
                continue
            runs, gates = self._skip_index(queue, actor, head, ack=ack)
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
                self._save_skip(path, remaining, gates, ack)
            else:
                path.unlink(missing_ok=True)

    @staticmethod
    def _retire_directory(path: Path) -> bool:
        try:
            entry = path.lstat()
        except FileNotFoundError:
            return False
        if (not stat.S_ISDIR(entry.st_mode)
                or getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
            raise Denied("Unsafe retirement directory")
        return True

    def _retire_directories(self) -> tuple[Path, Path, Path]:
        base = self.root / self._relative()
        self._retire_directory(base)
        first, second, conflicts = (base / name for name in (*_RETIRE_BUCKETS, "retire-conflicts.d"))
        for directory in (first, second, conflicts):
            self._retire_directory(directory)
        return first, second, conflicts

    def _retire_phase(self) -> bool:
        # An empty record needs no staged write: create/unlink changes the
        # phase atomically, and either phase still searches both buckets.
        name = self._relative("retire-phase.bin")
        if not self._present(self.root / name):
            return False
        try:
            if safe_read(self.root, name, 0) == b"":
                return True
        except (Denied, LimitExceeded):
            pass
        raise Denied("Corrupt retirement phase")

    def _legacy_retire_directory(self) -> Path | None:
        """Locate the former bucket without treating a declared queue as metadata."""
        path = self.root / self._relative(_LEGACY_RETIRE_BUCKET)
        try:
            entry = path.lstat()
        except FileNotFoundError:
            return None
        if (not stat.S_ISDIR(entry.st_mode)
                or getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
            return None
        return path

    def _legacy_retire_entries(self, limit: int) -> list[str]:
        """Select a bounded batch beyond the standard queue-root layout."""
        directory = self._legacy_retire_directory()
        if directory is None or limit <= 0:
            return []
        names = []
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    if entry.name in _QUEUE_ROOT_ENTRIES:
                        continue
                    names.append(entry.name)
                    if len(names) == limit:
                        break
        except OSError:
            return []  # an ordinary queue directory is not retirement authority
        return names

    def _retire_pending(self, message_id: str) -> bool:
        if any(self._present(directory / f"{message_id}.json")
               for directory in self._retire_directories()):
            return True
        legacy = self._legacy_retire_directory()
        return legacy is not None and self._present(legacy / f"{message_id}.json")

    def _retire_path(self, message_id: str) -> Path:
        first, second, conflict = (directory / f"{message_id}.json"
                                   for directory in self._retire_directories())
        existing = [path for path in (first, second) if self._present(path)]
        if len(existing) > 1 or self._present(conflict):
            raise Denied("Conflicting retirement intents")
        if existing:
            return existing[0]
        legacy = self._legacy_retire_directory()
        legacy_path = legacy / f"{message_id}.json" if legacy is not None else None
        if (legacy_path is not None and self._present(legacy_path)
                and self._read_retire_intent(legacy_path) is not None):
            return legacy_path
        # Unknown files at the former location are not overwritten; new
        # arrivals never enter the former queue-name collision.
        return first if self._retire_phase() else second

    def _write_retire_intent(self, message_id: str, queue: str, seq: int,
                             id_generated: bool, refs: list, *, pruned: bool, replaces: str | None) -> dict:
        """Record refs and the generated-id fact before any body unlink."""
        _id(message_id, "message id")
        if queue not in self.queues or type(seq) is not int or not 1 <= seq <= INTEGER_LIMIT:
            raise Denied("Corrupt queue message")
        if type(id_generated) is not bool or type(pruned) is not bool:
            raise Denied("Corrupt retirement intent")
        if (not isinstance(refs, list) or len(refs) > MAX_REFS
                or any(not isinstance(ref, str) or not _ID.fullmatch(ref) for ref in refs)):
            raise Denied("Corrupt message refs")
        path = self._retire_path(message_id)
        value = {"id": message_id, "queue": queue, "seq": seq, "id_generated": id_generated,
                 "refs": refs, "pruned": pruned, **({"replaces": replaces} if replaces is not None else {})}
        if not self._present(path):
            self._write_once(path, value)
        else:
            stored = self._read_retire_intent(path)
            if stored != value:
                if stored is None:
                    raise Denied("Corrupt retirement intent")
                legacy = "pruned" not in stored and {**stored, "pruned": pruned} == value
                # A committed explicit remove supersedes an interrupted prune
                # of the same live body, converting its pointer to a tombstone.
                explicit = (not pruned and stored.get("pruned", True)
                            and {**stored, "pruned": False, "id_generated": False} == value
                            and self._present(self._body_path(queue, seq))
                            and (self._removed(queue, seq) or {}).get("id") == message_id)
                if not (legacy or explicit):
                    raise Denied("Conflicting retirement intent")
                atomic_write(path, canonical(value))
            # A previous pass can stop after publishing or moving the intent.
            for bucket in _RETIRE_BUCKETS:
                directory = path.parent.parent / bucket
                if directory.exists():
                    sync_dir(directory)
            sync_dir(path.parent.parent)
        return value

    def _read_retire_intent(self, path: Path, *, allow_undeclared: bool = False) -> dict | None:
        """Validate one intent; undeclared targets are parsed only for preservation."""
        if path.suffix != ".json" or not _ID.fullmatch(path.stem):
            return None
        try:
            raw = safe_read(self.root, path.relative_to(self.root).as_posix(), MAX_MESSAGE_BYTES)
            stored = loads_finite(raw, object_pairs_hook=_unique_retention_keys)
        except (Denied, LimitExceeded, ValueError, RecursionError):
            return None
        if (not isinstance(stored, Mapping)
                or set(stored) not in (_RETIRE_KEYS, _RETIRE_KEYS - {"replaces"},
                                       _RETIRE_KEYS - {"replaces", "pruned"}, _LEGACY_RETIRE_KEYS)
                or ("replaces" in stored and stored["replaces"] is not None
                    and (not isinstance(stored["replaces"], str) or not _ID.fullmatch(stored["replaces"])))
                or stored["id"] != path.stem or not isinstance(stored["queue"], str)
                or not NAME.fullmatch(stored["queue"])
                or (not allow_undeclared and stored["queue"] not in self.queues)
                or type(stored["seq"]) is not int or not 1 <= stored["seq"] <= INTEGER_LIMIT
                or type(stored["id_generated"]) is not bool
                or type(stored.get("pruned", False)) is not bool):
            return None
        refs = stored.get("refs", [])
        if (not isinstance(refs, list) or len(refs) > MAX_REFS
                or any(not isinstance(ref, str) or not _ID.fullmatch(ref)
                       for ref in refs)):
            return None
        if stored.get("replaces") is None:
            stored.pop("replaces", None)
        return {**stored, "refs": refs}

    @staticmethod
    def _matches_retire_intent(pointer: Mapping, intent: Mapping) -> bool:
        """Whether a pointer still names the same slot and id kind."""
        return ((pointer["queue"], pointer["seq"]) == (intent["queue"], intent["seq"])
                and (pointer.get("id_generated") is True) == intent["id_generated"])

    def _retire_pointer(self, intent: Mapping, path: Path) -> None:
        """Reconcile identity retention after retiring a message."""
        message_id = intent["id"]
        try:
            pointer = self._id_pointer(message_id)
        except Denied:
            return
        if pointer is not None:
            if not self._matches_retire_intent(pointer, intent):
                return
            if not intent.get("pruned", False):
                refs = []
                for ref in self._refs(intent.get("refs", [])):
                    target = self._id_pointer(ref)
                    if target is not None:
                        refs.append([ref, target["queue"], target["seq"]])
                if refs:
                    retained = pointer.get("retained_refs")
                    if retained is not None and retained != refs:
                        raise Denied("Conflicting message id retention references")
                    if retained is None:
                        pointer = {**pointer, "retained_refs": refs}
                        directory = ("ids" if self._pointer_at("ids", message_id) is not None
                                     else "ids-legacy")
                        atomic_write(self.root / self._relative(directory, message_id + ".json"),
                                     canonical(pointer))
            if (intent["id_generated"] and not (self.root / self._relative("ids-legacy")).exists()
                    and not self._refs_to(message_id) and not self._replacement_holds(message_id)
                    and not pointer.get("retained_refs")):
                self._unlink_synced(self.root / self._relative("ids", message_id + ".json"))
            elif ("legacy_at" in pointer or 0 < self._last_operation(pointer)
                  <= self._operation_state(intent["queue"])["floor"]):
                self._queue_tombstone(intent["queue"], intent["seq"], message_id)
        self._unlink_synced(path)

    def _replay_retirement(self, path: Path) -> None:
        if path.name.startswith(ATOMIC_WRITE_TEMP_PREFIX):
            entry = path.lstat()
            if stat.S_ISREG(entry.st_mode) and entry.st_nlink == 1:
                self._unlink_synced(path)
            return
        if (intent := self._read_retire_intent(path)) is None:
            return
        queue, seq, message_id = intent["queue"], intent["seq"], intent["id"]
        bodies = self._body_path(queue, seq).parent
        self._retire_directory(bodies.parent)
        bodies_exist = self._retire_directory(bodies)
        message = self._message(queue, seq)
        for directory in ("ids", "ids-legacy"):
            self._retire_directory(self.root / self._relative(directory))
        pointer = self._id_pointer(message_id)
        if pointer is not None and not self._matches_retire_intent(pointer, intent):
            return  # a changed pointer licenses nothing
        pruned = intent.get("pruned", False)
        if message is not None:
            if pruned and message.get("id") == message_id and self._pruned(queue, seq):
                # An unfinished prune can be rolled back, never completed
                # against a live body. Normal retention decides anew.
                self._clear_pruned(queue, seq)
                self._unlink_synced(path)
            return
        if bodies_exist:
            sync_dir(bodies)
        if pruned:
            state = self._retention(queue)
            if seq > self._stored_head(queue):
                return
            if seq <= state.seq or self._removed(queue, seq) is not None:
                self._clear_pruned(queue, seq)
            elif not self._removed_record_present(queue, seq):
                self._record_pruned(queue, seq)
            else:
                return
        self._finish_retirement(intent)

    def _reconcile_retirements(self, limit: int | None = None) -> int:
        """Drain bounded active buckets and migrate only valid legacy intents."""
        if limit is None:
            budget = MAX_RETIRE_RECONCILE
        elif type(limit) is not int or limit < 0:
            raise Denied("Invalid retirement scan budget")
        else:
            budget = min(MAX_RETIRE_RECONCILE, limit)
        if not budget:
            return 0
        legacy_budget = min(budget, max(1, budget // 8))
        legacy_names = self._legacy_retire_entries(legacy_budget)
        active_budget = budget - len(legacy_names)
        first, second, conflicts = self._retire_directories()
        marker = first.parent / "retire-phase.bin"
        phase = self._retire_phase()
        active, deferred = (second, first) if phase else (first, second)
        names = []
        if active_budget:
            names = self._batch(active, active_budget)
            if not names:
                active, deferred = deferred, active
                names = self._batch(active, active_budget)
                if not names:
                    if phase:
                        self._unlink_synced(marker)
                        phase = False
                else:
                    # A previous pass may have stopped after rename but before sync.
                    phase = 1 - phase
                    for directory in (active, deferred):
                        if directory.exists():
                            sync_dir(directory)
                    if phase:
                        fd = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                        try:
                            os.fsync(fd)
                        finally:
                            os.close(fd)
                        sync_dir(marker.parent)
                    else:
                        self._unlink_synced(marker)

        def rotate(path: Path, destination: Path) -> None:
            """Move one unresolved entry without replacing any stored evidence."""
            conflict_path = conflicts / path.name

            def evidence_copy() -> Path:
                token = secrets.token_hex(16)
                if path.suffix == ".json" and _ID.fullmatch(path.stem):
                    return conflicts / (path.stem + ".evidence-" + token + ".json")
                return conflicts / ("legacy-evidence-" + token) / path.name

            if self._present(destination):
                if not self._present(conflict_path):
                    destination = conflict_path
                else:
                    destination = evidence_copy()
            mkdir(destination.parent)
            sync_dir(destination.parent.parent)
            try:
                rename_exclusive(path, destination)
            except FileExistsError:
                # Another durable copy appeared after the presence check.
                # Preserve this copy under a fresh name instead of replacing
                # either one or pinning the bounded scan head.
                if not self._present(conflict_path):
                    destination = conflict_path
                else:
                    destination = evidence_copy()
                rename_exclusive(path, destination)
            sync_dir(destination.parent)
            sync_dir(path.parent)

        legacy_directory = self._legacy_retire_directory()
        for name in legacy_names:
            if legacy_directory is None:
                break
            path = legacy_directory / name
            if not self._present(path):
                continue
            intent = self._read_retire_intent(path, allow_undeclared=True)
            if intent is None:
                # Unknown entries cannot authorize cleanup. Preserve them
                # unchanged outside the legacy scan so later intents progress.
                rotate(path, conflicts / name)
                continue
            if any(self._present(directory / name) for directory in (first, second, conflicts)):
                rotate(path, conflicts / name)
                continue
            if intent["queue"] not in self.queues:
                # Preserve a valid intent whose queue is not currently
                # configured without granting it cleanup authority.
                rotate(path, (first if phase else second) / name)
                continue
            try:
                self._replay_retirement(path)
            except (Denied, LimitExceeded, ValueError, RecursionError):
                pass  # unsafe state licenses no further cleanup
            if self._present(path):
                # The old path may be the root of a declared queue. Move only
                # the validated intent into the reserved work namespace.
                rotate(path, (first if phase else second) / name)

        for name in names:
            path, other, conflict = (directory / name for directory in (active, deferred, conflicts))
            staging = name.startswith(ATOMIC_WRITE_TEMP_PREFIX)
            if not staging and (self._present(other) or self._present(conflict)):
                # Conflicting copies cannot license cleanup. Preserve each
                # unresolved copy outside both scan buckets so they never
                # starve independent intents; the canonical conflict path
                # keeps the ID reserved for point lookups and future writes.
                rotate(path, conflict)
                continue
            try:
                self._replay_retirement(path)
            except (Denied, LimitExceeded, ValueError, RecursionError):
                pass  # unsafe state licenses no further cleanup
            if not self._present(path):
                continue
            rotate(path, other)
        return len(legacy_names) + len(names)

    def _clear_pruned(self, queue: str, seq: int) -> None:
        if self._pruned(queue, seq):
            if seq > self._retention(queue).seq:
                self._bump_query_generation(queue)
            self._write_retention(queue, self._retention(queue))
            self._forget_pruned(queue, seq, seq)
        else:
            # Replay can find the marker absent after an unsynced unlink.
            directory = self.root / self._relative(queue, "pruned")
            if directory.exists():
                sync_dir(directory)

    def _finish_retirement(self, intent: Mapping, *, stamp: dt.datetime | None = None) -> None:
        path = self._retire_path(intent["id"])
        queue, seq = intent["queue"], intent["seq"]
        if intent.get("pruned", False):
            self._expire_query_keys(queue, seq, seq)
        self._remove_delivery(queue, seq)
        self._remove_prompt_notices(queue, seq)
        self._remove_skip(queue, seq)
        by = self._replaced_by(queue, seq)
        if by is not None:
            self._unlink_replacement(by, "previous", intent)
            self._unlink_synced(self._replaced_path(queue, seq))
        if intent.get("replaces") is not None:
            self._unlink_replacement(intent["replaces"], "next", intent)
        targets = self.queues[queue].expire_with_ref_targets if intent.get("pruned", False) else ()
        for ref in intent["refs"]:
            self._remove_ref(ref, intent["id"])
            if not targets:
                continue
            # Run even if the ref was gone on entry (interrupted cleanup),
            # before retiring the source intent that makes this replayable.
            pointer = self._id_pointer(ref)
            if pointer is None:
                # Replay can see a target id unlink whose directory sync failed.
                ids = self.root / self._relative("ids")
                if ids.exists():
                    sync_dir(ids)
            elif (target := pointer["queue"]) in targets and not self._is_migration_pending():
                self._retire_tombstone(target, pointer["seq"], ref, self._operation_state(target),
                                       stamp or _instant(clock(), "now"),
                                       dt.timedelta(days=self.queues[target].operation_retain_days),
                                       dequeue=True)
        self._retire_pointer(intent, path)

    def _remove_message(self, queue: str, seq: int, message: Mapping, *,
                        pruned: bool = True, stamp: dt.datetime | None = None) -> None:
        """Record exact evidence before unlink and keep dependent cleanup replayable."""
        if seq > self._retention(queue).seq and self._present(self._body_path(queue, seq)):
            # Bump before the retire intent and body/marker mutations so a
            # crash can only leave a spurious advance, never a hidden change.
            # Below-prefix bodies are invisible to sequence scans and skip it.
            self._bump_query_generation(queue)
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
        replaces = message.get("replaces")
        if replaces is not None:
            _id(replaces, "replaced message id")
        intent = self._write_retire_intent(message_id, queue, seq, generated, refs,
                                           pruned=pruned, replaces=replaces)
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
        declaration = self.queues.get(queue)
        citing = declaration and declaration.publication_refs
        before = self._citation_stamp(declaration, self._stored_head(queue)) if citing else None
        self._unlink_synced(self._body_path(queue, seq))
        if citing or self._present(self.root / self._relative(queue, "citations.sqlite3")):
            self._update_citations(declaration, message, before, append=False)
        if covered:
            # Count retention can leave a referenced body below the prefix.
            self._clear_pruned(queue, seq)
        self._finish_retirement(intent, stamp=stamp)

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
        self._unlink_synced(path)
        try:
            path.parent.rmdir()
        except FileNotFoundError:
            pass
        except OSError as exc:
            if exc.errno != errno.ENOTEMPTY:
                raise
        else:
            sync_dir(path.parent.parent)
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

    def _retain_last(self, queue: str, declaration: Queue, allowance: int | None = None) -> None:
        """Keep the newest count; refs to older bodies keep them id-addressable."""
        head = self._stored_head(queue)
        state, budget = self._prepare_retention(queue, head, allowance)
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

    def _retain(self, queue: str, declaration: Queue, stamp: dt.datetime,
                allowance: int | None = None) -> None:
        """Revisit a pinned prefix and scan new work, never using scan progress as proof."""
        head = self._stored_head(queue)
        state, budget = self._prepare_retention(queue, head, allowance)
        # Zero disables age-based pruning; preparation still completes pending recovery.
        if declaration.retain_days == 0 or not budget:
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
            if declaration.expire_unread:
                return "ready"
            if any(reader == "role:*" for reader in declaration.read):
                return "unknown"
            if (self._replaced_by(queue, seq) is None
                    and any(self._awaits(message, reader, declaration.pending_ack(reader))
                            for reader in declaration.read)):
                return "undelivered"
            return "ready"

        def held(message: dict) -> bool:
            if self._refs_to(message["id"]):
                return True
            if not declaration.expire_with_ref_targets:
                return False
            releasing = (message["id"], queue, message["seq"])
            migration_pending = None
            for ref in self._refs(message.get("refs", [])):
                pointer = self._id_pointer(ref)
                if pointer is not None and pointer["queue"] not in declaration.expire_with_ref_targets:
                    continue
                # Do not release a proof while identity migration makes the
                # target's current tombstone state uncertain.
                if migration_pending is None:
                    migration_pending = self._is_migration_pending()
                if migration_pending:
                    return True
                if pointer is None:
                    continue
                target = pointer["queue"]
                age = dt.timedelta(days=self.queues[target].operation_retain_days)
                if not self._tombstone_eligible(ref, pointer, self._operation_state(target),
                                                stamp, age, releasing=releasing):
                    return True
            return False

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
            if held(message):
                prefix_examined = seq
                break
            deletable.append({key: message[key] for key in
                              ("queue", "seq", "id", "refs", "replaces") if key in message})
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
                if status == "ready" and not held(message):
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
                if held(message):
                    tail_blocked = True
                    tail_examined = seq
                    continue
                deletable.append({key: message[key] for key in
                                  ("queue", "seq", "id", "refs", "replaces") if key in message})
                if not tail_blocked:
                    new_prefix = seq
                tail_examined = seq

        for message in deletable:
            self._remove_message(queue, message["seq"], message, stamp=stamp)

        final_sweep = max(sweep_cursor, new_prefix + 1)
        if final_sweep > tail_examined:
            final_sweep = new_prefix + 1
        if (new_prefix, tail_examined, final_sweep) != (prefix, scanned, sweep):
            self._finish_retention(queue, new_prefix, tail_examined, final_sweep)
