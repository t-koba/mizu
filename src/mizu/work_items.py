"""Append-audited work-item store with bounded history reads; no scheduling.

Seeds are immutable creation records in the durable ``work_history`` queue
(ordinal 1): a ``direct`` record created by a role (its ID is bound to the
actor and idempotency key), or an ``imported`` record written by host
tooling. Each successful CAS appends one message to ``work_history``
under records.lock, after replaying and validating the
item's whole chain. Reads follow an item's own chain, so their cost is
proportional to that item's history; pages share a derived view of the
current entries (:mod:`mizu_development.work_current_view`). Full-chain
validation runs at write time and in :meth:`WorkItems.audit`. Hold ages and
wait liveness are computed from current records on every read. An item's
origin is an opaque reference and is never interpreted. Retrying a committed
CAS requires a re-read. Same-status events require a scope/reference change,
held-open release, or delivery binding; only
a proven forward dropped-to-done correction or explicit audited completion
reopening may follow a terminal event.
"""
from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import hashlib
import json
import stat
from pathlib import Path

from mizu_development import (completion, creation, history_fields,
                              lifecycle, notices, waits, work_notices, work_rows)
from mizu_development.wait_resolutions import MAX_RESOLUTION_BYTES, reduce_message
from .smoke_refs import record_lock, validate_refs, require_pairs
from . import lock_diagnostics
from .config import PublicationEvidence
from .errors import Denied, LimitExceeded
from .fs import (PREVIEW_BYTES, canonical, digest, lock,
                 can_reuse_lock, reuse_owned_locks, shared_lock)
from .kernel import Queue, QueueField, QueueStore
from .kernel.queues import MAX_MESSAGE_BYTES

MAX_REVISIONS = 256  # Includes the immutable seed at revision 1.
MAX_EVENT_BYTES = PREVIEW_BYTES + MAX_RESOLUTION_BYTES
MAX_PROJECTION_BYTES = MAX_EVENT_BYTES + 256
open_placeholders = ",".join("?" * len(lifecycle.OPEN_STATUSES))

HISTORY_QUEUE = "work_history"
HISTORY_DOMAIN = "work-history-v1"
HISTORY_RETIREMENT_ORDINAL = 257
_HISTORY_DECL = Queue(HISTORY_QUEUE, ("host",), ("host",), retain_days=0, replace=(), fields={
    "item": QueueField("item", "string", required=True, max=35),
    "ordinal": QueueField("ordinal", "integer", required=True, min=1, max=HISTORY_RETIREMENT_ORDINAL),
    "record": QueueField("record", "string", required=True, max=MAX_EVENT_BYTES)})
_HISTORY_MAX_DECL = dataclasses.replace(
    _HISTORY_DECL, fields={**_HISTORY_DECL.fields, **history_fields.SUPPORTED})


def history_id(item_id: str, ordinal: int) -> str:
    """Deterministic domain-separated queue id for one item and ordinal."""
    if not isinstance(item_id, str) or creation.ITEM_ID.fullmatch(item_id) is None:
        raise Denied("Invalid work-item ID")
    if type(ordinal) is not int or not 1 <= ordinal <= HISTORY_RETIREMENT_ORDINAL:
        raise Denied("Invalid work-item history ordinal")
    return digest(canonical([HISTORY_DOMAIN, item_id, ordinal]))[:32]


def _history_decl(queues):
    """Only this immutable host log may back the work-item index."""
    decl = queues.get(HISTORY_QUEUE)
    if decl is None:
        raise Denied("Work history queue is not declared")
    fields = dict(_HISTORY_DECL.fields)
    if isinstance(decl, Queue):
        fields.update((k, v) for k, v in history_fields.SUPPORTED.items() if k in decl.fields)
    if decl != dataclasses.replace(_HISTORY_DECL, fields=fields):
        raise Denied("Queue work_history requires immutable host-only history and the exact history schema")
    return decl


@contextlib.contextmanager
def _queue_read_stable(root: Path, *, blocking=True):
    """Hold the queue lock shared across one read-only history view.

    Writers hold the same file exclusively for the whole append/recover
    window, so head, id pointers, bodies, refs and the tail guard stay a
    single committed state. Read-only: never creates lock files and never
    runs queue recovery; a missing lock file means no writer ever locked.
    Crashed intents still fail closed via the queue boundary checks.
    Lock order stays records -> queues: locked writers already serialize on
    records, so this shared scope never waits behind a writer's own append.
    """
    path = root / "locks" / "queues.lock"
    # Replaying an object proof may follow another chain inside the writer.
    if not can_reuse_lock(path) and _present(path):
        with shared_lock(path, create=False, blocking=blocking):
            yield
    else:
        yield


def _check_source(root, queues):
    if HISTORY_QUEUE in queues or _present(root / "queues" / HISTORY_QUEUE):
        _history_decl(queues)
    elif _present(root / "queues/intent.json"):
        # The first durable append intent may precede its queue directory.
        intent = QueueStore(root, queues)._retention_json(
            "queues/intent.json", "Corrupt queue operation intent", MAX_MESSAGE_BYTES)
        if intent and (not isinstance(intent.get("message"), dict)
                       or intent["message"].get("queue") == HISTORY_QUEUE):
            raise Denied("Undeclared or malformed pending queue operation")


def _predecessors(item_id, ordinal):
    if ordinal == 1:
        return []
    previous = MAX_REVISIONS if ordinal == HISTORY_RETIREMENT_ORDINAL else ordinal - 1
    return [history_id(item_id, previous)]


def _pointer(store, hid):
    pointer = store._id_pointer(hid)
    if pointer is None:
        return None
    if HISTORY_QUEUE not in store.queues or pointer["queue"] != HISTORY_QUEUE or "removal" in pointer:
        raise Denied("Unsafe work-item history pointer")
    return pointer["seq"]


def _link(store, message, hid, seq):
    body = store._body(store.queues[HISTORY_QUEUE], message["body"])
    item, ordinal = body.get("item"), body.get("ordinal")
    if (history_id(item, ordinal) != hid or message["id"] != hid or message["seq"] != seq
            or message["author"] != "host" or message.get("replaces") or message.get("deliver_at")
            or message["refs"] != _predecessors(item, ordinal)
            or any(value is None for value in body.values())):
        raise Denied("Broken work-item history link")
    return body


def _record(store, item_id, ordinal):
    hid = history_id(item_id, ordinal)
    seq = _pointer(store, hid)
    if seq is None:
        return None
    body = _link(store, store._retained_row(HISTORY_QUEUE, seq), hid, seq)
    if body["item"] != item_id or body["ordinal"] != ordinal:
        raise Denied("Invalid work-item history record")
    return _decode_history(body)


def _decode_history(body):
    raw = body["record"]
    try:
        stripped = json.loads(raw, parse_constant=_reject_json_constant)
        encoded = canonical(stripped)
    except (ValueError, RecursionError) as exc:
        raise Denied("Malformed work-item history record") from exc
    if not isinstance(stripped, dict) or len(encoded) > MAX_EVENT_BYTES or encoded.decode() != raw:
        raise Denied("Invalid or noncanonical work-item history record")
    record = history_fields.join(stripped, body)
    size = len(encoded) if record is stripped else len(canonical(record))
    if size > _event_bound(record):
        raise Denied("Work-item event exceeds byte bound")
    return record


def _event_bound(record):
    return MAX_EVENT_BYTES if "wait_resolution" in record else min(PREVIEW_BYTES, MAX_EVENT_BYTES)


def _history_get(root, queues, item_id, ordinal, prior):
    _check_source(root, queues)
    store = QueueStore(root, queues)
    record = _record(store, item_id, ordinal)
    if record is None:
        store._check_history_intent(HISTORY_QUEUE)
        for previous in _predecessors(item_id, ordinal):
            store._check_expected_tail(HISTORY_QUEUE, previous)
    elif ordinal not in (1, HISTORY_RETIREMENT_ORDINAL):
        def predecessor():
            return prior if prior is not None else _record(store, item_id, ordinal - 1)
        expanded = reduce_message(record, predecessor, item_id, ordinal)
        if expanded is not record and len(canonical(expanded)) > _event_bound(expanded):
            raise Denied("Expanded work-item event exceeds byte bound")
        return expanded
    return record


def history_inventory(root, queues, *, name_limit=None) -> dict:
    """Validate physical coverage and links, leaving record replay to the caller.

    Each item maps its validated ordinals to the message sequence holding them.
    """
    _check_source(root, queues)
    if HISTORY_QUEUE not in queues:
        return {}
    return _queue_inventory(QueueStore(root, queues), name_limit=name_limit)


def _queue_inventory(store, *, name_limit=None):
    head, prefix = store._history(HISTORY_QUEUE) or (0, 0)
    if prefix:
        raise Denied("Work history cannot be pruned")
    if name_limit is not None and head > name_limit:
        raise LimitExceeded("Work-item history scan exceeded its name bound")
    names = None if name_limit is None else iter(range(name_limit))
    found = {}
    count = 0
    for message in store._retained_rows(HISTORY_QUEUE, head, prefix, names=names):
        hid = message["id"]
        body = _link(store, message, hid, _pointer(store, hid))
        found.setdefault(body["item"], {})[body["ordinal"]] = message["seq"]
        count += 1
    if count != head:
        raise Denied("Unexplained work-item history gap")
    for item, slots in found.items():
        previous = 0
        ordinals = sorted(slots)
        for index, ordinal in enumerate(ordinals, 1):
            expected = HISTORY_RETIREMENT_ORDINAL if index == MAX_REVISIONS + 1 else index
            if index > MAX_REVISIONS + 1 or ordinal != expected or slots[ordinal] <= previous:
                raise Denied("Gapped or unordered work-item history")
            previous = slots[ordinal]
    return found


_HISTORY_UNSET = object()


def _reject_json_constant(value: str):
    raise ValueError(f"Invalid JSON constant: {value}")


def _timestamp(value) -> bool:
    try:
        return isinstance(value, str) and dt.datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def _directory(path) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        raise Denied("Unsafe record directory")
    return True


def _present(path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


class WorkItems:
    def __init__(self, root: Path, snapshots, *, vcs=None, queues=None, record_kinds=None,
                 effective_verification_projection=None, writer_roles_lookup=None,
                 wait_settings=dict,
                 ci_wait_settings=None, ci_request_settings=None, ci_request_roles=None, roles=None,
                 publication_evidence: PublicationEvidence | None = None,
                 completion_evidence: completion.CompletionEvidence | None = None):
        self.root, self.snapshots = root, snapshots
        self.writer_roles_lookup = writer_roles_lookup
        self.wait_settings = wait_settings
        self.ci_wait_settings = ci_wait_settings
        self.ci_request_settings = ci_request_settings
        self.ci_request_roles = ci_request_roles
        self.vcs = vcs or {}
        self.queues = queues or {}
        self.roles = roles if roles is not None else {}
        #: Declared publisher record kinds (publication results of CI waits).
        self.record_kinds = record_kinds or {}
        self.publication_evidence = (publication_evidence if publication_evidence is not None
                                     else PublicationEvidence())
        self.completion_evidence = (completion_evidence if completion_evidence is not None
                                    else completion.CompletionEvidence())
        self.effective_verification_projection = effective_verification_projection

    def check_source(self):
        _check_source(self.root, self.queues)

    def history_fields(self):
        decl = self.queues.get(HISTORY_QUEUE, _HISTORY_DECL)
        return sorted(decl.fields.keys() - _HISTORY_DECL.fields.keys())

    def _recover_history(self) -> None:
        self.check_source()
        if _present(self.root / "queues/intent.json"):
            with QueueStore(self.root, self.queues)._locked():
                pass

    def _history_record(self, item_id: str, ordinal: int, prior=None):
        return _history_get(self.root, self.queues, item_id, ordinal, prior)

    def _append_history(self, item_id: str, ordinal: int, record: dict) -> None:
        self.check_source()
        decl = _history_decl(self.queues)
        hid = history_id(item_id, ordinal)
        encoded = canonical(record)
        if len(encoded) > _event_bound(record):
            raise LimitExceeded("Work-item event exceeds byte bound")
        stripped, values = history_fields.split(record, decl.fields)
        # Removing members can only shrink canonical JSON.
        raw = canonical(stripped) if values else encoded
        body = {"item": item_id, "ordinal": ordinal, "record": raw.decode(), **values}
        store = QueueStore(self.root, self.queues)
        refs = _predecessors(item_id, ordinal)
        guard = {}
        if refs:
            seq = _pointer(store, refs[0])
            if seq is None:
                raise Denied("Missing work-item history predecessor")
            prev = store._retained_row(HISTORY_QUEUE, seq)
            _link(store, prev, refs[0], seq)
            guard = {"_expected_ref": (HISTORY_QUEUE, digest(canonical(prev["body"])),
                                       digest(canonical(prev["refs"]))),
                     "_expected_tail": (HISTORY_QUEUE, refs[0])}
        store.append(HISTORY_QUEUE, body, actor="host", refs=refs, id=hid, **guard)

    def _creation_record(self, item_id: str) -> dict | None:
        record = self._history_record(item_id, 1)
        if record is None:
            if self._history_revisions(item_id) is not None:
                raise Denied("Missing work-item history seed")
            return None
        return creation.validate_record(item_id, record)

    def _validate_seed_replay(self, seed: dict) -> None:
        item_id = seed["id"]
        for index, record in enumerate(self._iter_chain(item_id)):
            if index == 0 and record != seed:
                raise Denied("Conflicting work-item seed replay")

    def create(self, *, idempotency_key, title, actor, origin=None,
               description=creation.DESCRIPTION_UNSET, scope=creation.SCOPE_UNSET,
               smoke_refs=None, source_refs=None, base=None) -> dict:
        item_id = creation.create_id(actor, idempotency_key)
        creation.validate_origin(origin)
        with lock_diagnostics.operation("write"), record_lock(self.root):
            commit = self.committing([item_id])
            existing = self._creation_record(item_id)
            if existing is not None or base is None:
                record = creation.direct(item_id, existing, actor=actor, idempotency_key=idempotency_key,
                                         title=title, origin=origin, description=description,
                                         scope=scope, smoke_refs=smoke_refs, source_refs=source_refs)
            else:
                record = self._requested_seed(base, item_id, actor=actor,
                                              idempotency_key=idempotency_key, title=title,
                                              origin=origin, description=description, scope=scope,
                                              smoke_refs=smoke_refs, source_refs=source_refs)
            if existing is not None:
                self._validate_seed_replay(record["work_item"])
                return {"record": record, "created": False}
            if smoke_refs is not None:
                require_pairs(self.root, smoke_refs)
            with commit:
                self._append_history(item_id, 1, record)
            return {"record": record, "created": True}

    def _requested_seed(self, record, item_id, *, actor, idempotency_key, title, origin,
                        description, scope, smoke_refs, source_refs) -> dict:
        """Accept a writer's creation record only if it is exactly the requested seed."""
        record = creation.validate_record(item_id, record)
        seed = record["work_item"]
        expected = creation.make_seed(
            item_id, title, origin, seed["created_at"], description=description,
            scope=scope, smoke_refs=smoke_refs, source_refs=source_refs)
        if record != {"kind": "direct", "actor": actor,
                      "idempotency_key": idempotency_key, "work_item": expected}:
            raise Denied("Work writer returned a mismatched creation record")
        return record

    def _iter_items(self, *, recover: bool = False, name_limit: int | None = None):
        if recover:
            self._recover_history()
        inventory = history_inventory(self.root, self.queues, name_limit=name_limit)
        for item_id in sorted(inventory):
            creation = self._creation_record(item_id)
            if creation is None:
                raise Denied(f"Work-item history has no immutable seed for {item_id}")
            yield item_id, creation, set(inventory[item_id]) - {1, HISTORY_RETIREMENT_ORDINAL}

    def _seed(self, item_id: str) -> dict:
        if not isinstance(item_id, str) or creation.ITEM_ID.fullmatch(item_id) is None:
            raise Denied("Invalid work-item ID")
        record = self._creation_record(item_id)
        if record is None:
            raise Denied(f"Work item {item_id} has no immutable seed")
        return record["work_item"]

    def _history_revisions(self, item_id: str, *, recover: bool = False) -> set[int] | None:
        """Follow only this chain; a missing pointer must also be a proven tail."""
        if recover:
            return self._history_revisions_locked(item_id, recover=True)
        with _queue_read_stable(self.root):
            return self._history_revisions_locked(item_id, recover=False)


    def history_known(self, item_id: str) -> bool:
        """Whether any immutable history exists for this identity."""
        return self._history_revisions(item_id, recover=False) is not None

    def _history_revisions_locked(self, item_id: str, *, recover: bool = False) -> set[int] | None:
        """Follow only this chain; a missing pointer must also be a proven tail."""
        if recover:
            self._recover_history()
        else:
            self.check_source()
        store = QueueStore(self.root, self.queues)
        hid = history_id(item_id, 1)
        head, prefix = store._history(HISTORY_QUEUE) or (0, 0)
        seq = _pointer(store, hid)
        if seq is None:
            if store._refs_to(hid):
                raise Denied("Missing work-item history seed")
            return None
        revisions = set()
        if prefix or seq > head:
            raise Denied("Invalid work-item history boundary")
        for index in range(2, MAX_REVISIONS + 2):
            ordinal = index if index <= MAX_REVISIONS else HISTORY_RETIREMENT_ORDINAL
            successor = history_id(item_id, ordinal)
            following = _pointer(store, successor)
            if following is None:
                break
            if not seq < following <= head:
                raise Denied("Unordered work-item history")
            if ordinal != HISTORY_RETIREMENT_ORDINAL:
                revisions.add(ordinal)
            seq, hid = following, successor
        store._check_expected_tail(HISTORY_QUEUE, hid)
        return revisions

    def acceptance_receipt(self, receipt_id):
        from .acceptance import get
        return get(self.root, receipt_id)

    def _iter_chain(self, item_id: str, *, history_revisions=_HISTORY_UNSET, retirement=None,
                    verify_snapshots: bool = True, superseded_ci=None):
        if history_revisions is _HISTORY_UNSET:
            history_revisions = self._history_revisions(item_id)
        chain_hash = hashlib.sha256()
        for current in self._validated_revisions(item_id, history_revisions, verify_snapshots, superseded_ci):
            chain_hash.update(canonical(current) + b"\n")
            yield current
        chain_sha256 = chain_hash.hexdigest()
        terminal = self._history_record(item_id, HISTORY_RETIREMENT_ORDINAL)
        head = lifecycle.replay_retirement(current, terminal, chain_sha256)
        if retirement is not None:
            retirement.update(chain_sha256=chain_sha256, record=terminal, head=head)

    def _validated_revisions(self, item_id, history_revisions, verify_snapshots, superseded_ci):
        current = self._seed(item_id)
        yield current
        for ordinal in sorted(history_revisions or ()):
            record = self._history_record(item_id, ordinal, current)
            if record is None:
                raise Denied("Gapped work-item history")
            if "smoke_refs" in record:
                validate_refs(record["smoke_refs"])
            lifecycle.validate_transition(
                self, current, record, verify_snapshots=verify_snapshots,
                allow_missing_proof=True)
            if (superseded_ci is not None and current["status"] in lifecycle.HOLDING
                    and (current.get("wait") or {}).get("kind") == "ci"):
                superseded_ci.append({key: current[key] for key in
                                      ("id", "rev", "status", "holder", "updated_at", "wait")})
            current = record
            yield current

    def _get(self, item_id: str, *, history_revisions=_HISTORY_UNSET, verify_snapshots: bool = True,
             verify_current_delivery: bool = False) -> dict:
        return self._current_hold(item_id, history_revisions=history_revisions, verify_snapshots=verify_snapshots,
                                  verify_current_delivery=verify_current_delivery)[0]

    def _current_hold(self, item_id: str, *, history_revisions=_HISTORY_UNSET, verify_snapshots: bool = True,
                      verify_current_delivery: bool = False, blocked_waiter=None, superseded_ci=None) -> tuple:
        since = None
        current = None
        retirement = {}
        for current in self._iter_chain(item_id, history_revisions=history_revisions, retirement=retirement,
                                        verify_snapshots=verify_snapshots, superseded_ci=superseded_ci):
            if blocked_waiter is not None:
                if current["status"] == "open":
                    blocked_waiter.clear()
                elif current["status"] == "blocked":
                    blocked_waiter.clear()
                    blocked_waiter.update(current, blocked_since=waits.blocked_since(current))
            since = lifecycle.doing_start(since, current)
        terminal = retirement["record"]
        if (verify_current_delivery and not verify_snapshots and terminal is None
                and current["status"] in lifecycle.OPEN_STATUS_ORDER and current.get("delivery") is not None):
            completion.validate_page(self, current)
        return (retirement["head"],
                None if terminal else since, waits.blocked_since(current))

    def _ledger_row(self, item_id, revisions=_HISTORY_UNSET, *, strict=False) -> tuple:
        creation = self._creation_record(item_id)
        if creation is None:
            raise Denied(f"Work item {item_id} has no immutable seed")
        creator = creation.get("actor")
        item, since, blocked_since = self._current_hold(
            item_id, history_revisions=revisions, verify_snapshots=strict, verify_current_delivery=True)
        return self._index_row(item, creator, since, blocked_since)

    @staticmethod
    def _index_row(item, creator, since, blocked_since):
        origin = item["origin"]
        wait = item.get("wait")
        return (item["id"], item["rev"], item["status"], item["holder"],
                work_rows.timestamp_order(item["created_at"]), work_rows.timestamp_order(item["updated_at"]),
                origin if origin is None or isinstance(origin, str) else canonical(origin).decode(),
                creator, None if wait is None else wait["kind"], since, blocked_since,
                canonical(item).decode())

    def ledger_entries(self, *, recover: bool = False, skip=frozenset(), strict=False, errors=None):
        if recover:
            self._recover_history()
            yield from self._ledger_entries_stable(skip=skip, strict=strict, errors=errors)
        else:
            with _queue_read_stable(self.root):
                yield from self._ledger_entries_stable(skip=skip, strict=strict, errors=errors)

    def _ledger_entries_stable(self, *, skip=frozenset(), strict=False, errors=None):
        inventory = history_inventory(self.root, self.queues)
        for item_id in sorted(inventory):
            if item_id in skip:
                continue
            try:
                revisions = set(inventory[item_id]) - {1, HISTORY_RETIREMENT_ORDINAL}
                yield ("item", self._ledger_row(item_id, revisions, strict=strict))
            except (Denied, LimitExceeded) as exc:
                if errors is None:
                    raise
                errors.append((item_id, exc))

    def require_native_writer(self):
        # Selection belongs to retention. Even a broken marker excludes native writes.
        if _present(self.root / "smoke-ownership.json"):
            raise Denied("Smoke ownership marker prohibits native work-item writes")

    def committing(self, item_ids):
        self.require_native_writer()
        _history_decl(self.queues)
        self._recover_history()
        return self._commit_history(item_ids)

    @contextlib.contextmanager
    def _commit_history(self, item_ids):
        # Take queues before publishing the intent: otherwise private replays
        # can keep renewing shared locks while the append waits for exclusive.
        path = self.root / "locks" / "queues.lock"
        with lock(path), reuse_owned_locks((path,)):
            yield

    @staticmethod
    def _decode(raw, since=None, blocked_since=None):
        item = json.loads(raw)
        if blocked_since is not None:
            item["blocked_since"] = blocked_since
        return item, since

    def current(self, item_id: str) -> dict:
        """Current record of one item, without locks or writes."""
        return self._plain(item_id)

    def _plain(self, item_id: str) -> dict:
        """Current record of one item, replayed and validated from its history.

        The chain is replayed with the same transition validation the index
        rebuild applied, so a forged, malformed or snapshot-inconsistent
        record is refused instead of returned. Cost follows the item's own
        chain, never the number of other items.
        """
        return self._head_record(item_id, verify_snapshots=True)

    def _head_record(self, item_id: str, *, verify_snapshots: bool) -> dict:
        if not isinstance(item_id, str) or creation.ITEM_ID.fullmatch(item_id) is None:
            raise Denied("Invalid work-item ID")
        with _queue_read_stable(self.root):
            revisions = self._history_revisions_locked(item_id)
            return self._current_hold(item_id, history_revisions=revisions,
                                      verify_snapshots=verify_snapshots)[0]

    def history(self, item_id: str, *, retirement=None, verify_snapshots: bool = True):
        return self._iter_chain(item_id, retirement=retirement,
                                verify_snapshots=verify_snapshots)

    def validated_live_heads(self):
        """Yield validated nonterminal heads under queue lock.

        Physical coverage and links are validated once over the whole
        history, so an omission still fails closed. Only items whose stored
        head is still live replay their full validated chains.
        """
        path = self.root / "locks" / "queues.lock"
        if not can_reuse_lock(path):
            raise Denied("Work-item history scan requires the owned queue lock")
        inventory = history_inventory(self.root, self.queues)
        for item_id, slots in inventory.items():
            last = max(slots)
            if last == 1:
                if self._seed(item_id)["status"] not in lifecycle.OPEN_STATUS_ORDER:
                    continue
            else:
                if last == HISTORY_RETIREMENT_ORDINAL:
                    continue
                record = self._history_record(item_id, last)
                if record is None or record.get("status") not in lifecycle.OPEN_STATUS_ORDER:
                    continue
            revisions = set(slots) - {1, HISTORY_RETIREMENT_ORDINAL}
            head = self._current_hold(item_id, history_revisions=revisions,
                                      verify_snapshots=False)[0]
            if head["status"] in lifecycle.OPEN_STATUS_ORDER:
                yield head

    def get(self, item_id: str) -> dict:
        """Read one item's current record under records.lock.

        A crashed append left pending is recovered here, as the locked read
        always did, so the answer is the committed record rather than a
        refusal that no reader could ever end.
        """
        with lock(self.root / "locks" / "records.lock"):
            self._recover_history()
            return self._plain(item_id)


    def change_head(self) -> int:
        """Highest history sequence, for cheap unchanged polls."""
        _check_source(self.root, self.queues)
        if HISTORY_QUEUE not in self.queues:
            return 0
        with _queue_read_stable(self.root):
            head, prefix = QueueStore(self.root, self.queues)._history(HISTORY_QUEUE) or (0, 0)
        if prefix:
            raise Denied("Work history cannot be pruned")
        return head

    def change_positions(self) -> dict:
        """Latest change position of every item, for the change feed."""
        with _queue_read_stable(self.root):
            inventory = history_inventory(self.root, self.queues)
        return {item_id: max(slots.values()) for item_id, slots in inventory.items()}

    def _transition_ci_unreachable(self, item_id: str):
        """Gather one transition's CI hint from the target alone, outside any lock.

        ``None`` means the durable index could not be verified; an empty
        mapping means the target is not a held CI waiter. Otherwise the
        mapping holds one exact wait identity and its answer, where ``None``
        is a legitimate still-pending result from an adapter query.
        """
        from . import ci_waits
        bounded = (Denied, LimitExceeded, OSError, ValueError, TypeError, AttributeError)
        try:
            item = self._head_record(item_id, verify_snapshots=False)
        except bounded:
            return None
        wait = item.get("wait")
        if (item.get("status") not in lifecycle.HOLDING
                or not isinstance(wait, dict)
                or wait.get("kind") not in ("ci", "publication_ci")):
            return {}
        try:
            reason = ci_waits.unreachable(self, item)
        except (*bounded, KeyError):
            # An unanswered adapter keeps the wait pending; only an
            # unverifiable index may justify refusing a held CI waiter.
            reason = None
        return {waits.ci_wait_identity(item): reason}

    def append_successor(self, item_id: str, *, expected_rev, build, publication=False) -> dict:
        """Run one userland-built successor against the locked head and append it.

        The shipped development policy owns the record's meaning and its
        operation checks; this host write point re-reads the head under the
        record lock, enforces the exact revision CAS, replays the recorded
        contract, checks live pairs and liveness, and appends the immutable
        event with its publication.
        """
        return self._transition_cas(item_id, expected_rev, build, publication=publication)

    def _commit_transition(self, previous, record, commit, *, message):
        lifecycle.validate_transition(self, previous, record)
        if len(canonical(record)) > _event_bound(record):
            raise LimitExceeded("Work-item event exceeds byte bound")
        self._append_transition(previous, record, commit, record["rev"], message)

    def _append_transition(self, previous, record, commit, ordinal, message):
        notify = notices.eligible(previous) or notices.eligible(record)
        publication = work_notices.committing(self, previous, record) if notify else contextlib.nullcontext()
        with publication, commit:
            self._append_history(previous["id"], ordinal, message)

    def _transition_cas(self, item_id, expected_rev, build, *, publication, retirement=None):
        """Build against locked exact history, validate and append one successor."""
        from .ci_waits import retire_waiter
        if type(expected_rev) is not int or expected_rev < 1:
            raise Denied("Expected revision must be a positive integer")
        # Only the target peek may query CI. Locked liveness checks its identity.
        ci_unreachable = self._transition_ci_unreachable(item_id)
        guard = (lock(self.snapshots.root / "locks" / "publication.lock")
                 if publication else contextlib.nullcontext())
        with guard, record_lock(self.root):
            commit = self.committing([item_id])
            work_notices.recover_locked(self)
            superseded_ci = []
            replay = False
            if expected_rev == MAX_REVISIONS:
                if retirement is None:
                    raise Denied("Transition requires explicit retirement")
                request = retirement(expected_rev)
                state = {}
                for current in self._iter_chain(item_id, retirement=state, superseded_ci=superseded_ci):
                    pass
                message, record = lifecycle.retire(current, request, state)
                replay = state["record"] is not None
                if not replay:
                    require_pairs(self.root, current.get("smoke_refs", []))
                    self._append_transition(current, record, commit, HISTORY_RETIREMENT_ORDINAL, message)
            else:
                blocked_waiter = {}
                current, _, _ = self._current_hold(
                    item_id, blocked_waiter=blocked_waiter,
                    superseded_ci=superseded_ci)
                if current["rev"] != expected_rev:
                    for waiter in superseded_ci:
                        retire_waiter(self, waiter, replay=True)
                    raise Denied("Work item changed; re-read before transitioning")
                message = build(current)
                record = reduce_message(message, lambda: current, item_id, expected_rev + 1)
                lifecycle.check_blocked_liveness(self, current, blocked_waiter, ci_unreachable,
                                                 status=record["status"], reason=record["reason"])
                if record.get("smoke_refs") is not None:
                    require_pairs(self.root, record["smoke_refs"])
                if record["wait"] is not None:
                    require_pairs(self.root, record["wait"].get("smoke_refs", []))
                self._commit_transition(current, record, commit, message=message)
            retire_waiter(self, current, replay=replay)
            for waiter in superseded_ci:
                retire_waiter(self, waiter, replay=True)
            return record

    def transition(self, item_id: str, *, expected_rev, status, actor, reason=None,
                   wait=None, snapshot_id=None, scope=None, smoke_refs=None,
                   source_refs=None, evidence=None) -> dict:
        """Append one immutable CAS event; terminal metadata wakes subscribers.

        The event states the optional descriptive scope for the item at that revision: a
        supplied scope sets it from this revision on, an omitted one inherits
        the previous revision's scope. Actor is trusted
        caller attribution, not authorization. Done records the resolved
        deployment contract. Inline evidence, delivery and snapshot proof
        are independent requirements. A doing-to-doing snapshot_id binds
        delivery; done must match it when both delivery and proof are required.
        Binding, snapshot-only proof and published waits validate retained
        membership under publication.lock then the project record lock.
        Completion copies valid embedded proof or pins an independently
        retained acceptance receipt by immutable ID, never the live workspace.
        All validation precedes the exclusive atomic
        write. Stale CAS appends nothing but can replay CI delivery retirement;
        cancellation/process death releases the shared project lock. Manual
        transitions never carry wait-resolution proof; automatic reopening
        lives only in the shipped development wait policy.
        """
        build, publication, retirement = lifecycle.manual(
            self, item_id, status=status, actor=actor, reason=reason, wait=wait,
            snapshot_id=snapshot_id, scope=scope, smoke_refs=smoke_refs,
            source_refs=source_refs, evidence=evidence)

        return self._transition_cas(
            item_id, expected_rev, build, publication=publication,
            retirement=retirement)
