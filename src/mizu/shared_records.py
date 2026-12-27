"""Host-only immutable delivery records and exact per-role receipts.

Schema 1 has exactly schema/id/kind/created_at/writer/subject/payload. Names
are at most 256 ASCII characters: lowercase alphanumeric/underscore/hyphen
components separated by '.', '/' or ':' (at least two components; kinds may be single-component). Event times
are aware ISO timestamps, at most 64 characters; subject/payload are JSON
objects. Canonical envelopes are at most 1 MiB plus 4 KiB of framing, or a
smaller kind bound.
Roles use fs.identifier (1-63 characters). Receipt files are at most 2 KiB;
manifest/selection batches are at most 512 entries. Receipt schema is exactly
role/record_id/record_digest/acknowledged_at, with an aware acknowledgement time.
Tokens are SHA-256 of the canonical role/record_id/record_digest binding: they
are identity checks, not secrets or authorization independent of the manifest.

No kind is enabled by default. Trusted callers supply closed kind validators and
writer principals, freeze a manifest for the current unit, and pass only explicit
acknowledgement selections. This module grants no routing or source authority.

Canonical JSON (fs.canonical, including its final newline) is the evidence: reads
recompute its SHA-256; callers pin that digest in deliveries/retrieval. Files are
create-only, bounded, and never repaired. The source writer may retire an
exact record and its known recipient receipt only after releasing all delivery
references, serialized with publication and acknowledgement.
Canonical files are sharded by the record ID's first component under
``shared-records/<namespace>/``; long namespace components use a bounded digest
directory. This generic store has no index or timestamp cursor; source-specific
derived projections, when needed, are owned outside this module. Users are
check-wait deliveries and host publisher records (publication results); both are
work-item and publication mechanisms that later kernel stages replace.
Managed project directories must remain host-owned during writes, as required by
fs.atomic_write; safe_read additionally pins read paths on supported platforms.
A batch validates before writing, but an I/O failure may commit a prefix: replay
is safe, and callers must not interpret a failed call as a complete batch.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import stat
from contextlib import closing
from dataclasses import asdict, dataclass
from itertools import islice
from pathlib import Path
from typing import Callable, Mapping

from .errors import Denied, LimitExceeded
from .fs import (ATOMIC_WRITE_TEMP_PREFIX, DIGEST, MAX_FRAME, MAX_JSON_DEPTH, READ_PAGE_CHARS,
                 atomic_write, canonical, digest, identifier, loads_finite, lock, now,
                 safe_read, sync_dir)

RECORD_BYTES = 1024 * 1024 + 4096
RECEIPT_BYTES = 2048
MANIFEST_ROWS = 512
RECORD_NAME_MAX_CHARS = 256
_NAME = re.compile(r"[a-z0-9][a-z0-9_-]*(?:[./:][a-z0-9][a-z0-9_-]*)+\Z")
_ENVELOPE = {"schema", "id", "kind", "created_at", "writer", "subject", "payload"}
_BINDING = {"role", "record_id", "record_digest", "ack_token"}


def _name(value: str, *, kind: bool = False) -> str:
    if (not isinstance(value, str) or len(value) > RECORD_NAME_MAX_CHARS
            or not _NAME.fullmatch(value if not kind else "kind/" + value)):
        raise Denied("Expected a bounded record name")
    return value


_NAMESPACE = re.compile(r"[a-z0-9][a-z0-9_-]*\Z")


def _namespace(record_id: str) -> str:
    """First ID component; the canonical storage partition for new files.

    The component grammar is the same single-component grammar as the name
    rule, so the directory name stays portable (no '.', '/' or ':' escapes).
    """
    text = _name(record_id)
    match = re.match(r"[a-z0-9][a-z0-9_-]*", text)
    assert match is not None
    return match.group(0)


def _check_namespace(namespace: str) -> str:
    if (not isinstance(namespace, str) or len(namespace) > 254
            or not _NAMESPACE.fullmatch(namespace)):
        raise Denied("Invalid shared record namespace")
    return namespace


def _partition(namespace: str) -> str:
    """Keep long but valid IDs within portable path-component bounds."""
    namespace = _check_namespace(namespace)
    return namespace if len(namespace) <= 64 else f"n-{digest(namespace.encode())[:32]}"


def _time(value: str) -> None:
    try:
        if not isinstance(value, str) or len(value) > 64:
            raise ValueError
        parsed = dt.datetime.fromisoformat(value)
        if parsed.utcoffset() is None:
            raise ValueError
    except (ValueError, TypeError, OverflowError) as exc:
        raise Denied("Expected an aware record timestamp") from exc


def _json(value, depth=0) -> None:
    # Refuse Python-only values/coercions, not just non-finite JSON numbers.
    if depth > MAX_JSON_DEPTH:
        raise Denied("Record JSON exceeds nesting bound")
    if type(value) is dict:
        for key, child in value.items():
            if not isinstance(key, str):
                raise Denied("Record JSON keys must be strings")
            _json(child, depth + 1)
    elif type(value) is list:
        for child in value:
            _json(child, depth + 1)
    elif value is not None and type(value) not in (str, int, float, bool):
        raise Denied("Record must contain only JSON values")


def _bytes(value, maximum: int) -> bytes:
    _json(value)
    try:
        raw = canonical(value)
        if len(raw) > maximum:
            raise LimitExceeded("Shared record exceeds byte bound")
        loads_finite(raw)
        return raw
    except (ValueError, TypeError, UnicodeError, RecursionError) as exc:
        raise Denied("Invalid shared record JSON") from exc


@dataclass(frozen=True)
class KindPolicy:
    """Trusted host declaration, not user configuration or model input.

    validate(subject, payload) must reject invalid kind-specific bindings by
    raising Denied. It must be pure: validators cannot rewrite record content.
    maximum bounds the entire canonical envelope, at most RECORD_BYTES.
    """

    writers: frozenset[str]
    validate: Callable[[dict, dict], None]
    maximum: int = RECORD_BYTES


@dataclass
class ScanProgress:
    """Directory-entry count for one explicitly bounded namespace scan."""

    entries_examined: int = 0


@dataclass(frozen=True)
class Delivery:
    """One frozen host manifest entry; ack selections use these exact fields."""

    role: str
    record_id: str
    record_digest: str
    ack_token: str


def wait_page_bytes(events) -> int:
    # Account for the fixed-width display aliases before the run is known.
    rows = [{**event, "ack_handle": "0" * 16} for event in events]
    return len(json.dumps({"wait_events": rows}, ensure_ascii=True).encode("utf-8"))


def ack_handle(context, token: str) -> str:
    """Display alias only; durable bindings always use the full token."""
    return digest(canonical(["ack-handle-v1", context.run_dir.name, context.role.name, token]))[:16]


def _token(role: str, record_id: str, record_digest: str) -> str:
    identifier(role)
    _name(record_id)
    if not isinstance(record_digest, str) or not DIGEST.fullmatch(record_digest):
        raise Denied("Invalid shared record digest")
    return digest(canonical({"role": role, "record_id": record_id,
                             "record_digest": record_digest}))


class SharedRecords:
    def __init__(self, root: Path, policies: Mapping[str, KindPolicy] | None = None):
        self.root = root
        self.policies = dict(policies or {})
        for kind, policy in self.policies.items():
            _name(kind, kind=True)
            if (not isinstance(policy, KindPolicy) or not callable(policy.validate)
                    or type(policy.maximum) is not int or not 1 <= policy.maximum <= RECORD_BYTES
                    or not isinstance(policy.writers, frozenset)):
                raise Denied("Invalid shared record kind policy")
            for writer in policy.writers:
                _name(writer)

    def record_name(self, record_id: str) -> str:
        """Return the canonical, root-relative name for a record ID."""
        namespace = _partition(_namespace(record_id))
        return f"shared-records/{namespace}/{digest(_name(record_id).encode())}.json"

    def _receipt_name(self, role: str, record_id: str) -> str:
        identifier(role)
        return (f"shared-record-receipts/{digest(role.encode())}/"
                f"{digest(_name(record_id).encode())}.json")

    def _parents(self, name: str, *, create: bool = False) -> bool:
        # All names here are internally constructed, never caller paths.
        current = self.root
        for part in ("", *name.split("/")[:-1]):
            current = current / part
            try:
                info = current.lstat()
            except FileNotFoundError:
                if not create:
                    return False
                try:
                    current.mkdir(mode=0o700)
                except FileExistsError:
                    pass
                sync_dir(current.parent)
                info = current.lstat()
            if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
                raise Denied("Unsafe shared record directory")
        return True

    def _read(self, name: str, maximum: int) -> bytes | None:
        if not self._parents(name):
            return None
        try:
            (self.root / name).lstat()
        except FileNotFoundError:
            return None
        return safe_read(self.root, name, maximum)

    def _validate(self, envelope: dict) -> bytes:
        if (type(envelope) is not dict or set(envelope) != _ENVELOPE
                or type(envelope["schema"]) is not int or envelope["schema"] != 1
                or type(envelope["subject"]) is not dict or type(envelope["payload"]) is not dict):
            raise Denied("Invalid shared record envelope")
        for field in ("id", "kind", "writer"):
            _name(envelope[field], kind=field == "kind")
        _time(envelope["created_at"])
        policy = self.policies.get(envelope["kind"])
        if policy is None or envelope["writer"] not in policy.writers:
            raise Denied("Shared record kind or writer is not authorized")
        raw = _bytes(envelope, policy.maximum)
        # The trusted validator sees a detached copy; its mutation cannot change
        # either the caller's envelope or the bytes about to be published.
        copy = loads_finite(raw)
        policy.validate(copy["subject"], copy["payload"])
        if canonical(copy) != raw:
            raise Denied("Shared record validator mutated content")
        return raw

    def put(self, envelope: dict, *, writer: str) -> str:
        """Create under an authenticated host writer; exact replay is a no-op."""
        raw = self._validate(envelope)
        if writer != envelope["writer"]:
            raise Denied("Shared record authenticated writer mismatch")
        name = self.record_name(envelope["id"])
        self._parents(name, create=True)
        existing = self._read(name, RECORD_BYTES)
        if existing is not None:
            self.get(envelope["id"])
            if existing != raw:
                raise Denied("Shared record identity conflict")
            return digest(raw)
        atomic_write(self.root / name, raw, exclusive=True)
        self.get(envelope["id"], expected_digest=digest(raw))
        return digest(raw)

    def get(self, record_id: str, *, expected_digest: str | None = None) -> tuple[dict, str]:
        """Return validated envelope and recomputed digest; absence is refused.

        A digest pin detects changed payloads, not just misplaced record IDs.
        Without a pin this reads the immutable object's current canonical bytes.
        """
        result = self.lookup(record_id)
        if result is None:
            raise Denied("Shared record is unavailable")
        if expected_digest is not None and result[1] != expected_digest:
            raise Denied("Shared record digest mismatch")
        return result

    def lookup(self, record_id: str, *, sync=False) -> tuple[dict, str] | None:
        """Validate one read; only absence returns None.

        A source recovering an interrupted create may require the parent
        directory sync before acknowledging or handing off a visible record.
        """
        name = self.record_name(record_id)
        raw = self._read(name, RECORD_BYTES)
        if raw is None:
            return None
        try:
            envelope = loads_finite(raw)
        except (ValueError, UnicodeError) as exc:
            raise Denied("Corrupt shared record JSON") from exc
        if self._validate(envelope) != raw or envelope["id"] != record_id:
            raise Denied("Shared record canonical identity mismatch")
        if sync:
            sync_dir((self.root / name).parent)
        return envelope, digest(raw)

    def _retire(self, record_id: str, *, writer: str, role: str, expected_digest: str) -> None:
        """Remove one exact record and its sole possible receipt, under the source lock.

        The host caller owns liveness and must establish that no manifest still
        needs this record and no other role could have received it. An exact
        retry after removal is a no-op. Invalid data is never removed.
        """
        _token(role, record_id, expected_digest)
        name, receipt = self.record_name(record_id), self._receipt_name(role, record_id)
        if self._read(name, RECORD_BYTES) is None:
            if self._read(receipt, RECEIPT_BYTES) is not None:
                raise Denied("Shared record receipt has no record")
            if self._parents(name):
                sync_dir((self.root / name).parent)
            return
        envelope, computed = self.get(record_id, expected_digest=expected_digest)
        if envelope["writer"] != writer:
            raise Denied("Shared record authenticated writer mismatch")
        if self.received(role, record_id, computed):
            (self.root / receipt).unlink()
        # Persist receipt removal (also on retry) before removing its record.
        if self._parents(receipt):
            sync_dir((self.root / receipt).parent)
        (self.root / name).unlink()
        sync_dir((self.root / name).parent)

    def records(self, *, namespace: str | None = None, scan_limit: int | None = None,
                scan_progress: ScanProgress | None = None):
        """Scan this store's declared kinds only, without a second index/queue.

        Other source families retain their own validators and lifecycle. Unsafe
        files, malformed JSON and mismatched canonical identities fail closed.
        Each enumerated envelope is validated once from its scanned bytes; no
        second read is issued. ``namespace`` restricts the scan to a single
        ``shared-records/<namespace>/`` partition (for example ``"host"``).
        An optional ``scan_limit`` is only valid for a single namespace. It
        preserves filesystem enumeration order rather than sorting complete
        directories. Reserved ``fs.atomic_write`` staging names are skipped but
        still consume an entry; optional ``scan_progress`` reports the number
        of raw entries examined.
        """
        if (scan_limit is not None
                and (namespace is None or type(scan_limit) is not int or scan_limit < 1)):
            raise Denied("Invalid shared record scan limit")
        if (scan_progress is not None
                and (not isinstance(scan_progress, ScanProgress)
                     or namespace is None or scan_limit is None)):
            raise Denied("Invalid shared record scan progress")
        if scan_progress is not None:
            scan_progress.entries_examined = 0
        prefix = "shared-records" if namespace is None else f"shared-records/{_partition(namespace)}"
        if not self._parents(f"{prefix}/entry.json"):
            return
        directory = self.root / prefix

        def paths():
            if namespace is None:
                yield from sorted(path for path in directory.rglob("*.json")
                                  if path.parent != directory)
            elif scan_limit is None:
                yield from sorted(directory.glob("*.json"))
            else:
                with os.scandir(directory) as entries:
                    for entry in islice(entries, scan_limit):
                        if scan_progress is not None:
                            scan_progress.entries_examined += 1
                        if entry.name.startswith(ATOMIC_WRITE_TEMP_PREFIX):
                            try:
                                info = os.stat(entry.path, follow_symlinks=False)
                            except FileNotFoundError:
                                # A live atomic publisher may have moved its
                                # stage after scandir yielded the name.
                                continue
                            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                                raise Denied("Invalid shared record filename")
                            continue
                        if not entry.name.endswith(".json"):
                            raise Denied("Invalid shared record filename")
                        yield directory / entry.name

        with closing(paths()) as candidates:
            for path in candidates:
                try:
                    name = path.relative_to(self.root).as_posix()
                except ValueError as exc:
                    raise Denied("Shared record filename identity mismatch") from exc
                raw = self._read(name, RECORD_BYTES)
                if raw is None:
                    raise Denied("Shared record is unavailable")
                try:
                    envelope = loads_finite(raw)
                except (ValueError, TypeError, UnicodeError) as exc:
                    raise Denied("Corrupt shared record JSON") from exc
                if type(envelope) is not dict or set(envelope) != _ENVELOPE:
                    raise Denied("Invalid shared record envelope")
                _name(envelope["kind"], kind=True)
                record_id = _name(envelope["id"])
                if name != self.record_name(record_id):
                    raise Denied("Shared record filename identity mismatch")
                if namespace is not None and _namespace(record_id) != namespace:
                    continue
                if envelope["kind"] not in self.policies:
                    if namespace is not None:
                        raise Denied("Undeclared kind in shared record namespace")
                    continue
                if self._validate(envelope) != raw:
                    raise Denied("Shared record canonical identity mismatch")
                yield envelope, digest(raw)

    def delivery_page(self, role, envelopes, *, writer=None):
        """Fit an ordered prefix of eligible envelopes; only a writer freezes it.

        The caller owns selection and holds records.lock. Charge each escaped
        event once, including its display handle and the JSON list separator.
        """
        identifier(role)
        if not isinstance(envelopes, list) or len(envelopes) > MANIFEST_ROWS:
            raise Denied("Invalid shared record page")
        overhead = wait_page_bytes([])
        remaining = MAX_FRAME - overhead
        events, manifest, seen = [], [], set()
        for envelope in envelopes:
            identity = envelope["id"]
            computed = digest(canonical(envelope))
            token = _token(role, identity, computed)
            event = {**envelope["payload"], "record_id": identity,
                     "record_digest": computed, "ack_token": token}
            remaining -= wait_page_bytes([event]) - overhead + (2 if events else 0)
            if remaining < 0:
                if not events:
                    raise LimitExceeded("Delivery exceeds the generic prompt frame bound")
                break
            if identity in seen:
                raise Denied("Invalid shared record page")
            seen.add(identity)
            if writer is not None:
                # put validates the retained bytes on both create and replay.
                if self.put(envelope, writer=writer) != computed:
                    raise Denied("Shared record digest mismatch")
                manifest.append(Delivery(role, identity, computed, token))
            events.append(event)
        return events, tuple(manifest)

    def read_page(self, role: str, ack_token: str, *, manifest: tuple[Delivery, ...],
                  offset: int = 0, limit: int = READ_PAGE_CHARS) -> dict:
        """Read canonical envelope text only through a frozen host manifest.

        Offsets/limits count Unicode characters, not UTF-8 bytes. Each call
        revalidates the immutable record and its exact full-envelope digest.
        Source/routing changes do not invalidate this unit's retained manifest.
        """
        identifier(role)
        if (type(offset) is not int or offset < 0 or type(limit) is not int
                or not 1 <= limit <= READ_PAGE_CHARS):
            raise Denied("Invalid shared record page bounds")
        allowed = self._manifest(role, manifest)
        if not isinstance(ack_token, str) or ack_token not in allowed:
            raise Denied("Record is not in the frozen shared record manifest")
        entry = allowed[ack_token]
        envelope, _ = self.get(entry.record_id, expected_digest=entry.record_digest)
        text = canonical(envelope).decode("utf-8")
        if offset > len(text):
            raise Denied("Shared record offset exceeds text length")
        end = min(offset + limit, len(text))
        return {"record_id": entry.record_id, "record_digest": entry.record_digest,
                "offset": offset, "total_chars": len(text),
                "next_offset": end if end < len(text) else None,
                "text": text[offset:end]}

    @staticmethod
    def _manifest(role: str, manifest: tuple[Delivery, ...]) -> dict[str, Delivery]:
        if not isinstance(manifest, tuple) or len(manifest) > MANIFEST_ROWS:
            raise Denied("Invalid frozen shared record manifest")
        allowed = {}
        for entry in manifest:
            if (not isinstance(entry, Delivery) or entry.role != role
                    or _token(role, entry.record_id, entry.record_digest) != entry.ack_token
                    or not isinstance(entry.ack_token, str) or entry.ack_token in allowed):
                raise Denied("Invalid frozen shared record manifest")
            allowed[entry.ack_token] = entry
        return allowed

    def _selected(self, context, manifest, tokens, family):
        """Validate frozen envelopes, not current waiter/source eligibility."""
        allowed = self._manifest(context.role.name, manifest)
        if len(set(tokens)) != len(tokens) or any(token not in allowed for token in tokens):
            raise Denied(f"{family} token is not in this unit's manifest")
        entries = [allowed[token] for token in tokens]
        for entry in entries:
            try:
                self.received(context.role.name, entry.record_id, entry.record_digest)
            except Denied as exc:
                raise Denied(f"{family} ack_handle {ack_handle(context, entry.ack_token)}: {exc}") from exc
        return entries

    def received(self, role: str, record_id: str, record_digest: str) -> bool:
        """Check exact receipt; unsafe/corrupt data raises, never counts as ack."""
        _token(role, record_id, record_digest)
        self.get(record_id, expected_digest=record_digest)
        raw = self._read(self._receipt_name(role, record_id), RECEIPT_BYTES)
        if raw is None:
            return False
        try:
            receipt = loads_finite(raw)
        except (ValueError, UnicodeError) as exc:
            raise Denied("Corrupt shared record receipt") from exc
        if (type(receipt) is not dict
                or set(receipt) != {"role", "record_id", "record_digest", "acknowledged_at"}
                or receipt["role"] != role or receipt["record_id"] != record_id
                or receipt["record_digest"] != record_digest):
            raise Denied("Shared record receipt binding mismatch")
        _time(receipt["acknowledged_at"])
        if _bytes(receipt, RECEIPT_BYTES) != raw:
            raise Denied("Noncanonical shared record receipt")
        return True

    def acknowledge(self, role: str, selections: list[dict] | None = None, *, manifest: tuple[Delivery, ...]) -> None:
        """Accept only explicit exact selections from the frozen host manifest.

        Empty/omitted selections do nothing. Manifest entries remain valid after
        source/policy routing movement; no source is mutated or reactivated.
        """
        identifier(role)
        if selections is None:
            selections = []
        if (not isinstance(manifest, tuple) or len(manifest) > MANIFEST_ROWS
                or not isinstance(selections, list) or len(selections) > MANIFEST_ROWS):
            raise Denied("Invalid shared record acknowledgement batch")
        allowed = self._manifest(role, manifest)
        pending = []
        seen = set()
        for selected in selections:
            if type(selected) is not dict or set(selected) != _BINDING:
                raise Denied("Invalid shared record acknowledgement selection")
            entry = Delivery(**selected)
            _token(entry.role, entry.record_id, entry.record_digest)
            if (not isinstance(entry.ack_token, str) or allowed.get(entry.ack_token) != entry
                    or entry.ack_token in seen):
                raise Denied("Selection is not in the frozen shared record manifest")
            seen.add(entry.ack_token)
            if not self.received(role, entry.record_id, entry.record_digest):
                pending.append(entry)
        for entry in pending:
            name = self._receipt_name(role, entry.record_id)
            self._parents(name, create=True)
            raw = _bytes({"role": role, "record_id": entry.record_id,
                          "record_digest": entry.record_digest, "acknowledged_at": now()}, RECEIPT_BYTES)
            try:
                atomic_write(self.root / name, raw, exclusive=True)
            except Denied:
                # A concurrent exact retry may have a different timestamp.
                if not self.received(role, entry.record_id, entry.record_digest):
                    raise
            self.received(role, entry.record_id, entry.record_digest)


def validate_selected(context, shared, manifest, tokens, family):
    """Refuse any token the frozen manifest does not select; acknowledge nothing."""
    with lock(context.project.root / "locks" / "records.lock"):
        shared._selected(context, manifest, tokens, family)


def receipt_skip(context, finished):
    """The durable disposition and live receipt writer must agree on skips."""
    if finished.get("wait_for_check"):
        return "check-join"
    if finished.get("bound") or getattr(context, "bound_hit", None):
        return "bounded"
    return None


def complete_selected(context, finished, shared, manifest, family) -> bool:
    """Acknowledge only explicitly selected frozen receipts after success.

    A check wait or a bound hit owns its receipts elsewhere, and a unit that
    finished without selecting a token acknowledges nothing.
    """
    if not manifest or receipt_skip(context, finished):
        return False
    tokens = set(finished.get("ack_events", []))
    chosen = [entry.ack_token for entry in manifest if entry.ack_token in tokens]
    if not chosen:
        return False
    with lock(context.project.root / "locks" / "records.lock"):
        entries = shared._selected(context, manifest, chosen, family)
        shared.acknowledge(context.role.name, [asdict(entry) for entry in entries], manifest=manifest)
    return True
