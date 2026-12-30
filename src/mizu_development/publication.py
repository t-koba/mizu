"""Immutable publication identity/evidence; no retries or remote reconciliation.

Records live in project evidence/publications, outside the workspace. Callers
hold the per-ID kernel lock across inspection and dispatch. Its stable lock
inode is created before the first record write and deliberately survives a
failed attempt; lock-only state is not publication evidence. Each JSON record
is create-only and read with a fixed 8 KiB no-follow bound. A dispatch marker is a
conservative point of no return: without a valid receipt it requires manual
reconciliation, even if the process died before actually starting the adapter.

Two receipt shapes share this store. The product's own publish path retains
intent, dispatch marker and receipt for one publication ID. The external
receipt is recorded after the fact by an operator-run publisher that pushed
outside the product. It is create-only, idempotent for an
identical request, and carries the same caller-visible fields, so an exact-SHA
CI wait can be pinned to either shape.

Source-identity boundary: ``code_digest`` always names the whole immutable
capture, never a filtered tree; historical digests keep that meaning. Every record binds the versioned public-source projection
(``projection_schema``/``projection_algorithm``/``projection_digest`` from
``mizu.distribution``) that the host adapter must verify against the Git
publication tree. A schema-4 external receipt may additionally carry a
versioned lineage observation; the product receipt carries the same nested
observation without changing its publication identity. A filtered projection
digest is never stored or compared as a ``code_digest``, and no exact
whole-snapshot match is claimed for a filtered tree. Schema 5 binds an exact
snapshot; unbound external callers use schemas 3 and 4.

The writer-owned key index (``publication-keys/receipt-key-index.json``) also
serves as the complete receipt inventory of a non-strict listing. Only the
current schema index is read: its entries carry the ordering instant and
exact filter fields of a validated receipt, so one bounded fixed-path read
can order, filter and count a page while only that page's receipts are
revalidated from bytes and cross-checked against their metadata. A requested
page is capped by both configured bounds: a wider request receives a shorter
page and a real continuation cursor. Strict listings and stale, incomplete or
mismatched current inventories use the bounded directory scan. Unsupported
indexes and receipt trees without an index require offline preparation.
Both writers take the deployment's queue declarations as ``queues``; omission
means no configured queue roots.
"""
from __future__ import annotations

import datetime as dt
import math
import os
import re
import stat
from time import monotonic
import sys
import threading
from collections import OrderedDict
from copy import deepcopy
from pathlib import Path

from mizu import process
from mizu_development import lineage as lineage_module
from mizu_development.vcs import SHA, check_branch
from mizu_development.driver_config import EvidenceBounds
from mizu.errors import (Denied, MizuError, LimitExceeded, MissingPublicationPrerequisite,
                     MissingPublicationReceipt)
from mizu.fs import (DIGEST, atomic_write, canonical, digest, identifier, loads_finite,
                 lock as kernel_lock, mkdir, safe_read, sync_dir, write_json)

RECORD_BYTES = 8192
#: Opaque cursor format of the newest-first receipt listing.
MAX_LISTING_CURSOR_CHARS = 128
LIST_PAGE_LIMIT = 100
_PUBLICATION_CURSOR_TIME = re.compile(r"-?(?:0|[1-9][0-9]{0,17})\Z")
#: Bounded process-local reuse of fully validated receipts. Each key carries
#: the SHA-256 of the exact bounded bytes that were parsed and validated, so
#: replaced or corrupt evidence cannot be served from an earlier result.
RECEIPT_VALIDATION_CACHE_LIMIT = 128
_VALIDATED_RECEIPTS = OrderedDict()
_VALIDATED_RECEIPTS_LOCK = threading.Lock()
#: Operation label of a receipt recorded by an operator-run publisher.
EXTERNAL_OP = "external"
#: Schema version of a projection-bound receipt (product intent/receipt trio
#: and external receipt alike). The operation still distinguishes the shapes;
#: the schema marks that the publication ID binds the projection identity.
PROJECTION_SCHEMA = 3
#: Projection keys carried by a publication identity and receipt.
PROJECTION_KEYS = ("projection_schema", "projection_algorithm", "projection_digest")
#: Exact fields of a projection-bound external receipt record.
EXTERNAL_PROJECTION_FIELDS = {"schema", "publication_id", "op", "branch", "published_sha",
                   "code_digest", "approval", "source_commit", "run", "recorded_at"} | set(PROJECTION_KEYS)
#: Schema version of an external receipt that also carries a lineage observation.
#: The publication ID still binds only the projection identity; lineage never
#: enters the identity so the same publication keeps one ID.
EXTERNAL_LINEAGE_SCHEMA = 4
#: Exact fields of an external receipt with a lineage observation.
EXTERNAL_LINEAGE_FIELDS = EXTERNAL_PROJECTION_FIELDS | {"lineage"}
#: A snapshot-bound external identity, with optional lineage as before.
EXTERNAL_SNAPSHOT_SCHEMA = 5


def _check_snapshot_id(snapshot_id):
    if not isinstance(snapshot_id, str) or not DIGEST.fullmatch(snapshot_id):
        raise Denied("Invalid publication snapshot ID")


def _check_snapshot_binding(snapshots, record):
    if snapshots.binding(record["snapshot_id"])["code_digest"] != record["code_digest"]:
        raise Denied("Publication snapshot digest mismatch")


#: Distinguishes "no line asserted" from an asserted line start (None).
_UNSET = object()


def _check_branch_parent(value):
    """Validate an asserted branch line: an earlier publication ID or None."""
    if value is None:
        return None
    if not isinstance(value, str) or not DIGEST.fullmatch(value):
        raise Denied("Invalid branch parent for publication")
    return value


def _snapshot_store(project_root):
    from mizu.config import Limits
    from mizu.snapshot import Snapshots
    from . import project_config, vcs
    limits = Limits()
    return Snapshots(Path(project_root), excludes=(), max_file=limits.file_bytes,
                     max_bytes=limits.snapshot_bytes, max_files=limits.snapshot_files,
                     history_index=limits.history_index, create_dirs=False, projection=vcs,
                     codec=project_config)


#: Maximum UTF-8 bytes of a caller-supplied lineage JSON value.
LINEAGE_JSON_BYTES = 4096


def _check_projection(schema, algorithm, projection_digest: str) -> None:
    """Validate one projection identity carried in publication evidence.

    Schema: ``schema`` is the distribution projection schema (int),
    ``algorithm`` is the exact distribution projection algorithm label, and
    ``projection_digest`` is a 64-hex digest of the projection manifest -- a
    filtered-tree digest that must never be stored or compared as a
    ``code_digest``. Bounds: the algorithm label is short ASCII (at most 128
    chars). Failure: ``Denied``.
    """
    from mizu.distribution import (PUBLIC_SOURCE_ALGORITHM,
                               PUBLIC_SOURCE_ALGORITHM_CHARS, PUBLIC_SOURCE_SCHEMA)
    if type(schema) is not int or schema != PUBLIC_SOURCE_SCHEMA:
        raise Denied("Invalid projection schema for publication")
    if (not isinstance(algorithm, str) or not algorithm
            or len(algorithm) > PUBLIC_SOURCE_ALGORITHM_CHARS
            or any(ord(char) < 32 or ord(char) == 127 for char in algorithm)
            or algorithm != PUBLIC_SOURCE_ALGORITHM):
        raise Denied("Invalid projection algorithm for publication")
    if (not isinstance(projection_digest, str)
            or not DIGEST.fullmatch(projection_digest)):
        raise Denied("Invalid projection digest for publication")


def _parse_record(raw: bytes, kind: str, publication_id: str) -> dict:
    """Parse one bounded receipt byte read for validation.

    This is the single parse hook of receipt validation. Every cached result
    is derived from the same bytes that passed through this function.
    """
    try:
        record = loads_finite(raw)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise Denied(f"Invalid publication {kind}: {publication_id}") from exc
    if not isinstance(record, dict):
        raise Denied(f"Invalid publication {kind}: {publication_id}")
    return record


#: File names of recorded receipts inside the publications directory.
RECEIPT_FILE = re.compile(r"([0-9a-f]{64})\.(external|receipt)\.json\Z")
#: A name that looks like a receipt but does not parse cannot be skipped by a
#: rebuild: a rename must not hide evidence from keyed resolution.
MALFORMED_RECEIPT_NAME = re.compile(r"(?:external|receipt)\.json")

#: Writer-owned key index. It lives outside the publications directory so a
#: lookup reads one fixed file and never enumerates receipt names; the receipt
#: directory stamp detects out-of-band name changes and per-entry content
#: digests detect same-name edits before any key is resolved. A rebuild from
#: directory names tolerates unreadable individual receipts by marking the
#: index incomplete; lookups refuse to resolve such an index.
KEY_INDEX_DIR = "publication-keys"
KEY_INDEX_FILE = "receipt-key-index.json"
KEY_INDEX_LOCK = "receipt-key-index.lock"
KEY_INDEX_SCHEMA = 6
BRANCH_HEADS_FILE = "branch-heads.json"
BRANCH_LINE_ASSERTIONS_DIR = "branch-line-assertions"
CREATE_PENDING_FILE = "create-pending.json"
CREATE_PENDING_PATH = f"evidence/{KEY_INDEX_DIR}/{CREATE_PENDING_FILE}"
CREATE_PENDING_SCHEMA = 1
HISTORY_TRANSITION_SCHEMA = 1
BRANCH_LINE_ASSERTION_SCHEMA = 1
_BRANCH_HEAD_FIELDS = {"schema", "stamp", "index_stat", "entries", "histories",
                       "incomplete", "live_digest", "checksum"}
KEY_INDEX_BYTES = 1 << 20


class ObsoletePublicationKeyIndex(MizuError):
    """Offline preparation required; not a recoverable receipt denial."""


class _InvalidCurrentIndex(Denied):
    """Only known-current metadata is eligible for a bounded rescan."""


#: Maximum characters of an operator approval or run reference.
REFERENCE_CHARS = 256


def _key_index_paths(store):
    """Return the screened sibling directory holding the writer-owned index."""
    evidence = Path(store.root).parent
    for path in (evidence, evidence / KEY_INDEX_DIR, evidence / KEY_INDEX_DIR / "branches",
                 evidence / KEY_INDEX_DIR / "retired",
                 evidence / KEY_INDEX_DIR / BRANCH_LINE_ASSERTIONS_DIR):
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        if (not stat.S_ISDIR(info.st_mode)
                or getattr(info, "st_file_attributes", 0) & 0x400):
            raise Denied("Unsafe publication evidence directory")
    directory = evidence / KEY_INDEX_DIR
    return directory, directory / KEY_INDEX_FILE, directory / KEY_INDEX_LOCK


def _directory_stamp(path):
    """Observe receipt-directory changes without reading its contents."""
    try:
        info = path.stat()
    except FileNotFoundError:
        return None
    return [info.st_mtime_ns, info.st_size]


def _index_stat(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise Denied("Unsafe publication key index")
    return [info.st_ino, info.st_ctime_ns, info.st_mtime_ns, info.st_size]


def _entry_order(entry):
    return entry["order"], entry["publication_id"]


#: Backward tail chunk of a per-branch history file.
_HISTORY_TAIL_CHUNK = 64 * 1024


def _history_file_name(branch):
    return digest(canonical({"branch": branch})) + ".jsonl"


def _tail_branch_history(path, size, end=None):
    """Read up to ``size`` newest lines ending before byte offset ``end``.

    Backward chunks let callers traverse older pages without rescanning the
    already-read suffix. The returned offset starts the oldest row read; zero
    means the file prefix was reached. Every row must be canonical and newline
    terminated. Reads stay proportional to the requested slice.
    """
    if type(size) is not int or not 1 <= size <= LIST_PAGE_LIMIT:
        raise Denied("Invalid publication history page size")
    try:
        stream = open(path, "rb")
    except OSError as exc:
        raise Denied("Unavailable publication history") from exc
    with stream:
        try:
            stream.seek(0, os.SEEK_END)
            file_size = stream.tell()
            if end is None:
                end = file_size
            if type(end) is not int or not 0 <= end <= file_size:
                raise Denied("Invalid publication history offset")
            pos, buf = end, b""
            maximum = (size + 1) * _HISTORY_LINE_BYTES
            while True:
                if buf:
                    parts = buf.split(b"\n")
                    complete = len(parts) - (1 if parts[-1] == b"" else 0)
                    if pos:
                        if buf.startswith(b"\n"):
                            complete -= 1
                        else:
                            stream.seek(pos - 1)
                            if stream.read(1) != b"\n":
                                complete -= 1
                    if complete >= size or pos == 0:
                        break
                elif pos == 0:
                    break
                allowance = maximum - len(buf)
                if allowance < 0:
                    raise Denied("Publication history page exceeds its byte bound")
                step = min(_HISTORY_TAIL_CHUNK, allowance + 1, pos)
                pos -= step
                stream.seek(pos)
                buf = stream.read(step) + buf
                if len(buf) > maximum:
                    raise Denied("Publication history page exceeds its byte bound")
            if not buf:
                return [], 0
            if not buf.endswith(b"\n"):
                raise Denied("Incomplete publication history line")
            parts = buf.split(b"\n")[:-1]
            if pos:
                if buf.startswith(b"\n"):
                    base = pos + 1
                    parts = parts[1:]
                else:
                    stream.seek(pos - 1)
                    if stream.read(1) == b"\n":
                        base = pos
                    else:
                        base = pos + len(parts[0]) + 1
                        parts = parts[1:]
            else:
                base = 0
            selected = parts[-size:]
            if not selected:
                return [], 0
            start = base + sum(len(part) + 1 for part in parts[:-len(selected)])
            entries = []
            for raw in reversed(selected):
                if len(raw) + 1 > _HISTORY_LINE_BYTES:
                    raise Denied("Publication history line exceeds its byte bound")
                try:
                    entry = loads_finite(raw)
                except (ValueError, UnicodeError, RecursionError) as exc:
                    raise Denied("Invalid publication history") from exc
                if not isinstance(entry, dict) or canonical(entry) != raw + b"\n":
                    raise Denied("Invalid publication history")
                entries.append(entry)
            return entries, start
        except OSError as exc:
            raise Denied("Unavailable publication history") from exc


def _receipt_file_name(publication_id, kind):
    return f"{publication_id}.{kind}.json"


def _receipt_names_differ(store, policy, index):
    """Compare receipt-like directory names with the names the index implies.

    A new writer prepares before its receipt exists, so the index describes
    exactly the names on disk until the append. The stamp is a cheap change
    detector, not proof: an out-of-band change could share its value. Only
    receipt-like names matter; other evidence is owned by other writers. A
    malformed receipt-like name is reported as a change so the rebuild
    refuses it exactly as it would on any other write.
    """
    try:
        names = os.listdir(store.root)
    except (FileNotFoundError, NotADirectoryError):
        names = []
    except OSError as exc:
        raise Denied("Publication evidence is unavailable") from exc
    if len(names) > policy.name_processing_limit:
        return True
    current = set()
    for name in names:
        # Names that only resemble a receipt are handled by the rebuild's
        # malformed-name check; screening here keeps ordinary writer files
        # from being mistaken for evidence changes.
        if not (name.endswith(".external.json") or name.endswith(".receipt.json")):
            continue
        if RECEIPT_FILE.fullmatch(name):
            current.add(name)
        else:
            return True
    expected = {_receipt_file_name(entry["publication_id"], entry["kind"])
                for entry in index["entries"]}
    return current != expected


def _reference(value, label: str) -> str:
    """Validate one operator reference (approval or run) of a receipt.

    Schema: a nonempty string of at most 256 characters with no control
    characters (code point below 32 or 127) and at least one non-whitespace
    character. Trust: the operator asserts this reference; it names evidence,
    it does not grant authority. Failure: ``Denied`` for anything else.
    """
    if (not isinstance(value, str) or not value or len(value) > REFERENCE_CHARS
            or not value.strip()
            or any(ord(char) < 32 or ord(char) == 127 for char in value)):
        raise Denied(f"Invalid publication {label} reference")
    return value


def now():
    """Keep subsecond publication order, including rapid consecutive appends."""
    return dt.datetime.now(dt.timezone.utc).isoformat()


def _timestamp(value) -> bool:
    """Accept only a timezone-aware ISO 8601 timestamp."""
    if not isinstance(value, str):
        return False
    try:
        return dt.datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def _timestamp_order(value: str) -> int:
    """Convert a timezone-aware receipt timestamp to exact UTC microseconds."""
    try:
        parsed = dt.datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            raise ValueError("naive timestamp")
        delta = parsed - dt.datetime(1, 1, 1, tzinfo=dt.timezone.utc)
    except (OverflowError, TypeError, ValueError) as exc:
        raise Denied("Invalid publication receipt timestamp") from exc
    return ((delta.days * 86400 + delta.seconds) * 1_000_000) + delta.microseconds


def _listing_cursor_key(cursor: str | None):
    """Decode and validate a ``pub1|micros|publication_id`` page cursor."""
    if cursor is None:
        return None
    if not isinstance(cursor, str) or len(cursor) > MAX_LISTING_CURSOR_CHARS:
        raise Denied("Invalid publication listing cursor")
    parts = cursor.split("|")
    if (len(parts) != 3 or parts[0] != "pub1"
            or _PUBLICATION_CURSOR_TIME.fullmatch(parts[1]) is None
            or DIGEST.fullmatch(parts[2]) is None):
        raise Denied("Invalid publication listing cursor")
    return int(parts[1]), parts[2]


def _listing_cursor_token(key: tuple[int, str]) -> str:
    """Encode one ordering key as an opaque continuation cursor."""
    micros, publication_id = key
    token = f"pub1|{micros}|{publication_id}"
    if len(token) > MAX_LISTING_CURSOR_CHARS:
        raise LimitExceeded("Publication listing cursor exceeds character bound")
    return token


def _receipt_order(record: dict) -> tuple[int, str]:
    """Ordering key of one validated receipt, newest first.

    Product receipts carry no ``recorded_at`` and sort before every
    stamped external receipt, with the publication ID breaking equal instants.
    """
    stamp = record.get("recorded_at")
    return (_timestamp_order(stamp) if stamp is not None else 0,
            record["publication_id"])


def _index_metadata(record: dict) -> dict:
    """Listing metadata of one validated receipt, stored in the writer index.

    Unstamped product receipts share order zero; the publication ID
    carried beside each index entry breaks equal instants. Exact snapshot bindings and
    filter fields are stored: no caller-visible row is built from this
    metadata, which is cross-checked with the validated bytes before use.
    """
    return {"order": _receipt_order(record)[0],
            "snapshot_id": record.get("snapshot_id"),
            "branch": record["branch"],
            "code_digest": record["code_digest"],
            "published_sha": record["published_sha"]}


def _check_stored_lineage_version(record: dict) -> None:
    """Reject a versioned stored lineage fact outside the current bound format."""
    value = record.get("lineage")
    if isinstance(value, dict) and type(value.get("schema")) is int:
        found = value["schema"]
        if found != lineage_module.BOUND_SCHEMA:
            raise Denied(f"Unsupported stored lineage schema version {found}; "
                         f"expected {lineage_module.BOUND_SCHEMA}")


def _external_record(record, publication_id: str) -> dict:
    """Validate one external receipt record against its stable publication ID.

    Schema 3 binds a projection, 4 adds lineage, and 5 binds an
    exact snapshot ID with optional lineage. The operation is ``external``;
    the publication ID equals the file name and the digest of its identity.
    This validates receipt bytes, not current snapshot availability. Lineage
    is projected separately so a malformed optional observation becomes
    unknown without suppressing otherwise valid CI status.
    Bounds: 8 KiB record (read bound), 40/64-hex commit SHAs, a 64-hex code
    digest, and references of at most 256 characters. Trust: the operator
    asserts the recorded content; it is never inferred from a branch head.
    Failure: ``Denied`` for any mismatch.
    """
    if not isinstance(record, dict):
        raise Denied(f"Invalid external publication receipt: {publication_id}")
    schema = record.get("schema")
    fields = {
        PROJECTION_SCHEMA: EXTERNAL_PROJECTION_FIELDS,
        EXTERNAL_LINEAGE_SCHEMA: EXTERNAL_LINEAGE_FIELDS,
        EXTERNAL_SNAPSHOT_SCHEMA: EXTERNAL_PROJECTION_FIELDS | {"snapshot_id"},
    }
    if type(schema) is not int:
        raise Denied(f"Invalid external publication receipt: {publication_id}")
    if schema not in fields:
        supported = ", ".join(str(version) for version in sorted(fields))
        raise Denied(
            f"Unsupported external publication receipt schema {schema}; expected one of {supported}")
    expected = fields[schema]
    if schema == EXTERNAL_SNAPSHOT_SCHEMA and "lineage" in record:
        expected = expected | {"lineage"}
    if set(record) != expected and set(record) != expected | {"branch_parent"}:
        raise Denied(f"Invalid external publication receipt: {publication_id}")
    _check_stored_lineage_version(record)
    if "branch_parent" in record:
        _check_branch_parent(record["branch_parent"])
    _check_projection(*(record[k] for k in PROJECTION_KEYS))
    if (record.get("op") != EXTERNAL_OP
            or record.get("publication_id") != publication_id):
        raise Denied(f"Invalid external publication receipt: {publication_id}")
    identity = {k: record[k] for k in ("op", "branch", "code_digest", "published_sha", *PROJECTION_KEYS)}
    if schema == EXTERNAL_SNAPSHOT_SCHEMA:
        _check_snapshot_id(record["snapshot_id"])
        identity["snapshot_id"] = record["snapshot_id"]
    try:
        computed = digest(canonical(identity))
    except (TypeError, ValueError) as exc:
        raise Denied(f"Invalid external publication identity: {publication_id}") from exc
    if computed != publication_id:
        raise Denied(f"Invalid external publication identity: {publication_id}")
    check_branch(record["branch"])
    if (not isinstance(record["published_sha"], str)
            or not SHA.fullmatch(record["published_sha"])):
        raise Denied(f"Invalid external publication receipt: {publication_id}")
    if (not isinstance(record["code_digest"], str)
            or not DIGEST.fullmatch(record["code_digest"])):
        raise Denied(f"Invalid external publication receipt: {publication_id}")
    source_commit = record["source_commit"]
    if source_commit is not None and (not isinstance(source_commit, str)
                                      or not SHA.fullmatch(source_commit)):
        raise Denied(f"Invalid external publication receipt: {publication_id}")
    _reference(record["approval"], "approval")
    if record["run"] is not None:
        _reference(record["run"], "run")
    if not _timestamp(record["recorded_at"]):
        raise Denied(f"Invalid external publication receipt: {publication_id}")
    return record


def _check_product_binding(record, publication_id, *, receipt=False):
    """Validate a product intent, or a self-bound receipt if intent is absent."""
    from mizu_development.vcs_branches import PUBLISH_OPS
    schema = record.get("schema")
    label = "receipt" if receipt else "intent"
    if type(schema) is not int:
        raise Denied(f"Invalid publication {label}: {publication_id}")
    if schema != PROJECTION_SCHEMA:
        raise Denied(
            f"Unsupported publication {label} schema {schema}; expected {PROJECTION_SCHEMA}")
    fields = {"source_commit", "code_digest", "branch", "op", "schema",
              "publication_id", "approval", "run", *PROJECTION_KEYS}
    identity_keys = ("source_commit", "code_digest", "branch", "op", *PROJECTION_KEYS)
    optional = {"lineage", "snapshot_id", "branch_parent"} if receipt else set()
    expected = fields | ({"published_sha"} if receipt else set())
    if set(record) - optional != expected:
        label = "receipt" if receipt else "intent"
        raise Denied(f"Invalid publication {label}: {publication_id}")
    if receipt:
        _check_stored_lineage_version(record)
    identity = {key: record[key] for key in identity_keys}
    if (record.get("publication_id") != publication_id
            or not isinstance(identity["source_commit"], str)
            or not SHA.fullmatch(identity["source_commit"])
            or not isinstance(identity["code_digest"], str)
            or not DIGEST.fullmatch(identity["code_digest"])
            or not isinstance(identity["op"], str) or identity["op"] not in PUBLISH_OPS
            or digest(canonical(identity)) != publication_id):
        raise Denied(f"Invalid publication identity: {publication_id}")
    check_branch(identity["branch"])
    _check_projection(record["projection_schema"], record["projection_algorithm"],
                      record["projection_digest"])
    identifier(record["approval"])
    identifier(record["run"])
    if receipt:
        if (not isinstance(record["published_sha"], str)
                or not SHA.fullmatch(record["published_sha"])):
            raise Denied(f"Invalid publication receipt: {publication_id}")
        if "snapshot_id" in record:
            _check_snapshot_id(record["snapshot_id"])


def _check_product_receipt(intent, receipt):
    schema = receipt.get("schema")
    publication_id = intent["publication_id"]
    if type(schema) is not int:
        raise Denied(f"Invalid publication receipt: {publication_id}")
    if schema != PROJECTION_SCHEMA:
        raise Denied(f"Unsupported publication receipt schema {schema}; expected {PROJECTION_SCHEMA}")
    published_sha = receipt.get("published_sha")
    if (not isinstance(published_sha, str) or not SHA.fullmatch(published_sha)
            or {k: v for k, v in receipt.items()
                if k not in ("lineage", "snapshot_id", "branch_parent")}
            != {**intent, "published_sha": published_sha}):
        raise Denied(f"Invalid publication receipt: {publication_id}")
    _check_stored_lineage_version(receipt)
    if "snapshot_id" in receipt:
        _check_snapshot_id(receipt["snapshot_id"])
    if "branch_parent" in receipt:
        _check_branch_parent(receipt["branch_parent"])


def _live_digest(entries):
    # Directory rebuilds and incremental writes may enumerate the same set differently.
    return digest(canonical(sorted(entries, key=_entry_order)))


def _history_digest(records, previous=""):
    """Extend the branch checksum without rereading its committed prefix."""
    for record in records:
        previous = digest(previous.encode("ascii") + canonical(record))
    return previous


def _history_stat(info):
    """Validate one branch history entry and return stat, count and digest."""
    if not isinstance(info, dict) or set(info) != {"stat", "count", "digest"}:
        raise Denied("Invalid publication branch history")
    stat_value, count = info["stat"], info["count"]
    if (not isinstance(stat_value, list) or len(stat_value) != 4
            or any(type(part) is not int for part in stat_value)):
        raise Denied("Invalid publication branch history")
    if type(count) is not int or count < 1:
        raise Denied("Invalid publication branch history")
    checksum = info.get("digest")
    if not isinstance(checksum, str) or not DIGEST.fullmatch(checksum):
        raise Denied("Invalid publication branch history")
    return stat_value, count, checksum


def _validate_history_transition(value, publication_id):
    """Validate one exact pending branch-archive replacement proof."""
    fields = {"schema", "publication_id", "kind", "receipt_sha256", "retired_sha256",
              "branch", "old_stat", "old_count", "old_digest", "new_count", "new_digest"}
    if (not isinstance(value, dict) or set(value) != fields
            or type(value["schema"]) is not int
            or value["schema"] != HISTORY_TRANSITION_SCHEMA
            or value["publication_id"] != publication_id
            or value["kind"] not in ("external", "receipt")):
        raise Denied("Invalid publication history transition")
    if (not isinstance(publication_id, str) or not DIGEST.fullmatch(publication_id)
            or not isinstance(value["receipt_sha256"], str)
            or not DIGEST.fullmatch(value["receipt_sha256"])
            or not isinstance(value["retired_sha256"], str)
            or not DIGEST.fullmatch(value["retired_sha256"])):
        raise Denied("Invalid publication history transition")
    check_branch(value["branch"])
    if (not isinstance(value["old_stat"], list) or len(value["old_stat"]) != 4
            or any(type(part) is not int for part in value["old_stat"])):
        raise Denied("Invalid publication history transition")
    if (type(value["old_count"]) is not int or value["old_count"] < 1
            or type(value["new_count"]) is not int
            or value["new_count"] != value["old_count"]
            or not isinstance(value["old_digest"], str)
            or not DIGEST.fullmatch(value["old_digest"])
            or not isinstance(value["new_digest"], str)
            or not DIGEST.fullmatch(value["new_digest"])):
        raise Denied("Invalid publication history transition")
    return value


def _create_pending_record(publication_id, history_transition=None):
    """Bind a pending create to its only permitted archive transition, if any."""
    if not isinstance(publication_id, str) or not DIGEST.fullmatch(publication_id):
        raise Denied("Invalid pending publication ID")
    if history_transition is not None:
        _validate_history_transition(history_transition, publication_id)
    payload = {"schema": CREATE_PENDING_SCHEMA, "publication_id": publication_id,
               "history_transition": history_transition}
    return {**payload, "checksum": digest(canonical(payload))}


def _read_create_pending(store):
    """Read one exact pending-create record or return absence."""
    directory, _, _ = _key_index_paths(store)
    path = directory / CREATE_PENDING_FILE
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise Denied(f"Unavailable {CREATE_PENDING_PATH}") from exc
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise Denied(f"Invalid {CREATE_PENDING_PATH}")
    try:
        value = loads_finite(safe_read(directory, path.name, RECORD_BYTES))
    except (Denied, LimitExceeded, OSError, ValueError, RecursionError) as exc:
        raise Denied(f"Invalid {CREATE_PENDING_PATH}") from exc
    try:
        if (not isinstance(value, dict)
                or set(value) != {"schema", "publication_id", "history_transition", "checksum"}
                or type(value["schema"]) is not int
                or value["schema"] != CREATE_PENDING_SCHEMA
                or not isinstance(value["checksum"], str)
                or value["checksum"] != digest(canonical(
                    {key: part for key, part in value.items() if key != "checksum"}))):
            raise Denied("Invalid publication create pending")
        _create_pending_record(value["publication_id"], value["history_transition"])
    except (Denied, LimitExceeded, KeyError, TypeError, ValueError, RecursionError) as exc:
        raise Denied(f"Invalid {CREATE_PENDING_PATH}") from exc
    return value


def _clear_create_pending(store, publication_id):
    """Remove only this writer's pending record and make the removal durable."""
    directory, _, _ = _key_index_paths(store)
    pending = _read_create_pending(store)
    if pending is not None:
        if pending["publication_id"] != publication_id:
            raise Denied(f"Changed {CREATE_PENDING_PATH}")
        (directory / CREATE_PENDING_FILE).unlink()
    sync_dir(directory)


def _summary(record: dict) -> dict:
    """Project one validated receipt onto its caller-visible fields."""
    summary = {k: record[k] for k in ("publication_id", "op", "branch", "published_sha",
                                     "code_digest", "approval", "source_commit", "run",
                                     *PROJECTION_KEYS)}
    if "recorded_at" in record:
        summary["recorded_at"] = record["recorded_at"]
    if "snapshot_id" in record:
        summary["snapshot_id"] = record["snapshot_id"]
    if "branch_parent" in record:
        summary["branch_parent"] = record["branch_parent"]
    return summary


_KEY_ENTRY_FIELDS = {
    "publication_id", "kind", "sha256", "order", "branch", "code_digest",
    "published_sha", "snapshot_id",
}
#: Exact fields of a compact branch-history record: the key-index witness
#: fields plus the caller-visible summary needed to serve branch pages and
#: preserve exact lineage after the full receipt payload is reclaimed.
_HISTORY_REQUIRED_FIELDS = {
    "publication_id", "kind", "sha256", "order", "branch", "code_digest",
    "published_sha", "snapshot_id", "op", "approval", "source_commit", "run",
    *PROJECTION_KEYS,
}
_HISTORY_OPTIONAL_FIELDS = {"recorded_at", "branch_parent"}
#: Bound one history line; one receipt record is bounded by RECORD_BYTES.
_HISTORY_LINE_BYTES = 32768


def _history_record(record: dict, kind: str, raw: bytes) -> dict:
    """Build the durable compact history record witnessing one receipt."""
    entry = {"publication_id": record["publication_id"], "kind": kind,
             "sha256": digest(raw), **_index_metadata(record)}
    for key, value in _summary(record).items():
        if key not in entry:
            entry[key] = value
    return entry


def _history_summary(entry: dict) -> dict:
    """Project one validated history record onto its caller-visible fields."""
    summary = {k: entry[k] for k in ("publication_id", "op", "branch", "published_sha",
                                     "code_digest", "approval", "source_commit", "run",
                                     *PROJECTION_KEYS)}
    if "recorded_at" in entry:
        summary["recorded_at"] = entry["recorded_at"]
    if entry["snapshot_id"] is not None:
        summary["snapshot_id"] = entry["snapshot_id"]
    if "branch_parent" in entry:
        summary["branch_parent"] = entry["branch_parent"]
    return summary


def _history_entry(entry: dict) -> dict:
    """Project a history record onto its key-index witness fields."""
    return {k: entry[k] for k in ("publication_id", "kind", "sha256", "order", "branch",
                                  "code_digest", "published_sha", "snapshot_id")}


def _history_matches_entry(entry: dict, index_entry: dict) -> bool:
    """Whether a history record carries the exact witness of a live receipt."""
    return all(entry[field] == index_entry[field]
               for field in ("publication_id", "kind", "sha256", "order", "branch",
                             "code_digest", "published_sha", "snapshot_id"))


def _validate_history_fields(entry: dict) -> None:
    """Validate summary and lineage fields of one history record."""
    from mizu_development.vcs_branches import PUBLISH_OPS
    kind = entry["kind"]
    op = entry["op"]
    if not isinstance(op, str) or not op:
        raise Denied("Invalid publication branch history")
    if kind == "external":
        if op != EXTERNAL_OP:
            raise Denied("Invalid publication branch history")
        _reference(entry["approval"], "approval")
        if entry["run"] is not None:
            _reference(entry["run"], "run")
        if entry["source_commit"] is not None and (
                not isinstance(entry["source_commit"], str)
                or not SHA.fullmatch(entry["source_commit"])):
            raise Denied("Invalid publication branch history")
        if "recorded_at" not in entry or not _timestamp(entry["recorded_at"]):
            raise Denied("Invalid publication branch history")
        if entry["order"] != _timestamp_order(entry["recorded_at"]):
            raise Denied("Invalid publication branch history")
    else:
        if op not in PUBLISH_OPS:
            raise Denied("Invalid publication branch history")
        identifier(entry["approval"])
        identifier(entry["run"])
        if (not isinstance(entry["source_commit"], str)
                or not SHA.fullmatch(entry["source_commit"])):
            raise Denied("Invalid publication branch history")
        if "recorded_at" in entry or entry["order"] != 0:
            raise Denied("Invalid publication branch history")
    _check_projection(entry["projection_schema"], entry["projection_algorithm"],
                      entry["projection_digest"])
    check_branch(entry["branch"])
    if "branch_parent" in entry:
        _check_branch_parent(entry["branch_parent"])


def source_commit(workspace: Path, *, timeout: int, cancel=lambda: False) -> str:
    """Read only this workspace's Git HEAD commit, never a remote/parent ref."""
    env = {key: value for key, value in os.environ.items()
           if not key.startswith("GIT_")}
    env["GIT_NO_LAZY_FETCH"] = "1"
    result = process.run(
        ["git", "--git-dir=.git", "rev-parse", "--verify", "HEAD^{commit}"],
        cwd=workspace, env=env, timeout=timeout, maximum=4096, cancel=cancel)
    sha = result.stdout.strip()
    if result.reason != "exited" or result.exit_code != 0 or not SHA.fullmatch(sha):
        raise Denied("Publication requires a valid local workspace Git HEAD commit")
    return sha


#: Bound on one ancestry question asked of the operator's repository.
ANCESTRY_TIMEOUT = 60


def repository_ancestors(repository: Path, descendant: str, candidates: set[str], *,
                         timeout: float = ANCESTRY_TIMEOUT,
                         maximum: int = 524288) -> set[str]:
    """Return candidate commits proven reachable from one exact descendant.

    Pairwise ``merge-base --is-ancestor`` queries avoid materializing the full
    commit history. Only a real ``.git`` directory is used; grafts, alternate
    stores and common-directory redirection make the graph unknown. Lazy fetch
    and replacement objects are disabled. Missing objects, a shared time bound,
    or any other Git error
    leave the affected ancestry unproven rather than guessing.
    """
    repository = Path(repository)
    try:
        wanted = set(candidates)
    except TypeError as exc:
        raise Denied("Cannot establish commit ancestry in the given repository") from exc
    if (not isinstance(descendant, str) or not SHA.fullmatch(descendant)
            or any(not isinstance(sha, str) or not SHA.fullmatch(sha) for sha in wanted)
            or type(maximum) is not int or maximum <= 0
            or not isinstance(timeout, (int, float)) or isinstance(timeout, bool)
            or not math.isfinite(timeout) or timeout <= 0):
        raise Denied("Cannot establish commit ancestry in the given repository")
    if not wanted:
        return set()

    def safe_directory(path: Path, *, required: bool) -> bool:
        try:
            info = path.lstat()
        except FileNotFoundError:
            return not required
        except OSError:
            return False
        return (stat.S_ISDIR(info.st_mode)
                and not getattr(info, "st_file_attributes", 0) & 0x400)

    git_dir = repository / ".git"
    objects = git_dir / "objects"
    git_info = git_dir / "info"
    object_info = objects / "info"
    if not all((safe_directory(repository, required=True),
                safe_directory(git_dir, required=True),
                safe_directory(objects, required=True),
                safe_directory(git_info, required=False),
                safe_directory(object_info, required=False))):
        raise Denied("Cannot establish commit ancestry in the given repository")
    # Grafts and a common-dir redirect can invent parent links; alternates can
    # source objects from another store. None proves ancestry for this workspace.
    for override in (git_info / "grafts", object_info / "alternates",
                     git_dir / "commondir"):
        try:
            override.lstat()
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise Denied("Cannot establish commit ancestry in the given repository") from exc
        raise Denied("Cannot establish commit ancestry in the given repository")

    deadline = monotonic() + timeout
    proven = set()
    for candidate in sorted(wanted):
        remaining = deadline - monotonic()
        if remaining <= 0:
            break
        try:
            contains = repository_contains(
                repository, timeout=remaining, maximum=maximum)
            if contains(candidate, descendant):
                proven.add(candidate)
        except (Denied, OSError, TypeError, ValueError):
            # A missing object or timed-out pair proves nothing. Other
            # candidates may still be decidable within the shared deadline.
            continue
    return proven


def repository_contains(repository: Path, *, timeout: float = ANCESTRY_TIMEOUT,
                        maximum: int = 4096):
    """Return a bounded predicate for exact local Git ancestry questions.

    ``git merge-base --is-ancestor`` exits 0 when the first commit is
    reachable from the second and 1 when it is not (git-merge-base(1)); any
    other outcome is undecidable. The caller may narrow the process timeout
    and output bound to fit a shared budget. Ambient Git configuration, lazy
    fetch, replacements and commit-graph acceleration are disabled.
    """
    repository = Path(repository)
    if (type(maximum) is not int or maximum <= 0
            or not isinstance(timeout, (int, float)) or isinstance(timeout, bool)
            or not math.isfinite(timeout) or timeout <= 0):
        raise Denied("Cannot establish commit ancestry in the given repository")
    env = {key: value for key, value in os.environ.items()
           if not key.startswith("GIT_")}
    env.update({"GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
                "GIT_TERMINAL_PROMPT": "0", "GIT_NO_LAZY_FETCH": "1",
                "GIT_NO_REPLACE_OBJECTS": "1", "GIT_ALLOW_PROTOCOL": ""})

    def contains(ancestor: str, descendant: str) -> bool:
        if (not isinstance(ancestor, str) or not SHA.fullmatch(ancestor)
                or not isinstance(descendant, str) or not SHA.fullmatch(descendant)):
            raise Denied("Cannot establish commit ancestry in the given repository")
        try:
            result = process.run(
                ["git", "-c", "core.commitGraph=false", "--no-replace-objects",
                 "merge-base", "--is-ancestor", ancestor, descendant],
                cwd=repository, env=env, timeout=timeout, maximum=maximum)
        except OSError as exc:
            raise Denied("Cannot establish commit ancestry in the given repository") from exc
        if result.reason != "exited" or result.exit_code not in (0, 1):
            raise Denied("Cannot establish commit ancestry in the given repository")
        return result.exit_code == 0

    return contains


class Publication:
    def __init__(self, project_root: Path, source: str, code_digest: str,
                 branch: str, op: str, projection: dict | None = None, *, queues=()):
        """Bind one publication to a whole capture plus its public projection.

        Schema: ``projection`` must be a ``{"schema", "algorithm", "digest"}``
        identity from ``mizu.distribution.public_source_identity`` for a
        schema-3 intent. Missing projections are refused before any write;
        unprojected records are refused on read.
        The publication ID digests the whole identity, so the receipt ID
        binds the projection; the projection digest is never a code digest.
        Failure: ``Denied``.
        """
        from mizu_development.vcs_branches import PUBLISH_OPS
        check_branch(branch)
        if op not in PUBLISH_OPS:
            raise Denied("vcs_publish cannot publish this operation")
        if not isinstance(source, str) or not SHA.fullmatch(source):
            raise Denied("Invalid source commit for publication")
        if not isinstance(code_digest, str) or not DIGEST.fullmatch(code_digest):
            raise Denied("Invalid code digest for publication")
        self.identity = {"source_commit": source, "code_digest": code_digest,
                         "branch": branch, "op": op}
        if not isinstance(projection, dict) or set(projection) != {"schema", "algorithm", "digest"}:
            raise Denied("Invalid projection identity for publication")
        _check_projection(projection["schema"], projection["algorithm"], projection["digest"])
        self.identity = {**self.identity,
                         "projection_schema": projection["schema"],
                         "projection_algorithm": projection["algorithm"],
                         "projection_digest": projection["digest"]}
        self.id = digest(canonical(self.identity))
        self.queues = queues
        self.root = project_root / "evidence" / "publications"

    @property
    def schema(self) -> int:
        """Record schema of all new publication intents."""
        return PROJECTION_SCHEMA

    def _check_directories(self) -> None:
        # Match the portable safe-FS screening, including Windows reparse
        # points. This rejects static unsafe components; it does not pin the
        # directories against concurrent replacement between check and use.
        for path in (self.root.parent.parent, self.root.parent, self.root):
            try:
                info = path.lstat()
            except FileNotFoundError:
                continue
            if (not stat.S_ISDIR(info.st_mode)
                    or getattr(info, "st_file_attributes", 0) & 0x400):
                raise Denied("Unsafe publication evidence directory")

    @property
    def lock(self) -> Path:
        # This stable synchronization inode is created before intent/receipt
        # writes and deliberately remains after failures; its existence is not
        # publication evidence. Screen before the lock helper creates it.
        self._check_directories()
        return self.root / (self.id + ".lock")

    def path(self, kind: str) -> Path:
        return self.root / (self.id + "." + kind + ".json")

    def _read_raw(self, kind: str, observed: dict | None = None) -> bytes | None:
        """Return one bounded no-follow byte read, or absence.

        ``observed`` carries ``(raw, sha256)`` already checked against the
        writer's key index; reusing it avoids a second read whose bytes could
        differ from the indexed witness.
        """
        if observed is not None and kind in observed:
            return observed[kind][0]
        try:
            self.path(kind).lstat()
        except FileNotFoundError:
            return None
        return safe_read(self.root, self.path(kind).name, RECORD_BYTES)

    def _read(self, kind: str) -> dict | None:
        raw = self._read_raw(kind)
        if raw is None:
            return None
        return _parse_record(raw, kind, self.id)

    def _write(self, kind: str, record: dict) -> None:
        self._check_directories()
        write_json(self.path(kind), record, exclusive=True)
        # atomic_write syncs the record's directory; also retain any newly
        # created evidence/publications ancestors before external dispatch.
        sync_dir(self.root.parent)
        sync_dir(self.root.parent.parent)

    @classmethod
    def read_receipt(cls, project_root: Path, publication_id: str) -> dict:
        """Read and validate one completed receipt by its stable ID.

        This bounded no-follow read raises ``MissingPublicationReceipt`` when
        receipt bytes are absent and its ``MissingPublicationPrerequisite``
        subtype when product intent or dispatch is absent. Malformed or conflicting
        evidence remains ``Denied``; nothing is reconstructed from a branch head.
        Repeated
        reads of unchanged bytes reuse the bounded validation cache of
        ``_validated_receipt``; metadata changes alone never authorize reuse.
        """
        return cls._validated_receipt(
            cls._receipt_store_for_id(project_root, publication_id), publication_id)

    @classmethod
    def _validated_receipt(cls, store, publication_id: str,
                           observed: dict | None = None) -> dict:
        """Validate one receipt from the exact bounded byte reads.

        ``observed`` maps a component kind to ``(raw, sha256)`` from a read
        already checked against the writer's key index by ``receipt_for_key``.
        It replaces that read rather than reading twice, so the index witness,
        the cache key and the validated record describe one set of bytes.

        The process-local cache is keyed by the store root, the publication ID
        and the SHA-256 of every byte read used for validation. An external
        receipt is one bounded file, so its key is exactly
        ``(root, publication_id, sha256)``. The product receipt binds three
        independent files (intent, dispatch, receipt); one digest cannot name
        them, so the key holds one digest per component in validation order.
        Neither a stat, an mtime nor a directory name is a cache input.
        Entries are bounded, never cache failures, and are returned as copies;
        any changed byte misses and is parsed and validated afresh.
        """
        store._check_directories()
        raws = {kind: store._read_raw(kind, observed)
                for kind in ("intent", "dispatch", "receipt")}
        if raws["receipt"] is None:
            raws["external"] = store._read_raw("external", observed)
        key_parts = tuple(
            (kind, observed[kind][1] if observed is not None and kind in observed
             else digest(raws[kind]))
            for kind in ("intent", "dispatch", "receipt", "external")
            if raws.get(kind) is not None)
        key = (str(store.root), publication_id, key_parts)
        with _VALIDATED_RECEIPTS_LOCK:
            cached = _VALIDATED_RECEIPTS.get(key)
            if cached is not None:
                _VALIDATED_RECEIPTS.move_to_end(key)
                return deepcopy(cached)
        if raws.get("external") is not None:
            if any(raws.get(kind) is not None for kind in ("intent", "dispatch", "receipt")):
                raise Denied(f"Conflicting publication evidence: {publication_id}")
            external = _parse_record(raws["external"], "external", publication_id)
            validated = _external_record(external, publication_id)
        else:
            def parse(kind):
                return (_parse_record(raws[kind], kind, publication_id)
                        if raws[kind] is not None else None)
            intent = parse("intent")
            dispatched = parse("dispatch")
            receipt = parse("receipt")
            if intent is not None:
                _check_product_binding(intent, publication_id)
            if dispatched is not None and dispatched != {"publication_id": publication_id}:
                raise Denied(f"Invalid publication dispatch marker: {publication_id}")
            if receipt is None:
                raise MissingPublicationReceipt(
                    f"Publication receipt unavailable or unresolved: {publication_id}")
            if intent is None:
                # Validate all structure and the receipt's self-bound identity;
                # this is not a reconstructed intent or a usable proof.
                _check_product_binding(receipt, publication_id, receipt=True)
            else:
                _check_product_receipt(intent, receipt)
            if intent is None or dispatched is None:
                missing = ", ".join(name for name, value in
                                     (("intent", intent), ("dispatch", dispatched))
                                     if value is None)
                raise MissingPublicationPrerequisite(
                    f"Publication receipt prerequisites missing ({missing}): {publication_id}",
                    partial_receipt=deepcopy(receipt))
            validated = receipt
        with _VALIDATED_RECEIPTS_LOCK:
            _VALIDATED_RECEIPTS[key] = deepcopy(validated)
            _VALIDATED_RECEIPTS.move_to_end(key)
            while len(_VALIDATED_RECEIPTS) > RECEIPT_VALIDATION_CACHE_LIMIT:
                _VALIDATED_RECEIPTS.popitem(last=False)
        return validated

    def prepare(self, approval: str, run: str) -> tuple[dict, dict | None]:
        """Reuse intent/receipt; refuse any uncertain prior dispatch."""
        self._check_directories()
        intent = self._read("intent")
        receipt = self._read("receipt")
        dispatched = self._read("dispatch")
        if intent is None:
            if receipt is not None or dispatched is not None:
                raise Denied(f"Missing publication intent: {self.id}")
            intent = {**self.identity, "schema": self.schema, "publication_id": self.id,
                      "approval": identifier(approval), "run": identifier(run)}
            self._write("intent", intent)
        expected = {**self.identity, "schema": self.schema, "publication_id": self.id}
        if (set(intent) != set(expected) | {"approval", "run"}
                or any(intent.get(key) != value for key, value in expected.items())):
            raise Denied(f"Publication intent mismatch: {self.id}")
        identifier(intent["approval"])
        identifier(intent["run"])
        if dispatched is not None and dispatched != {"publication_id": self.id}:
            raise Denied(f"Invalid publication dispatch marker: {self.id}")
        if receipt is not None:
            if dispatched is None:
                raise Denied(f"Invalid publication receipt: {self.id}")
            _check_product_receipt(intent, receipt)
            # A previous caller may have failed at directory fsync after the
            # receipt rename. Re-establish durability before acknowledging it.
            sync_dir(self.root)
            sync_dir(self.root.parent)
            sync_dir(self.root.parent.parent)
            return intent, receipt
        if dispatched is not None:
            raise Denied(f"Publication outcome unresolved; already dispatched: {self.id}")
        if intent["approval"] != identifier(approval):
            raise Denied(f"Publication approval mismatch: {self.id}")
        return intent, None

    def mark_dispatch(self) -> None:
        self._write("dispatch", {"publication_id": self.id})

    @classmethod
    def record_external(cls, project_root: Path, *, branch: str, published_sha: str,
                        code_digest: str, approval: str, source_commit: str | None = None,
                        run: str | None = None, projection: dict | None = None,
                        lineage=None, lineage_target=None, queues=(),
                        snapshot_id: str | None = None, snapshots=None,
                        branch_parent=_UNSET,
                        policy: EvidenceBounds | None = None) -> dict:
        """Record one operator-run publication as a durable receipt.

        The publisher pushes outside the product, then records what it
        published. Schema: branch (ref name), published SHA (40 or 64 hex),
        code digest (64 hex, always the whole capture), an approval reference,
        an optional source commit and an optional run reference; the record
        carries schema 3, the operation ``external``, the publication ID and
        the recording time. ``projection`` must be a ``{"schema", "algorithm",
        "digest"}`` public-source identity. The publication ID binds that
        projection, so a filtered tree is never recorded as an exact
        whole-snapshot match. Missing projections are refused before any
        write; unprojected receipts are refused on read and never converted.
        An optional ``lineage`` observation uses the same bounded shape as
        the product path and must bind the published SHA; when present the
        receipt carries schema 4 with exactly the schema-3 fields plus
        ``lineage``, otherwise schema 3 with no lineage. When
        ``lineage_target`` (the configured promotion descriptor) is required
        to persist lineage; the observation is bound to that descriptor and
        must match it. Unbound adapter observations are refused instead of
        becoming durable facts. Lineage never enters the publication ID. A
        receipt without lineage stays unknown.
        With ``snapshot_id``, schema 5 also binds that exact stored manifest to
        the code digest and includes the ID in the publication identity. The
        binding is checked under snapshot GC exclusion, even on replay. The
        manifest need not still be in rolling history. Unbound receipts keep
        the existing identity: operation, branch, code digest, SHA, projection.
        ``branch_parent`` asserts the receipt's place on its branch: the
        earlier publication ID this one contains, or None for a new line. It
        must name an existing receipt on the same branch, stays outside the
        identity, and an unasserted receipt reads as an unknown line.
        Bounds: 8 KiB record, 256 characters per
        reference, lineage JSON at most 4096 UTF-8 bytes. Trust: the operator
        asserts this content; the product never infers a published SHA or
        ancestry from a branch head. Retry: none; the write is create-only
        and an identical request replays the stored record, a conflicting
        one (including a differing lineage) is refused. Failure: ``Denied``
        for invalid input or a conflicting receipt.
        """
        policy = policy if policy is not None else EvidenceBounds()
        check_branch(branch)
        if not isinstance(published_sha, str) or not SHA.fullmatch(published_sha):
            raise Denied("Invalid published SHA for external publication")
        if not isinstance(code_digest, str) or not DIGEST.fullmatch(code_digest):
            raise Denied("Invalid code digest for external publication")
        if source_commit is not None and (not isinstance(source_commit, str)
                                          or not SHA.fullmatch(source_commit)):
            raise Denied("Invalid source commit for external publication")
        if branch_parent is not _UNSET:
            _check_branch_parent(branch_parent)
            cls._check_contained_parent(project_root, branch, branch_parent)
        approval = _reference(approval, "approval")
        if run is not None:
            run = _reference(run, "run")
        identity = {"op": EXTERNAL_OP, "branch": branch, "code_digest": code_digest,
                    "published_sha": published_sha}
        if not isinstance(projection, dict) or set(projection) != {"schema", "algorithm", "digest"}:
            raise Denied("Invalid projection identity for external publication")
        _check_projection(projection["schema"], projection["algorithm"], projection["digest"])
        extra = {"projection_schema": projection["schema"],
                 "projection_algorithm": projection["algorithm"],
                 "projection_digest": projection["digest"]}
        identity = {**identity, **extra}
        if snapshot_id is not None:
            _check_snapshot_id(snapshot_id)
            identity["snapshot_id"] = snapshot_id
        validated = None
        if lineage is not None:
            target = lineage_module.check_target(lineage_target)
            if target is None:
                raise Denied("A configured lineage target is required for external publication")
            validated = lineage_module.bind(lineage, published_sha, target)
            if validated is None:
                raise Denied("Invalid lineage observation for external publication")
        compared = ("branch", "published_sha", "code_digest", "approval",
                    "source_commit", "run", *PROJECTION_KEYS, "lineage", "snapshot_id")
        publication_id = digest(canonical(identity))
        store = cls.__new__(cls)
        store.id = publication_id
        store.root = Path(project_root) / "evidence" / "publications"
        store.queues = queues
        store.identity = identity
        schema = PROJECTION_SCHEMA if validated is None else EXTERNAL_LINEAGE_SCHEMA
        record = {**identity, "schema": schema, "publication_id": publication_id,
                  "approval": approval, "source_commit": source_commit, "run": run,
                  "recorded_at": now()}
        if validated is not None:
            record["lineage"] = validated
        if snapshot_id is not None:
            record["schema"] = EXTERNAL_SNAPSHOT_SCHEMA
        if branch_parent is not _UNSET:
            record["branch_parent"] = branch_parent
        with kernel_lock(Path(project_root) / "locks" / "publication.lock"):
            if snapshot_id is not None:
                snapshots = snapshots if snapshots is not None else _snapshot_store(project_root)
                if snapshots.root != Path(project_root):
                    raise Denied("Invalid publication snapshot store")
                _check_snapshot_binding(snapshots, record)
            return cls._commit_external(store, record, policy, compared)

    @classmethod
    def retired_entry(cls, project_root, publication_id):
        """Exact witness of a reclaimed receipt and its verified empty CI proof."""
        store = cls._receipt_store_for_id(project_root, publication_id)
        for kind in ("external", "receipt"):
            try:
                info = (store.root / _receipt_file_name(publication_id, kind)).lstat()
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise Denied("Invalid publication retirement") from exc
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise Denied("Invalid publication retirement")
            # A deterministic ID may be written again after its old payload
            # was retired. Its old empty-CI witness cannot speak for a live
            # receipt generation.
            return None
        return cls._retired_entry_on_disk(project_root, publication_id)

    @classmethod
    def _retired_entry_on_disk(cls, project_root, publication_id):
        """Read a retirement witness even while a replacement receipt is live."""
        store = cls._receipt_store_for_id(project_root, publication_id)
        directory, _, _ = _key_index_paths(store)
        path = directory / "retired" / (publication_id + ".json")
        try:
            path.lstat()
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise Denied("Invalid publication retirement") from exc
        try:
            value = loads_finite(safe_read(directory, "retired/" + path.name, RECORD_BYTES))
        except (Denied, LimitExceeded, OSError, ValueError, RecursionError) as exc:
            raise Denied("Invalid publication retirement") from exc
        if not isinstance(value, dict) or value.pop("checksum", None) != digest(canonical(value)):
            raise Denied("Invalid publication retirement")
        cls._validate_entries([value])
        if set(value) != _KEY_ENTRY_FIELDS or value["publication_id"] != publication_id:
            raise Denied("Invalid publication retirement")
        return value

    @classmethod
    def _line_assertion_record(cls, store, publication_id):
        """Read and validate one assertion independently of its receipt generation."""
        directory, _, _ = _key_index_paths(store)
        name = publication_id + ".json"
        path = directory / BRANCH_LINE_ASSERTIONS_DIR / name
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise Denied("Unavailable publication line assertion") from exc
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise Denied("Invalid publication line assertion")
        try:
            raw = safe_read(directory, f"{BRANCH_LINE_ASSERTIONS_DIR}/{name}", RECORD_BYTES)
            value = loads_finite(raw)
        except (Denied, LimitExceeded, OSError, ValueError, RecursionError) as exc:
            raise Denied("Invalid publication line assertion") from exc
        fields = {"schema", "publication_id", "receipt_sha256", "branch_parent"}
        if (not isinstance(value, dict) or set(value) != fields | {"checksum"}
                or type(value["schema"]) is not int
                or value["schema"] != BRANCH_LINE_ASSERTION_SCHEMA
                or value["publication_id"] != publication_id
                or not isinstance(value["receipt_sha256"], str)
                or not DIGEST.fullmatch(value["receipt_sha256"])
                or not isinstance(value["checksum"], str)
                or value["checksum"] != digest(canonical({key: value[key] for key in fields}))
                or canonical(value) != raw):
            raise Denied("Invalid publication line assertion")
        _check_branch_parent(value["branch_parent"])
        return value

    @classmethod
    def _read_line_assertion(cls, store, entry):
        """Read one atomic retrospective assertion bound to exact receipt bytes."""
        value = cls._line_assertion_record(store, entry["publication_id"])
        if value is None:
            return _UNSET
        if value["receipt_sha256"] == entry["sha256"]:
            return value["branch_parent"]
        retired = cls._retired_entry_on_disk(
            store.root.parent.parent, entry["publication_id"])
        if retired is not None and retired["sha256"] == value["receipt_sha256"]:
            return _UNSET
        try:
            current_path = store.root / _receipt_file_name(
                entry["publication_id"], entry["kind"])
            current = safe_read(store.root, current_path.name, RECORD_BYTES)
        except FileNotFoundError:
            current = None
        except (Denied, LimitExceeded, OSError) as exc:
            raise Denied("Unavailable publication receipt") from exc
        if current is not None and digest(current) == value["receipt_sha256"]:
            return _UNSET
        raise Denied("Publication line assertion disagrees with receipt")

    @classmethod
    def _write_line_assertion(cls, store, entry, branch_parent):
        """Create one assertion, replacing only a witnessed retired generation."""
        directory, _, _ = _key_index_paths(store)
        parent = _check_branch_parent(branch_parent)
        path = directory / BRANCH_LINE_ASSERTIONS_DIR / (entry["publication_id"] + ".json")
        existing = cls._line_assertion_record(store, entry["publication_id"])
        if existing is not None:
            if existing["receipt_sha256"] == entry["sha256"]:
                if existing["branch_parent"] != parent:
                    raise Denied("Conflicting publication line assertions")
                return
            if cls._read_line_assertion(store, entry) is not _UNSET:
                raise Denied("Conflicting publication line assertions")
            path.unlink()
            sync_dir(path.parent)
        payload = {"schema": BRANCH_LINE_ASSERTION_SCHEMA,
                   "publication_id": entry["publication_id"],
                   "receipt_sha256": entry["sha256"],
                   "branch_parent": parent}
        record = {**payload, "checksum": digest(canonical(payload))}
        write_json(path, record, exclusive=True)

    @classmethod
    def _finish_reexposure(cls, store, entry, history_transition=None):
        """Reclaim old receipt evidence only after its replacement index commits."""
        if entry is None and history_transition is None:
            return
        if entry is not None:
            publication_id = entry["publication_id"]
            retired_sha256, kind = entry["sha256"], entry["kind"]
        else:
            publication_id = history_transition["publication_id"]
            retired_sha256, kind = history_transition["retired_sha256"], history_transition["kind"]
        if history_transition is not None:
            if (history_transition["publication_id"] != publication_id
                    or history_transition["retired_sha256"] != retired_sha256
                    or history_transition["kind"] != kind
                    or (entry is not None and entry["branch"] != history_transition["branch"])):
                raise Denied("Invalid publication history transition")
        try:
            raw = safe_read(store.root, _receipt_file_name(publication_id, kind), RECORD_BYTES)
        except FileNotFoundError:
            raw = None
        except (Denied, LimitExceeded, OSError) as exc:
            raise Denied("Unavailable publication receipt") from exc
        if (history_transition is not None
                and (raw is None or digest(raw) != history_transition["receipt_sha256"])):
            raise Denied("Invalid publication history transition")
        assertion = cls._line_assertion_record(store, publication_id)
        if assertion is not None and (raw is None or digest(raw) != assertion["receipt_sha256"]):
            if assertion["receipt_sha256"] != retired_sha256:
                raise Denied("Publication line assertion disagrees with receipt")
            directory, _, _ = _key_index_paths(store)
            path = directory / BRANCH_LINE_ASSERTIONS_DIR / (publication_id + ".json")
            path.unlink()
            sync_dir(path.parent)
        directory, _, _ = _key_index_paths(store)
        path = directory / "retired" / (publication_id + ".json")
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        sync_dir(path.parent)

    @classmethod
    def _summary_with_line_assertion(cls, store, entry, summary):
        """Overlay retrospective lineage while refusing two competing assertions."""
        assertion = cls._read_line_assertion(store, entry)
        if "branch_parent" in summary:
            if assertion is not _UNSET:
                raise Denied("Conflicting publication line assertions")
        elif assertion is not _UNSET:
            summary["branch_parent"] = assertion
        return summary

    @classmethod
    def _check_contained_parent(cls, project_root, branch, branch_parent):
        """Refuse an asserted parent that is absent or on another branch.

        A line names an earlier publication of the same branch; a parent the
        store cannot read would make the line unfollowable while looking
        asserted. An archived parent witness preserves an exact line after the
        parent's full receipt payload is reclaimed. ``None`` asserts a line
        start and needs no parent.
        """
        if branch_parent is None:
            return
        try:
            parent = cls.read_receipt(project_root, branch_parent)
        except MissingPublicationReceipt:
            entry = cls.retired_entry(project_root, branch_parent)
            if entry and entry["branch"] == branch:
                return
            raise
        if parent["branch"] != branch:
            raise Denied("Branch parent names another branch")

    @classmethod
    def _commit_external(cls, store, record, policy, compared):
        publication_id = store.id
        before_stamp = _directory_stamp(store.root)
        with kernel_lock(store.lock):
            try:
                existing = store._read("external")
            except LimitExceeded as exc:
                # An unreadable or oversized record is a refusal, never a
                # silent overwrite of a receipt the product cannot read.
                raise Denied(f"Invalid external publication receipt: {publication_id}") from exc
            if existing is not None:
                stored = _external_record(existing, publication_id)
                if ("branch_parent" in record
                        and stored.get("branch_parent") != record["branch_parent"]):
                    raise Denied(f"Conflicting external publication receipt: {publication_id}")
                if any(stored.get(key) != record.get(key) for key in compared):
                    raise Denied(f"Conflicting external publication receipt: {publication_id}")
                cls._update_key_index(store, stored, "external", policy, before_stamp)
                return stored
            cls._write_with_key_index(store, record, "external", policy, before_stamp)
        return record

    @classmethod
    def _receipt_store(cls, project_root):
        """Build the bounded, directory-checked store shared by receipt scans."""
        store = cls.__new__(cls)
        store.id = ""
        store.root = Path(project_root) / "evidence" / "publications"
        store.identity = None
        store._check_directories()
        return store

    @classmethod
    def _receipt_store_for_id(cls, project_root, publication_id):
        """Build a checked store for one receipt ID."""
        if not isinstance(publication_id, str) or not DIGEST.fullmatch(publication_id):
            raise Denied("Invalid publication ID")
        store = cls._receipt_store(project_root)
        store.id = publication_id
        return store

    @staticmethod
    def _read_inventory(path, store, policy):
        """Read one current publication inventory with a shared schema bound."""
        label = ("publication branch heads" if path.name == BRANCH_HEADS_FILE
                 else "publication key index")
        try:
            path.lstat()
        except FileNotFoundError:
            # Intent and dispatch records can predate the first receipt.
            try:
                with os.scandir(store.root) as names:
                    for count, entry in enumerate(names, 1):
                        if count > policy.name_processing_limit:
                            raise Denied("publication_evidence.name_processing_limit exceeded")
                        if MALFORMED_RECEIPT_NAME.search(entry.name):
                            raise ObsoletePublicationKeyIndex(f"Missing {label}: {path.name}")
            except FileNotFoundError:
                pass
            return None
        try:
            raw = safe_read(path.parent, path.name, KEY_INDEX_BYTES)
        except LimitExceeded as exc:
            raise Denied(f"{label} exceeds KEY_INDEX_BYTES capacity") from exc
        try:
            value = loads_finite(raw)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise Denied(f"Invalid {label}") from exc
        if not isinstance(value, dict) or type(value.get("schema")) is not int:
            raise Denied(f"Invalid {label}")
        if value["schema"] != KEY_INDEX_SCHEMA:
            raise ObsoletePublicationKeyIndex(
                f"Unsupported {label} schema {value['schema']}; "
                f"expected {KEY_INDEX_SCHEMA}")
        return value

    @classmethod
    def _read_key_index(cls, store, policy):
        _, path, _ = _key_index_paths(store)
        value = cls._read_inventory(path, store, policy)
        if value is None:
            return None
        try:
            return cls._validate_key_index(value)
        except Denied as exc:
            raise _InvalidCurrentIndex(str(exc)) from exc

    @staticmethod
    def _validate_entries(entries):
        if not isinstance(entries, list):
            raise Denied("Invalid publication key index")
        fields = _KEY_ENTRY_FIELDS
        entry_ids = {}
        for entry in entries:
            if not isinstance(entry, dict):
                raise Denied("Invalid publication key index")
            keys = set(entry)
            history_entry = keys != fields
            if history_entry:
                valid_fields = (_HISTORY_REQUIRED_FIELDS <= keys
                                and keys <= _HISTORY_REQUIRED_FIELDS | _HISTORY_OPTIONAL_FIELDS)
            else:
                valid_fields = True
            if (not valid_fields
                    or not isinstance(entry["publication_id"], str)
                    or not DIGEST.fullmatch(entry["publication_id"])
                    or entry["publication_id"] in entry_ids
                    or entry["kind"] not in ("external", "receipt")
                    or not isinstance(entry["sha256"], str)
                    or not DIGEST.fullmatch(entry["sha256"])):
                raise Denied("Invalid publication key index")
            entry_ids[entry["publication_id"]] = (entry["branch"], entry["code_digest"])
            order = entry["order"]
            # A cursor must be able to name every stored order exactly.
            if (type(order) is not int or order < 0 or order >= 10 ** 18
                    or not isinstance(entry["code_digest"], str)
                    or not DIGEST.fullmatch(entry["code_digest"])
                    or not isinstance(entry["published_sha"], str)
                    or not SHA.fullmatch(entry["published_sha"])):
                raise Denied("Invalid publication key index")
            if entry["snapshot_id"] is not None:
                _check_snapshot_id(entry["snapshot_id"])
            check_branch(entry["branch"])
            if history_entry:
                _validate_history_fields(entry)
        return entry_ids

    @classmethod
    def _validate_key_index(cls, value):
        if (set(value) != {"schema", "stamp", "entries", "keys", "incomplete"}
                or type(value["incomplete"]) is not bool):
            raise Denied("Invalid publication key index")
        entries, keys, stamp = value["entries"], value["keys"], value["stamp"]
        if not isinstance(keys, list):
            raise Denied("Invalid publication key index")
        if stamp is not None and (not isinstance(stamp, list) or len(stamp) != 2
                                  or any(type(part) is not int for part in stamp)):
            raise Denied("Invalid publication key index")
        if (not isinstance(entries, list)
                or any(not isinstance(entry, dict) or set(entry) != _KEY_ENTRY_FIELDS
                       for entry in entries)):
            raise Denied("Invalid publication key index")
        entry_ids = cls._validate_entries(entries)
        for key in keys:
            if not isinstance(key, dict):
                raise Denied("Invalid publication key index")
            ids = key.get("publication_ids")
            if (set(key) != {"branch", "code_digest", "publication_ids"}
                    or not isinstance(key["code_digest"], str)
                    or not DIGEST.fullmatch(key["code_digest"])
                    or not isinstance(ids, list) or not ids):
                raise Denied("Invalid publication key index")
            check_branch(key["branch"])
            for publication_id in ids:
                if (not isinstance(publication_id, str)
                        or entry_ids.pop(publication_id, None) != (key["branch"], key["code_digest"])):
                    raise Denied("Invalid publication key index")
        if entry_ids:
            raise Denied("Invalid publication key index")
        return value

    @classmethod
    def _build_key_index(cls, store, policy):
        """Rebuild the key index from directory names at write time.

        Only writers repair current metadata. An unreadable, oversized or
        invalid receipt is not indexed and marks the result incomplete,
        so keyed lookups fail closed without
        blocking the writer that is recording a new receipt. Duplicate
        identities, malformed receipt names and the name-processing bound still
        refuse the whole rebuild.
        """
        try:
            names = sorted(os.listdir(store.root))
        except (FileNotFoundError, NotADirectoryError):
            names = []
        except OSError as exc:
            raise Denied("Publication evidence is unavailable") from exc
        if len(names) > policy.name_processing_limit:
            raise Denied("publication_evidence.name_processing_limit exceeded")
        entries, keys, seen = [], {}, set()
        incomplete = False
        for name in names:
            match = RECEIPT_FILE.fullmatch(name)
            if match is None:
                if MALFORMED_RECEIPT_NAME.search(name):
                    raise Denied("Malformed publication receipt name")
                continue
            publication_id, kind = match.groups()
            if publication_id in seen:
                raise Denied("Multiple publication receipt files for one identity")
            seen.add(publication_id)
            try:
                receipt = cls.read_receipt(Path(store.root).parent.parent, publication_id)
                raw = safe_read(store.root, name, RECORD_BYTES)
            except (Denied, LimitExceeded, OSError):
                incomplete = True
                continue
            entries.append({"publication_id": publication_id, "kind": kind,
                            "sha256": digest(raw), **_index_metadata(receipt)})
            key = (receipt["branch"], receipt["code_digest"])
            keys.setdefault(key, []).append(publication_id)
        return {"schema": KEY_INDEX_SCHEMA, "stamp": _directory_stamp(store.root),
                "entries": entries, "keys": [
                    {"branch": branch, "code_digest": code_digest,
                     "publication_ids": ids}
                    for (branch, code_digest), ids in keys.items()],
                "incomplete": incomplete}

    @classmethod
    def _validated_branch_heads(cls, value):
        """Return one exact, checksummed current branch-head view."""
        if not isinstance(value, dict) or set(value) != _BRANCH_HEAD_FIELDS:
            raise Denied("Invalid publication branch heads")
        schema = value["schema"]
        if type(schema) is not int:
            raise Denied("Invalid publication branch heads")
        if schema != KEY_INDEX_SCHEMA:
            raise Denied(
                f"Unsupported publication branch heads schema {schema}; "
                f"expected {KEY_INDEX_SCHEMA}")
        checksum = value["checksum"]
        heads = {key: val for key, val in value.items() if key != "checksum"}
        if (not isinstance(checksum, str) or not DIGEST.fullmatch(checksum)
                or checksum != digest(canonical(heads))):
            raise Denied("Mismatched publication branch heads")
        stamp, index_stat = heads["stamp"], heads["index_stat"]
        entries, histories = heads["entries"], heads["histories"]
        if ((stamp is not None and (not isinstance(stamp, list) or len(stamp) != 2
                                    or any(type(part) is not int for part in stamp)))
                or not isinstance(index_stat, list) or len(index_stat) != 4
                or any(type(part) is not int for part in index_stat)
                or type(heads["incomplete"]) is not bool
                or not isinstance(heads["live_digest"], str)
                or not DIGEST.fullmatch(heads["live_digest"])
                or not isinstance(entries, list)
                or any(not isinstance(entry, dict) or set(entry) != _KEY_ENTRY_FIELDS
                       for entry in entries)
                or not isinstance(histories, dict)):
            raise Denied("Invalid publication branch heads")
        cls._validate_entries(entries)
        branches = [entry["branch"] for entry in entries]
        if len(set(branches)) != len(branches) or set(histories) != set(branches):
            raise Denied("Invalid publication branch heads")
        for info in histories.values():
            _history_stat(info)
        return heads

    @classmethod
    def _previous_heads(cls, directory):
        """Authenticate the binding of the live index to archive generations."""
        try:
            (directory / BRANCH_HEADS_FILE).lstat()
            raw = safe_read(directory, BRANCH_HEADS_FILE, KEY_INDEX_BYTES)
            heads = cls._validated_branch_heads(loads_finite(raw))
            parsed = {entry["branch"]: entry for entry in heads["entries"]}
            return heads["histories"], parsed, heads["live_digest"]
        except FileNotFoundError:
            return {}, {}, None
        except (TypeError, ValueError, RecursionError) as exc:
            raise Denied("Invalid publication branch heads") from exc

    @classmethod
    def _read_branch_history(cls, path):
        """Read and validate one complete branch archive, never rewriting it."""
        try:
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise Denied("Invalid publication branch history")
            with open(path, "rb") as stream:
                before = os.fstat(stream.fileno())
                if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                    raise Denied("Invalid publication branch history")
                entries, partial = [], b""
                for raw in iter(lambda: stream.readline(_HISTORY_LINE_BYTES + 1), b""):
                    if len(raw) > _HISTORY_LINE_BYTES:
                        raise Denied("Invalid publication branch history")
                    if not raw.endswith(b"\n"):
                        partial = raw
                        break
                    try:
                        entry = loads_finite(raw)
                    except (ValueError, UnicodeError, RecursionError) as exc:
                        raise Denied("Invalid publication branch history") from exc
                    if (not isinstance(entry, dict) or not _HISTORY_REQUIRED_FIELDS <= set(entry)
                            or canonical(entry) != raw):
                        raise Denied("Invalid publication branch history")
                    entries.append(entry)
                after = os.fstat(stream.fileno())
                if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
                        != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)):
                    raise Denied("Publication branch history changed")
        except FileNotFoundError:
            return [], b""
        except OSError as exc:
            raise Denied("Unavailable publication branch history") from exc
        cls._validate_entries(entries)
        for previous, entry in zip(entries, entries[1:]):
            if (entry["branch"] != previous["branch"]
                    or _entry_order(previous) >= _entry_order(entry)):
                raise Denied("Invalid publication branch history")
        return entries, partial

    @classmethod
    def _append_branch_history(cls, path, entry):
        """Append one validated history record without rewriting its branch."""
        raw = canonical(entry)
        if len(raw) > _HISTORY_LINE_BYTES:
            raise Denied("Invalid publication branch history")
        mkdir(path.parent)
        flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, "O_CLOEXEC", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0)
        flags |= getattr(os, "O_BINARY", 0)
        try:
            fd = os.open(path, flags, 0o600)
        except OSError as exc:
            raise Denied("Unavailable publication branch history") from exc
        try:
            view = os.fstat(fd)
            if not stat.S_ISREG(view.st_mode) or view.st_nlink != 1:
                raise Denied("Invalid publication branch history")
            offset = 0
            while offset < len(raw):
                written = os.write(fd, raw[offset:])
                if written <= 0:
                    raise Denied("Unavailable publication branch history")
                offset += written
            os.fsync(fd)
        except Denied:
            raise
        except OSError as exc:
            raise Denied("Unavailable publication branch history") from exc
        finally:
            os.close(fd)
        sync_dir(path.parent)

    @classmethod
    def _prepare_reexposure_transition(cls, store, retired, replacement):
        """Bind one retired-row replacement to its exact committed archive generation."""
        directory, _, _ = _key_index_paths(store)
        histories, _, _ = cls._previous_heads(directory)
        branch = replacement["branch"]
        info = histories.get(branch)
        if info is None:
            raise Denied("Missing publication branch history for re-exposure")
        old_stat, old_count, old_digest = _history_stat(info)
        path = directory / "branches" / _history_file_name(branch)
        old, partial = cls._read_branch_history(path)
        if (partial or _index_stat(path) != old_stat or len(old) != old_count
                or _history_digest(old) != old_digest):
            raise Denied("Missing or invalid publication branch history")
        matches = [entry for entry in old
                   if entry["publication_id"] == replacement["publication_id"]]
        if (len(matches) != 1 or retired["branch"] != branch
                or not _history_matches_entry(matches[0], retired)):
            raise Denied("Missing retired publication branch witness")
        records = [replacement if entry["publication_id"] == replacement["publication_id"]
                   else entry for entry in old]
        records.sort(key=_entry_order)
        cls._validate_entries(records)
        if len(records) != old_count:
            raise Denied("Invalid publication history transition")
        return {
            "schema": HISTORY_TRANSITION_SCHEMA,
            "publication_id": replacement["publication_id"],
            "kind": replacement["kind"],
            "receipt_sha256": replacement["sha256"],
            "retired_sha256": retired["sha256"],
            "branch": branch,
            "old_stat": old_stat,
            "old_count": old_count,
            "old_digest": old_digest,
            "new_count": len(records),
            "new_digest": _history_digest(records),
        }

    @classmethod
    def _plan_histories(cls, store, entries, *, refresh=False, history_transition=None):
        """Full audit/repair; only a checksummed pending transition may replace a generation."""
        if history_transition is not None:
            if not isinstance(history_transition, dict):
                raise Denied("Invalid publication history transition")
            _validate_history_transition(
                history_transition, history_transition.get("publication_id"))
            replacements = [entry for entry in entries
                            if entry["publication_id"] == history_transition["publication_id"]]
            if (refresh or len(replacements) != 1
                    or replacements[0]["kind"] != history_transition["kind"]
                    or replacements[0]["sha256"] != history_transition["receipt_sha256"]
                    or replacements[0]["branch"] != history_transition["branch"]):
                raise Denied("Invalid publication history transition")
        directory, _, _ = _key_index_paths(store)
        branches = directory / "branches"
        histories, _, _ = cls._previous_heads(directory)
        if not histories:
            retired = directory / "retired"
            try:
                with os.scandir(retired) as witnesses:
                    for witness in witnesses:
                        identity = witness.name[:-5] if witness.name.endswith(".json") else ""
                        if not DIGEST.fullmatch(identity):
                            raise Denied("Invalid publication retirement inventory")
                        present = False
                        for kind in ("external", "receipt"):
                            try:
                                info = (store.root / _receipt_file_name(identity, kind)).lstat()
                            except FileNotFoundError:
                                continue
                            except OSError as exc:
                                raise Denied("Invalid publication retirement inventory") from exc
                            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                                raise Denied("Invalid publication retirement inventory")
                            present = True
                        if not present:
                            raise Denied("Missing publication branch history for retired receipts")
            except FileNotFoundError:
                pass
            except OSError as exc:
                raise Denied("Unavailable publication retirement inventory") from exc
        live = {}
        for entry in entries:
            live.setdefault(entry["branch"], []).append(entry)
        archives = {}
        for branch in histories.keys() | live.keys():
            path = branches / _history_file_name(branch)
            old, partial = cls._read_branch_history(path)
            by_id = {row["publication_id"]: row for row in old}
            if old and old[0]["branch"] != branch:
                raise Denied("Invalid publication branch history")
            count = histories.get(branch, {}).get("count", 0)
            live_ids = {item["publication_id"] for item in live.get(branch, [])}
            if any(row["publication_id"] not in live_ids for row in old[count:]):
                raise Denied("Unexpected publication branch history")
            for entry in live.get(branch, []):
                identity, kind = entry["publication_id"], entry["kind"]
                witness = by_id.get(identity)
                if witness and _history_matches_entry(witness, entry):
                    continue
                raw = safe_read(store.root, _receipt_file_name(identity, kind), RECORD_BYTES)
                record = cls.read_receipt(store.root.parent.parent, identity)
                row = _history_record(record, kind, raw)
                if not _history_matches_entry(row, entry):
                    raise Denied("Publication receipt disagrees with archive witness")
                by_id[identity] = row
            records = sorted(by_id.values(), key=_entry_order)
            if partial:
                # Only an exact prefix of the pending receipt beyond the
                # committed generation can be a torn append.
                pending = _read_create_pending(store)
                if (pending is None or len(old) != count or len(records) != count + 1
                        or records[:-1] != old
                        or records[-1]["publication_id"] != pending["publication_id"]
                        or not canonical(records[-1]).startswith(partial)
                        or history_transition is not None):
                    raise Denied("Invalid publication branch history")
            skip_committed_digest = False
            if history_transition is not None and branch == history_transition["branch"]:
                if branch not in histories:
                    raise Denied("Missing or invalid publication branch history")
                stat_value, committed_count, committed_digest = _history_stat(histories[branch])
                disk_digest = _history_digest(old)
                old_generation = (stat_value == history_transition["old_stat"]
                                  and committed_count == history_transition["old_count"]
                                  and committed_digest == history_transition["old_digest"])
                new_generation = (committed_count == history_transition["new_count"]
                                  and committed_digest == history_transition["new_digest"])
                if old_generation:
                    if (len(old) != history_transition["old_count"]
                            or disk_digest not in (history_transition["old_digest"],
                                                   history_transition["new_digest"])):
                        raise Denied("Missing or invalid publication branch history")
                    if disk_digest == history_transition["old_digest"]:
                        retired_rows = [entry for entry in old
                                        if entry["publication_id"] == history_transition["publication_id"]]
                        if (len(retired_rows) != 1
                                or retired_rows[0]["sha256"] != history_transition["retired_sha256"]
                                or retired_rows[0]["branch"] != branch
                                or retired_rows[0]["kind"] != history_transition["kind"]):
                            raise Denied("Missing or invalid publication branch history")
                    retired = cls._retired_entry_on_disk(
                        store.root.parent.parent, history_transition["publication_id"])
                    if (retired is not None
                            and (retired["sha256"] != history_transition["retired_sha256"]
                                 or retired["branch"] != branch)):
                        raise Denied("Invalid publication history transition")
                    skip_committed_digest = (disk_digest == history_transition["new_digest"]
                                             and disk_digest != history_transition["old_digest"])
                elif new_generation:
                    if (len(old) != history_transition["new_count"]
                            or disk_digest != history_transition["new_digest"]):
                        raise Denied("Missing or invalid publication branch history")
                    retired = cls._retired_entry_on_disk(
                        store.root.parent.parent, history_transition["publication_id"])
                    if (retired is not None
                            and (retired["sha256"] != history_transition["retired_sha256"]
                                 or retired["branch"] != branch)):
                        raise Denied("Invalid publication history transition")
                else:
                    raise Denied("Missing or invalid publication branch history")
                if (len(records) != history_transition["new_count"]
                        or _history_digest(records) != history_transition["new_digest"]):
                    raise Denied("Missing or invalid publication branch history")
            elif history_transition is not None and records != old:
                raise Denied("Changed publication branch history")
            if count and not refresh and not skip_committed_digest:
                prefix = old if old else records
                if (len(prefix) < count or _history_digest(prefix[:count]) != histories[branch]["digest"]):
                    raise Denied("Missing or invalid publication branch history")
            archives[branch] = {"path": path, "records": records, "changed": records != old}
        return archives

    @classmethod
    def _repair_histories(cls, store, entries, *, refresh=False, history_transition=None):
        histories, heads = {}, {}
        for branch, archive in cls._plan_histories(
                store, entries, refresh=refresh, history_transition=history_transition).items():
            path, rows = archive["path"], archive["records"]
            if archive["changed"]:
                atomic_write(path, b"".join(map(canonical, rows)))
            histories[branch] = {"stat": _index_stat(path), "count": len(rows),
                                 "digest": _history_digest(rows)}
            heads[branch] = _history_entry(rows[-1])
        return histories, heads

    @classmethod
    def _current_histories(cls, store, entries, *, history_transition=None):
        """Reuse the checked live-to-archive binding only for unchanged files."""
        directory, _, _ = _key_index_paths(store)
        histories, heads, live_digest = cls._previous_heads(directory)
        if live_digest == _live_digest(entries):
            try:
                if all(_index_stat(directory / "branches" / _history_file_name(branch))
                       == info["stat"] for branch, info in histories.items()):
                    return histories, heads
            except FileNotFoundError:
                pass
        return cls._repair_histories(store, entries, history_transition=history_transition)

    @classmethod
    def _prepare_key_index(cls, store, record, kind, policy, before_stamp, raw,
                           *, history_transition=None):
        """Compute the prospective index while the caller holds its lock.

        Return the prospective index and its checked archive append plan.

        ``raw`` is the exact receipt bytes: ``canonical(record)`` for a new
        write, or the bounded read of an existing receipt for a replay, so a
        new receipt never has to be read back from disk. A capacity refusal
        writes only the current index view with a refreshed stamp and commits
        no receipt. ``before_stamp`` is the directory stamp observed before
        the writer's own receipt write (or, for a replay, around its read). A
        changed stamp, a receipt-like name the index does not imply, or an
        incomplete/corrupt current index forces a bounded rebuild from current
        directory names; only a current, unchanged view is ever appended to.
        An append never clears incompleteness -- only a fresh rebuild can. A
        first write durably establishes an empty inventory before exposure.
        """
        previous = None
        try:
            index = cls._read_key_index(store, policy)
        except _InvalidCurrentIndex:
            index = cls._build_key_index(store, policy)
        else:
            if index is None:
                index = {"schema": KEY_INDEX_SCHEMA, "entries": [], "keys": [],
                         "incomplete": False}
                cls._write_key_index(store, index, None)
            elif (index["incomplete"] or index["stamp"] != before_stamp
                  or _receipt_names_differ(store, policy, index)):
                previous = index
                index = cls._build_key_index(store, policy)
        publication_id = record["publication_id"]
        entry = {"publication_id": publication_id, "kind": kind,
                 "sha256": digest(raw), **_index_metadata(record)}
        entries = [item for item in index["entries"]
                   if not (item["publication_id"] == publication_id and item["kind"] == kind)]
        entries.append(entry)
        branch, code_digest = record["branch"], record["code_digest"]
        keys = []
        for key in index["keys"]:
            ids = [item for item in key["publication_ids"] if item != publication_id]
            if ids:
                keys.append({**key, "publication_ids": ids})
        for key in keys:
            if key["branch"] == branch and key["code_digest"] == code_digest:
                if publication_id not in key["publication_ids"]:
                    key["publication_ids"].append(publication_id)
                break
        else:
            keys.append({"branch": branch, "code_digest": code_digest,
                         "publication_ids": [publication_id]})
        value = {"schema": KEY_INDEX_SCHEMA, "stamp": before_stamp,
                 "entries": entries, "keys": keys,
                 "incomplete": index["incomplete"]}
        row = None
        if entry not in index["entries"]:
            row = _history_record(record, kind, raw)
            cls._validate_entries([row])
        retired = (cls._retired_entry_on_disk(store.root.parent.parent, publication_id)
                   if row is not None else None)
        if history_transition is not None:
            _validate_history_transition(history_transition, publication_id)
            if (history_transition["kind"] != kind
                    or history_transition["receipt_sha256"] != entry["sha256"]):
                raise Denied("Invalid publication history transition")
        elif retired is not None:
            history_transition = cls._prepare_reexposure_transition(store, retired, row)
        # The stamp is refreshed after a receipt commit; reserve the widest
        # native stamp representation for this pre-commit capacity check.
        # Retirement is reference-based, not occupancy-based: every write
        # collects receipts nothing references under the writer's lock, with
        # each discovery scan bounded by the configured publication evidence
        # policy. A refusal still names the bound actually exceeded.
        # Archive evidence is validated before collection may unlink full
        # receipts: a missing or corrupt witness must fail closed first. A
        # missing archive safely rebuilt from live full receipts is written
        # now, before collection can reclaim any of those receipts.
        try:
            histories, heads = cls._current_histories(
                store, index["entries"],
                history_transition=history_transition if row is None else None)
        except LimitExceeded as exc:
            # Even the old heads exceed capacity. Publish only the current
            # inventory stamp (the new lock inode may have changed it).
            _, path, _ = _key_index_paths(store)
            write_json(path, {**index, "stamp": _directory_stamp(store.root)})
            raise Denied("publication heads exceed KEY_INDEX_BYTES capacity") from exc
        if previous is not None:
            cls._retire_vanished_seeks(store, previous, index)
        if history_transition is not None or (row is not None and retired is not None):
            plan = None  # A proved re-exposure replaces one archived row, never appends it.
        else:
            plan = histories, heads, row
        from mizu_development.publication_retention import collect, without_receipts
        collected = collect(store, policy, index, entries, keys,
                            {"record": record, "kind": kind, "raw": raw})
        if collected is not None:
            entries, keys = without_receipts(entries, keys, collected)
            value = {**value, "entries": entries, "keys": keys}
        if len(canonical({**value, "stamp": [sys.maxsize, sys.maxsize]})) > KEY_INDEX_BYTES:
            # Never refresh a stale stamp over the pre-repair inventory. The
            # incoming receipt is already on disk only in the replay case.
            if collected is not None:
                kept, groups = without_receipts(index["entries"], index["keys"], collected)
                index = {**index, "entries": kept, "keys": groups}
            cls._write_key_index(store, index, (histories, heads, None),
                                 history_transition=history_transition)
            raise Denied("publication key index exceeds KEY_INDEX_BYTES capacity")
        return value, plan, history_transition

    @classmethod
    def _write_key_index(cls, store, value, plan=None, *, refresh=False,
                         history_transition=None):
        """Commit archive first, then index, then their joint generation witness."""
        directory, index_path, _ = _key_index_paths(store)
        value["stamp"] = _directory_stamp(store.root)
        if len(canonical(value)) > KEY_INDEX_BYTES:
            raise Denied("publication key index exceeds KEY_INDEX_BYTES capacity")
        mkdir(directory / "branches")
        if history_transition is None:
            pending = _read_create_pending(store)
            if pending is not None:
                history_transition = pending["history_transition"]
        if plan is None:
            histories, heads = cls._repair_histories(
                store, value["entries"], refresh=refresh,
                history_transition=history_transition)
        else:
            histories, heads, row = plan
            if row is not None:
                branch = row["branch"]
                path = directory / "branches" / _history_file_name(branch)
                info = histories.get(branch, {"count": 0, "digest": ""})
                if branch in heads and _entry_order(row) <= _entry_order(heads[branch]):
                    # An insertion into recorded order is a repair, not an append.
                    histories, heads = cls._repair_histories(
                        store, value["entries"], history_transition=history_transition)
                else:
                    if (not info["count"] and path.exists()
                            or info["count"] and _index_stat(path) != info["stat"]):
                        raise Denied("Changed publication branch history")
                    cls._append_branch_history(path, row)
                    histories[branch] = {"stat": _index_stat(path), "count": info["count"] + 1,
                                         "digest": _history_digest([row], info["digest"])}
                    heads[branch] = _history_entry(row)
        write_json(index_path, value)
        view = {"schema": KEY_INDEX_SCHEMA, "stamp": value["stamp"],
                "index_stat": _index_stat(index_path), "incomplete": value["incomplete"],
                "live_digest": _live_digest(value["entries"]),
                "entries": [heads[branch] for branch in sorted(heads)], "histories": histories}
        heads = {**view, "checksum": digest(canonical(view))}
        write_json(directory / BRANCH_HEADS_FILE, heads)
        sync_dir(directory)

    @classmethod
    def _update_key_index(cls, store, record, kind, policy, before_stamp):
        """Refresh the index for an already-written receipt (a replay)."""
        directory, _, lock_path = _key_index_paths(store)
        mkdir(directory)
        with kernel_lock(lock_path):
            pending = _read_create_pending(store)
            publication_id = record["publication_id"]
            if (pending is not None and pending["history_transition"] is not None
                    and pending["publication_id"] != publication_id):
                raise Denied("Interrupted publication re-exposure must be replayed")
            raw = safe_read(store.root, _receipt_file_name(publication_id, kind), RECORD_BYTES)
            history_transition = None
            if pending is not None and pending["publication_id"] == publication_id:
                history_transition = pending["history_transition"]
                if (history_transition is not None
                        and (history_transition["kind"] != kind
                             or history_transition["receipt_sha256"] != digest(raw))):
                    raise Denied("Invalid publication history transition")
            value, plan, history_transition = cls._prepare_key_index(
                store, record, kind, policy, before_stamp, raw,
                history_transition=history_transition)
            cls._write_key_index(store, value, plan, history_transition=history_transition)
            retired = cls._retired_entry_on_disk(store.root.parent.parent, publication_id)
            if history_transition is not None:
                cls._finish_reexposure(store, retired, history_transition)
            if pending is not None and pending["publication_id"] == publication_id:
                _clear_create_pending(store, publication_id)

    @classmethod
    def complete_lines(cls, project_root: Path, repository: Path, *,
                       policy: EvidenceBounds | None = None,
                       apply: bool = False, contains=None) -> dict:
        """Assert each retained receipt's place on its branch line, once.

        Receipts are visited in each branch's recorded order. For every
        adjacent pair, the later publication asserts the earlier one as its
        ``branch_parent`` only when it contains it; otherwise it records a
        line start (null). When reverse containment holds instead, recorded
        order is contradictory and the branch stops. Existing assertions are
        never changed. ``apply`` creates a separate atomic, exact-receipt-bound
        sidecar for each missing assertion; partial multi-branch runs are safe
        to retry without changing receipt, archive or index generations.
        Undecidable ancestry or unreadable evidence refuses apply. Failure:
        ``Denied``.
        """
        policy = policy if policy is not None else EvidenceBounds()
        contains = contains or repository_contains(Path(repository))
        root = Path(project_root)
        if not apply:
            return cls._complete_lines(root, policy, contains, write=False)
        with kernel_lock(root / "locks" / "publication.lock"):
            cls._replay_pending_reexposure(root, policy)
            return cls._complete_lines(root, policy, contains, write=True)

    @classmethod
    def _replay_pending_reexposure(cls, root, policy):
        """Finish an exact pending receipt before applying retrospective assertions."""
        store = cls._receipt_store(root)
        pending = _read_create_pending(store)
        if pending is None or pending["history_transition"] is None:
            return
        transition = pending["history_transition"]
        publication_id, kind = pending["publication_id"], transition["kind"]
        receipt_store = cls._receipt_store_for_id(root, publication_id)
        try:
            raw = safe_read(receipt_store.root,
                            _receipt_file_name(publication_id, kind), RECORD_BYTES)
        except FileNotFoundError:
            return
        record = _parse_record(raw, kind, publication_id)
        cls._update_key_index(store, record, kind, policy, _directory_stamp(store.root))

    @classmethod
    def _complete_lines(cls, root, policy, contains, write) -> dict:
        """Report or create per-receipt line assertions under publication lock."""
        store = cls._receipt_store(root)
        index = cls._build_key_index(store, policy)
        if index["incomplete"]:
            raise Denied("Publication evidence is incomplete")
        archives = cls._plan_histories(store, index["entries"])
        live_records = {
            entry["publication_id"]: cls.read_receipt(root, entry["publication_id"])
            for entry in index["entries"]}
        report = {"branches": [], "undecided": [], "conflicts": [], "applied": False}
        planned = []
        for branch in sorted(archives):
            entries = archives[branch]["records"]
            row = {"branch": branch, "receipts": len(entries), "completed": 0,
                   "asserted": 0, "line_starts": 0}
            previous = None
            inverted = False
            for entry in entries:
                publication_id = entry["publication_id"]
                record = live_records.get(publication_id)
                receipt_parent = (record.get("branch_parent", _UNSET)
                                  if record is not None else _UNSET)
                archived_parent = entry.get("branch_parent", _UNSET)
                sidecar_parent = cls._read_line_assertion(store, entry)
                if (record is not None
                        and ((receipt_parent is not _UNSET and archived_parent != receipt_parent)
                             or (receipt_parent is _UNSET
                                 and archived_parent is not _UNSET))):
                    report["conflicts"].append(
                        {"publication_id": publication_id,
                         "reason": "receipt_archive_assertion_mismatch"})
                    previous = entry
                    continue
                if receipt_parent is not _UNSET or archived_parent is not _UNSET:
                    asserted = receipt_parent if receipt_parent is not _UNSET else archived_parent
                    if sidecar_parent is not _UNSET:
                        report["conflicts"].append(
                            {"publication_id": publication_id,
                             "reason": "duplicate_line_assertion"})
                        previous = entry
                        continue
                    has_assertion = True
                else:
                    has_assertion = sidecar_parent is not _UNSET
                    asserted = sidecar_parent
                if has_assertion:
                    row["asserted"] += 1
                    if (asserted is not None and previous is not None
                            and asserted != previous["publication_id"]):
                        report["conflicts"].append(
                            {"publication_id": publication_id,
                             "branch_parent": asserted,
                             "reason": "asserted_parent_is_not_the_predecessor"})
                    previous = entry
                    continue
                parent = None
                if previous is not None:
                    try:
                        forward = contains(previous["published_sha"],
                                           entry["published_sha"])
                        if not forward and contains(entry["published_sha"],
                                                    previous["published_sha"]):
                            report["conflicts"].append(
                                {"publication_id": publication_id,
                                 "previous": previous["publication_id"],
                                 "reason": "recorded_order_inverted"})
                            inverted = True
                            break
                    except Denied as exc:
                        report["undecided"].append(
                            {"publication_id": publication_id,
                             "previous": previous["publication_id"],
                             "reason": str(exc)})
                        previous = entry
                        continue
                    if forward:
                        parent = previous["publication_id"]
                planned.append((entry, parent))
                row["completed"] += 1
                if parent is None:
                    row["line_starts"] += 1
                previous = entry
            if inverted:
                row["stopped"] = "recorded_order_inverted"
            report["branches"].append(row)
        if not write:
            return report
        if report["undecided"]:
            raise Denied("Publication lines cannot be completed: undecided ancestry")
        for entry, parent in planned:
            cls._write_line_assertion(store, entry, parent)
        report["applied"] = True
        return report

    @classmethod
    def retire_seek(cls, store, ci, entry):
        """Replace a proven empty seek with an exact, durable archive witness."""
        with kernel_lock(ci.lock):
            cls._retire_seek_locked(store, ci, entry)

    @classmethod
    def _retire_seek_locked(cls, store, ci, entry):
        """Retire a seek proof while its request writer lock is already held."""
        directory, _, _ = _key_index_paths(store)
        identity = entry["publication_id"]
        for kind in ("external", "receipt"):
            try:
                (store.root / _receipt_file_name(identity, kind)).lstat()
            except FileNotFoundError:
                continue
            return
        if ci._seek_read(identity) != ([], False) or ci.pending_batch(identity) is not None:
            return
        path = directory / "retired" / (identity + ".json")
        mkdir(path.parent)
        write_json(path, {**entry, "checksum": digest(canonical(entry))})
        sync_dir(directory)
        ci._seek_retire_locked(identity)

    @classmethod
    def _retire_vanished_seeks(cls, store, previous, current):
        """Finish interrupted retirement only with exact empty CI evidence."""
        from mizu_development.ci_requests import CiRequests
        ci = CiRequests(store.root.parent.parent)
        current_ids = {entry["publication_id"] for entry in current["entries"]}
        vanished = [entry for entry in previous["entries"] if entry["publication_id"] not in current_ids]
        if vanished:
            sync_dir(store.root)
            for entry in vanished:
                cls.retire_seek(store, ci, entry)

    @classmethod
    def _write_with_key_index(cls, store, record, kind, policy, before_stamp):
        """Serialize proof creation, receipt exposure and dispatch.

        Resolve a partially exposed retired ID before planning another write.
        Other pending appends remain available to archive repair until their
        exact pending history has been checked.
        """
        from mizu_development.ci_requests import CiRequests
        directory, _, lock_path = _key_index_paths(store)
        mkdir(directory)
        with kernel_lock(lock_path):
            ci = CiRequests(store.root.parent.parent)
            pending = directory / CREATE_PENDING_FILE

            def reexposure_in_progress(publication_id):
                pending_record = _read_create_pending(store)
                if (pending_record is not None
                        and pending_record["publication_id"] == publication_id
                        and pending_record["history_transition"] is not None):
                    retired = pending_record["history_transition"]
                else:
                    retired = cls._retired_entry_on_disk(
                        store.root.parent.parent, publication_id)
                if retired is None:
                    return False
                pending_store = cls._receipt_store_for_id(
                    store.root.parent.parent, publication_id)
                for pending_kind in ("external", "receipt"):
                    receipt = pending_store.root / _receipt_file_name(
                        publication_id, pending_kind)
                    try:
                        receipt.lstat()
                    except FileNotFoundError:
                        continue
                    except OSError as exc:
                        raise Denied("Unavailable publication receipt") from exc
                    return True
                return False

            def recover(publication_id):
                if reexposure_in_progress(publication_id):
                    raise Denied("Interrupted publication re-exposure must be replayed")
                if not ci._unlink_unowned_locked(publication_id):
                    # A receipt rename may have landed before a failed sync.
                    sync_dir(store.root)
                _clear_create_pending(store, publication_id)

            # A re-exposure marker cannot be allowed to reach index planning:
            # pruning could replace the retirement witness needed to interpret
            # its still-present sidecar. Ordinary pending appends are left for
            # the bounded archive repair below.
            pending_record = _read_create_pending(store)
            if (pending_record is not None
                    and reexposure_in_progress(pending_record["publication_id"])):
                raise Denied("Interrupted publication re-exposure must be replayed")

            value, plan, history_transition = cls._prepare_key_index(
                store, record, kind, policy, before_stamp, canonical(record))
            publication_id = record["publication_id"]
            retired = cls._retired_entry_on_disk(store.root.parent.parent, publication_id)
            with kernel_lock(ci.lock):
                pending_record = _read_create_pending(store)
                if pending_record is not None:
                    recover(pending_record["publication_id"])
                write_json(pending, _create_pending_record(publication_id, history_transition),
                           exclusive=True)
                sync_dir(directory.parent)
                try:
                    ci._establish_empty_locked(publication_id)
                    store._write(kind, record)
                except Exception:
                    recover(publication_id)
                    raise
                # Keep the retired witness and line assertion until the new
                # archive and index generation are committed. A crash before
                # cleanup leaves them available for an exact receipt replay.
                cls._write_key_index(store, value, plan,
                                     history_transition=history_transition)
                if history_transition is not None:
                    cls._finish_reexposure(store, retired, history_transition)
                _clear_create_pending(store, publication_id)

    @classmethod
    def _receipt_names(cls, project_root) -> list[str]:
        """Enumerate receipt-directory names without reading or validating files."""
        store = cls._receipt_store(project_root)
        try:
            return sorted(os.listdir(store.root))
        except (FileNotFoundError, NotADirectoryError):
            return []
        except OSError as exc:
            raise Denied("Publication evidence is unavailable") from exc

    @classmethod
    def _scan_receipts(cls, project_root, names, *, strict: bool,
                       policy: EvidenceBounds) -> tuple[list[tuple[tuple[int, str], dict]], bool]:
        """Validate one bounded directory scan into ordering keys plus summaries.

        The name-processing and record bounds, duplicate-ID refusal, strict
        validation and ``scan_stopped`` meaning are the ones ``list_receipts``
        publishes. Every candidate is validated before filtering so corrupt
        evidence cannot be mistaken for absence or uniqueness. The ordering
        key stays beside its summary so the public row keeps its schema.
        """
        scan_stopped = len(names) > policy.name_processing_limit
        records = []
        seen = set()
        for name in names[:policy.name_processing_limit]:
            match = RECEIPT_FILE.fullmatch(name)
            if match is None:
                continue
            publication_id = match.group(1)
            if publication_id in seen:
                if strict:
                    raise Denied("Multiple publication receipt files for one identity")
                continue
            seen.add(publication_id)
            if len(seen) > policy.record_limit:
                scan_stopped = True
                break
            try:
                record = cls.read_receipt(project_root, publication_id)
                records.append((_receipt_order(record), _summary(record)))
            except (Denied, LimitExceeded, OSError):
                if strict:
                    raise
                # An unreadable, oversized or invalid record is never listed
                # unvalidated, and it never denies the records beside it.
        return records, scan_stopped

    @classmethod
    def _index_page(cls, project_root, store, index, *, limit, policy, code_digest, branch,
                    published_sha, cursor_key):
        """Build one page from the writer's complete receipt index, or None.

        The requested limit is an upper bound: this reader validates at most
        ``limit`` receipts, capped by both configured bounds. A wider request
        therefore returns a shorter real page with a continuation cursor
        rather than dropping the index. The index is one
        bounded fixed-path read, and its fresh, complete, structurally checked
        current-schema metadata supplies the inventory, order, filters and count.
        Every page row is revalidated from its no-follow bounded receipt bytes
        and checked against that metadata; any disagreement, unreadable
        receipt or unusable current index falls back to the bounded scan,
        which is the only path a strict reader takes.
        """
        if (index is None or index["incomplete"]
                or index["stamp"] != _directory_stamp(store.root)):
            return None
        matches = []
        for entry in index["entries"]:
            if ((code_digest is not None and entry["code_digest"] != code_digest)
                    or (branch is not None and entry["branch"] != branch)
                    or (published_sha is not None
                        and entry["published_sha"] != published_sha)):
                continue
            matches.append((_entry_order(entry), entry))
        total = len(matches)
        matches.sort(key=lambda item: item[0], reverse=True)
        if cursor_key is not None:
            matches = [item for item in matches if item[0] < cursor_key]
        page = []
        page_size = min(limit, policy.name_processing_limit, policy.record_limit)
        for key, entry in matches[:page_size]:
            try:
                page.append((key, cls._indexed_summary(project_root, entry)))
            except (Denied, LimitExceeded, OSError):
                return None
        more = len(matches) > len(page)
        return {"publications": [summary for _, summary in page], "total": total,
                "truncated": more, "scan_stopped": False,
                "next_cursor": _listing_cursor_token(page[-1][0]) if more else None}

    @classmethod
    def _indexed_summary(cls, project_root, entry):
        record = cls.read_receipt(project_root, entry["publication_id"])
        if any(entry[k] != v for k, v in _index_metadata(record).items()):
            raise Denied("Publication receipt disagrees with index")
        return _summary(record)

    @classmethod
    def _branch_summary(cls, project_root, entry):
        """Validate one live receipt or retirement witness and its line overlay."""
        store = cls._receipt_store(project_root)
        publication_id, kind = entry["publication_id"], entry["kind"]
        path = store.root / _receipt_file_name(publication_id, kind)
        try:
            path.lstat()
        except FileNotFoundError:
            retired = cls.retired_entry(project_root, publication_id)
            if retired is None or _history_entry(entry) != retired:
                raise Denied("Missing publication receipt and retirement witness")
            return cls._summary_with_line_assertion(store, entry, _history_summary(entry))
        except OSError as exc:
            raise Denied("Unavailable publication receipt") from exc
        try:
            raw = safe_read(store.root, path.name, RECORD_BYTES)
        except (Denied, LimitExceeded, OSError) as exc:
            raise Denied("Unavailable publication receipt") from exc
        checksum = digest(raw)
        if checksum != entry["sha256"]:
            raise Denied("Publication receipt disagrees with archive witness")
        record = cls._validated_receipt(
            cls._receipt_store_for_id(project_root, publication_id), publication_id,
            observed={kind: (raw, checksum)})
        receipt_summary = _summary(record)
        if (any(entry[field] != value for field, value in _index_metadata(record).items())
                or _history_summary(entry) != receipt_summary):
            raise Denied("Publication receipt disagrees with archive witness")
        return cls._summary_with_line_assertion(store, entry, receipt_summary)

    @classmethod
    def branch_pages(cls, project_root, policy):
        """Reserve one validation per branch before sharing the history budget.

        A yielded row is checked against either its live receipt bytes or an
        exact retirement witness. Validation is lazy for older rows, while
        complete archive stat, count and digest witnesses fail closed on a
        changed or corrupt generation.
        """
        store = cls._receipt_store(project_root)
        directory, path, _ = _key_index_paths(store)
        view = cls._read_inventory(directory / BRANCH_HEADS_FILE, store, policy)
        if view is None:
            return {}, False
        view = cls._validated_branch_heads(view)
        if (view["incomplete"] is not False
                or view["stamp"] != _directory_stamp(store.root)
                or view["index_stat"] != _index_stat(path)):
            raise Denied("Incomplete or changed publication heads")
        heads = {entry["branch"]: entry for entry in view["entries"]}
        histories = view["histories"]
        for branch, info in histories.items():
            stat_value, _, _ = _history_stat(info)
            hist_path = directory / "branches" / _history_file_name(branch)
            try:
                current_stat = _index_stat(hist_path)
            except OSError as exc:
                raise Denied("Unavailable publication history") from exc
            if current_stat != stat_value:
                raise Denied("Incomplete or changed publication history")
        limit = min(policy.name_processing_limit, policy.record_limit)
        branches = sorted(heads)[:limit]
        remaining = limit - len(branches)

        def older(entries):
            nonlocal remaining
            for entry in entries:
                remaining -= 1
                yield cls._branch_summary(project_root, entry)

        def page(branch):
            info = histories[branch]
            _, count, _ = _history_stat(info)
            hist_path = directory / "branches" / _history_file_name(branch)

            def read_tail(size, end=None):
                try:
                    if _index_stat(hist_path) != info["stat"]:
                        raise Denied("Incomplete or changed publication history")
                    entries, start = _tail_branch_history(hist_path, size, end)
                    if _index_stat(hist_path) != info["stat"]:
                        raise Denied("Incomplete or changed publication history")
                except OSError as exc:
                    raise Denied("Unavailable publication history") from exc
                if len(entries) != size:
                    raise Denied("Incomplete or changed publication history")
                return entries, start

            def validate_entry(entry, previous, seen):
                if (not _HISTORY_REQUIRED_FIELDS <= set(entry)
                        <= _HISTORY_REQUIRED_FIELDS | _HISTORY_OPTIONAL_FIELDS):
                    raise Denied("Invalid publication branch history")
                _validate_history_fields(entry)
                if (entry["branch"] != branch
                        or entry["publication_id"] in seen
                        or (previous is not None
                            and _entry_order(previous) <= _entry_order(entry))):
                    raise Denied("Invalid publication branch history")
                seen.add(entry["publication_id"])

            head_rows, cursor = read_tail(1)
            head = head_rows[0]
            cls._validate_entries(head_rows)
            validate_entry(head, None, set())
            if _history_entry(head) != heads[branch]:
                raise Denied("Incomplete or changed publication history")
            yield cls._branch_summary(project_root, head)
            budget = remaining
            budget_exhausted = count - 1 > budget

            def older():
                nonlocal remaining, cursor
                total = count - 1
                consumed = 0
                previous = head
                seen = {head["publication_id"]}
                while consumed < total and remaining:
                    size = min(LIST_PAGE_LIMIT, total - consumed, remaining)
                    entries, next_cursor = read_tail(size, cursor)
                    cls._validate_entries(entries)
                    for entry in entries:
                        validate_entry(entry, previous, seen)
                        previous = entry
                        consumed += 1
                        remaining -= 1
                        yield cls._branch_summary(project_root, entry)
                    cursor = next_cursor
                    if cursor == 0 and consumed < total:
                        raise Denied("Incomplete or changed publication history")
                if consumed == total and cursor != 0:
                    raise Denied("Incomplete or changed publication history")

            yield older(), budget_exhausted

        return {branch: page(branch) for branch in branches}, len(heads) > limit

    @classmethod
    def receipts_for_digest(cls, project_root, code_digest, *, policy):
        """Return every live receipt summary for one digest or refuse uncertainty.

        Unlike a display listing, this cannot skip unreadable matches or
        substitute a partial scan for the writer's complete inventory.
        """
        if not isinstance(code_digest, str) or not DIGEST.fullmatch(code_digest):
            raise Denied("Invalid code digest for publication listing")
        store = cls._receipt_store(project_root)
        index = cls._read_key_index(store, policy)
        if index is None:
            return []
        page = cls._index_page(project_root, store, index, limit=policy.record_limit,
                               policy=policy, code_digest=code_digest, branch=None,
                               published_sha=None, cursor_key=None)
        if page is None or page["truncated"] or index["stamp"] != _directory_stamp(store.root):
            raise Denied("Incomplete publication evidence for code digest")
        return page["publications"]

    @classmethod
    def list_receipts(cls, project_root: Path, *, code_digest: str | None = None,
                      branch: str | None = None, published_sha: str | None = None,
                      limit: int = LIST_PAGE_LIMIT, cursor: str | None = None, strict: bool = False,
                      policy: EvidenceBounds | None = None) -> dict:
        """List the recorded publication receipts of one project, newest first.

        Schema: one bounded page, ``{"publications": [...], "total": int,
        "truncated": bool, "scan_stopped": bool, "next_cursor": str | None}``.
        A summary carries the publication ID, operation, branch, published SHA,
        code digest, approval, the optional source commit and run reference, and
        the recording time when the receipt has one.
        Receipts sort by ``recorded_at`` descending and publication ID
        descending for equal instants; unstamped product receipts sort
        last. ``next_cursor`` continues strictly after the last returned row;
        it is null on the final page. ``total`` counts every matching receipt
        across all pages (a lower bound when ``scan_stopped``), and
        ``truncated`` says whether matching rows follow this page. A cursor
        does not change ``total``. ``scan_stopped`` says that a scan bound cut
        the search short, so ``total`` is a lower bound and a matching receipt
        may exist beyond it: an empty page with ``scan_stopped`` means "not
        found within the scanned set", never "no receipt exists". Filters:
        exact code digest, branch and published SHA matches.
        Bounds: at most 100 entries per page; cursors are opaque strings of at
        most 128 characters; publication_evidence policy bounds name processing
        and candidate validation (defaults 10000/1000). A page no larger than
        both bounds reads the writer's bounded key index as a complete
        inventory and validates at most that many receipts; a wider request
        still uses the index, returning a policy-bounded page and a real
        continuation cursor. Strict readers use the bounded directory scan.
        On that scan all
        directory names are materialized and sorted before these bounds apply;
        they do not bound the initial enumeration or its memory.
        Trust: locally recorded evidence; an unreadable, oversized or
        invalid record is skipped rather than returned unvalidated, and it
        never denies the valid records beside it. Index metadata is
        structurally checked, pinned to the current directory stamp and
        cross-checked against each revalidated page receipt; an unusable
        current index falls back to the scan rather than serving unvalidated
        rows. Unsupported inventories are rejected even by strict readers.
        Strict consumers refuse any unreadable candidate rather than
        treating skipped corrupt evidence as proof of uniqueness.
        """
        policy = policy if policy is not None else EvidenceBounds()
        cursor_key = _listing_cursor_key(cursor)
        if type(limit) is not int or not 1 <= limit <= LIST_PAGE_LIMIT:
            raise Denied("Invalid publication listing limit")
        if code_digest is not None and (not isinstance(code_digest, str)
                                        or not DIGEST.fullmatch(code_digest)):
            raise Denied("Invalid code digest for publication listing")
        if published_sha is not None and (not isinstance(published_sha, str)
                                          or not SHA.fullmatch(published_sha)):
            raise Denied("Invalid published SHA for publication listing")
        if branch is not None:
            check_branch(branch)
        store = cls._receipt_store(project_root)
        try:
            index = cls._read_key_index(store, policy)
            if index is None:  # The missing-index probe already proved emptiness.
                return {"publications": [], "total": 0, "truncated": False,
                        "scan_stopped": False, "next_cursor": None}
        except _InvalidCurrentIndex:
            index = None
        if not strict:
            page = cls._index_page(
                project_root, store, index, limit=limit, policy=policy, code_digest=code_digest,
                branch=branch, published_sha=published_sha, cursor_key=cursor_key)
            if page is not None:
                return page
        names = cls._receipt_names(project_root)
        entries, scan_stopped = cls._scan_receipts(
            project_root, names, strict=strict, policy=policy)
        matches = [entry for entry in entries
                   if (code_digest is None or entry[1]["code_digest"] == code_digest)
                   and (branch is None or entry[1]["branch"] == branch)
                   and (published_sha is None or entry[1]["published_sha"] == published_sha)]
        total = len(matches)
        matches.sort(key=lambda entry: entry[0], reverse=True)
        if cursor_key is not None:
            matches = [entry for entry in matches if entry[0] < cursor_key]
        page = matches[:limit]
        more = len(matches) > len(page)
        return {"publications": [summary for _, summary in page], "total": total,
                "truncated": more, "scan_stopped": scan_stopped,
                "next_cursor": _listing_cursor_token(page[-1][0]) if more else None}

    @classmethod
    def key_observation(cls, project_root: Path, *,
                        policy: EvidenceBounds | None = None) -> ReceiptKeyObservation:
        """Create a lazy, call-local observation of the writer-owned key index.

        No I/O happens here. The first answer reads the bounded index and
        compares its receipt-directory stamp. Receipt bytes are opened only
        when an exact key is selected, then checked against the SHA-256 pinned
        by that index. The result belongs to the caller and is never retained
        on the module or project/store object.
        """
        return ReceiptKeyObservation(
            project_root, policy if policy is not None else EvidenceBounds())

    @classmethod
    def receipt_for_key(cls, project_root: Path, branch: str, code_digest: str, *,
                        policy: EvidenceBounds,
                        observation: ReceiptKeyObservation | None = None) -> str | None:
        """Resolve the one receipt bound to a branch and whole-capture digest.

        Schema: a publication ID, or ``None`` for zero or ambiguous evidence.
        ``observation`` optionally supplies one call-local key inventory (see
        ``key_observation``) shared by several distinct keys; without it a
        fresh inventory is used for this call. It must belong to the same
        project root and policy, or the key is refused.
        Bounds: on a fresh observation the writer-owned index is one bounded
        fixed-path read and its directory stamp is checked. Only records for
        the requested key are read, with their create-only bound, and each
        byte string must match the SHA-256 pinned by the index. An ambiguous
        key remains unresolved after its records are validated. A supplied
        observation shares those exact reads. The bytes pass to receipt validation,
        whose process-local reuse is keyed by those bytes; no metadata witness
        authorizes validation reuse.
        A stale, incomplete or corrupt inventory is not proof of absence.
        """
        policy = policy if policy is not None else EvidenceBounds()
        check_branch(branch)
        if not isinstance(code_digest, str) or not DIGEST.fullmatch(code_digest):
            raise Denied("Invalid code digest for publication listing")
        if observation is None:
            observation = cls.key_observation(project_root, policy=policy)
        elif (not isinstance(observation, ReceiptKeyObservation)
              or observation.root != Path(project_root)
              or observation.policy != policy):
            raise Denied("Invalid publication key observation")
        return observation.resolve(branch, code_digest)

    def complete(self, intent: dict, published_sha: str, observation=None, *,
                 lineage_target=None, snapshot_id: str | None = None, snapshots=None,
                 branch_parent=_UNSET,
                 policy: EvidenceBounds | None = None) -> dict:
        if not isinstance(published_sha, str) or not SHA.fullmatch(published_sha):
            raise Denied(f"Invalid published SHA: {self.id}")
        receipt = {**intent, "published_sha": published_sha}
        bound = lineage_module.bind(observation, published_sha, lineage_target)
        if bound is not None:
            receipt["lineage"] = bound
        before_stamp = _directory_stamp(self.root)
        cls = type(self)
        if snapshot_id is not None:
            _check_snapshot_id(snapshot_id)
            receipt["snapshot_id"] = snapshot_id
        if branch_parent is not _UNSET:
            receipt["branch_parent"] = _check_branch_parent(branch_parent)
            self._check_contained_parent(self.root.parent.parent, receipt["branch"],
                                         receipt["branch_parent"])
        with kernel_lock(self.root.parent.parent / "locks" / "publication.lock"):
            if snapshot_id is not None:
                if snapshots is None or snapshots.root != self.root.parent.parent:
                    raise Denied("Invalid publication snapshot store")
                _check_snapshot_binding(snapshots, receipt)
            cls._write_with_key_index(self, receipt, "receipt",
                                     policy if policy is not None else EvidenceBounds(),
                                     before_stamp)
        return receipt


class ReceiptKeyObservation:
    """One bounded, call-local answer set for writer-indexed receipt keys.

    The first answer reads the current schema index once and checks its
    receipt-directory stamp. Index entries pin each record's SHA-256, so
    discovery can compare generations and branch keys without opening every
    receipt. Records for a selected key are read lazily and must match their
    digests before validation; ambiguous keys remain unresolved, and complete
    retention walks validate every entry.
    Bounds are one ``KEY_INDEX_BYTES`` index artifact and ``RECORD_BYTES`` per
    receipt; no record-count bound is applied. Only a missing index requires a
    bounded name probe. The observation dies with the call that owns it.
    """

    def __init__(self, project_root, policy, *, all_receipts=False):
        self.root = Path(project_root)
        self.policy = policy
        self._loaded = False
        self._error = None
        self._generation = None
        self._keys = {}
        self._entries = {}
        self._observed = {}
        self._all_receipts = all_receipts
        self._validated = {}
        self._snapshot_receipts = {}
        self._branch_keys = {}

    def _load(self):
        if not self._loaded:
            try:
                self._read_inventory()
            except (MizuError, OSError, ValueError) as exc:
                self._error = exc.with_traceback(None)
            self._loaded = True
        if self._error is not None:
            raise self._error.with_traceback(None)

    def _read_inventory(self):
        store = Publication._receipt_store(self.root)
        index = Publication._read_key_index(store, self.policy)
        if index is not None:
            if index["stamp"] != _directory_stamp(store.root):
                raise Denied("Publication evidence changed")
            if index["incomplete"]:
                raise Denied("Publication evidence scan incomplete")
            self._generation = digest(canonical(index))
            self._entries = {
                entry["publication_id"]: (entry["kind"], entry["sha256"])
                for entry in index["entries"]
            }
            for key in index["keys"]:
                self._keys.setdefault(
                    (key["branch"], key["code_digest"]), []).extend(key["publication_ids"])
            for (branch, code_digest), ids in self._keys.items():
                self._branch_keys.setdefault(branch, []).append((code_digest, ids))

    def generation(self):
        """Index-only change token, not proof that receipt bytes are unchanged."""
        self._load()
        return self._generation

    def unique_heads(self, branch):
        """Byte identities for incremental discovery, not a validated receipt."""
        self._load()
        for code, ids in self._branch_keys.get(branch, ()):
            if len(ids) == 1:
                entry = self._entries.get(ids[0])
                if entry is None:
                    raise Denied("Publication key index receipt mismatch")
                yield code, (ids[0], entry[1])

    def _validate_key_receipts(self, branch, code_digest, ids):
        for publication_id in ids:
            receipt = self._receipt(publication_id)
            if receipt["code_digest"] != code_digest or receipt["branch"] != branch:
                raise Denied("Publication key index receipt mismatch")

    def resolve_digest(self, code_digest) -> str | None:
        """Resolve only one publication across all branches."""
        self._load()
        branches = [branch for branch, code in self._keys if code == code_digest]
        if len(branches) != 1:
            for branch in branches:
                self._validate_key_receipts(branch, code_digest,
                                            self._keys[(branch, code_digest)])
            return None
        return self.resolve(branches[0], code_digest)

    def resolve(self, branch, code_digest) -> str | None:
        """Resolve one exact key from this observation's pinned inventory."""
        self._load()
        ids = self._keys.get((branch, code_digest), ())
        if ids:
            self._validate_key_receipts(branch, code_digest, ids)
        return ids[0] if len(ids) == 1 else None

    def _observe_receipt(self, publication_id):
        """Read one indexed record and pin the exact bytes for validation."""
        observed = self._observed.get(publication_id)
        if observed is not None:
            return observed
        entry = self._entries.get(publication_id)
        if entry is None:
            raise Denied("Publication evidence changed")
        kind, expected_sha = entry
        store = Publication._receipt_store_for_id(self.root, publication_id)
        name = _receipt_file_name(publication_id, kind)
        try:
            raw = safe_read(store.root, name, RECORD_BYTES)
        except FileNotFoundError as exc:
            raise Denied("Publication evidence changed") from exc
        sha = digest(raw)
        if sha != expected_sha:
            raise Denied("Publication evidence changed")
        observed = {kind: (raw, sha)}
        self._observed[publication_id] = observed
        return observed

    def _receipt(self, publication_id):
        if publication_id in self._validated:
            return self._validated[publication_id]
        observed = self._observe_receipt(publication_id)
        store = Publication._receipt_store_for_id(self.root, publication_id)
        receipt = Publication._validated_receipt(store, publication_id, observed=observed)
        # Discovery can revisit each key for several waiters and passes.
        # Retention streams all records once and needs no second inventory.
        if not self._all_receipts:
            self._validated[publication_id] = receipt
        return receipt

    def receipt(self, publication_id):
        """Copy the validated record from this observation, not a newer read."""
        self._load()
        return deepcopy(self._receipt(publication_id))

    def snapshot_receipts(self, branch, snapshots, *, strict=False):
        """Unique exact bindings for discovery. Ambiguity never selects a receipt."""
        if snapshots.root != self.root:
            raise Denied("Invalid publication snapshot store")
        self._load()
        if branch not in self._snapshot_receipts:
            receipts, error = [], None
            for code_digest, ids in self._branch_keys.get(branch, ()):
                if len(ids) != 1:
                    try:
                        self._validate_key_receipts(branch, code_digest, ids)
                    except (Denied, LimitExceeded, OSError, ValueError) as exc:
                        error = error or exc.with_traceback(None)
                    continue
                try:
                    # Only snapshot-bound receipts carry this member. Leave
                    # unmarked receipts on the existing on-demand validation
                    # path. Escaped names and UTF-16/32 need the full parser.
                    observed = self._observe_receipt(ids[0])
                    raw, _ = next(iter(observed.values()))
                    if b'"snapshot_id"' not in raw and b"\\u" not in raw and b"\0" not in raw:
                        continue
                    receipt = self._receipt(ids[0])
                    if (receipt["branch"], receipt["code_digest"]) != (branch, code_digest):
                        raise Denied("Publication key index receipt mismatch")
                    if "snapshot_id" in receipt:
                        _check_snapshot_binding(snapshots, receipt)
                        receipts.append(receipt)
                except (Denied, LimitExceeded, OSError, ValueError) as exc:
                    error = error or exc.with_traceback(None)
            receipts.sort(key=_receipt_order)
            self._snapshot_receipts[branch] = tuple(receipts), error
        receipts, error = self._snapshot_receipts[branch]
        if strict and error is not None:
            raise error.with_traceback(None)
        return (deepcopy(receipt) for receipt in receipts)

    def retained_receipts(self):
        """Complete retention inventory, including ambiguous keys, or fail closed."""
        if not self._all_receipts:
            raise Denied("Publication retention requires a complete inventory")
        self._load()
        for branch, keys in self._branch_keys.items():
            for code_digest, ids in keys:
                for publication_id in ids:
                    receipt = self._receipt(publication_id)
                    if (receipt["branch"], receipt["code_digest"]) != (branch, code_digest):
                        raise Denied("Publication key index receipt mismatch")
                    if "snapshot_id" in receipt:
                        yield receipt
