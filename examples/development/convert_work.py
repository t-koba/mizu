"""Convert work items into declared work messages.

Operator-run userland example, not a product command and not a runtime path.
It has two mutually exclusive modes.

Inventory mode::

    python3 examples/development/convert_work.py PROJECT \\
        [--limit N] [--closed N] [--dry-run]

``--limit`` and ``--closed`` set open and closed page sizes (1-100, defaults
25 and 10), not inventory caps. The CLI cursors page live inventory, not a
frozen snapshot, so keep the source and work queue quiesced throughout.
``MIZU_CONFIG`` selects a non-default private config; otherwise the CLI's
platform default applies.

Before paging, a read-only ``mizu work-items PROJECT --audit`` must report a
complete index with no divergence (or a provably empty source). Both sets
are then read to exact coverage through ``python3 -m mizu work-items``. The
converter checks the page count against the audited source count and rejects
missing or inconsistent pages before any append.
Each current row is appended through ``python3 -m mizu queue PROJECT write work --body -``
with a caller id and the host principal. A non-consuming host query exhausts
at most 64 indexed pages per item, discovering existing inventory projections
and archival chain events/seals that replay could select. The new projection
references these candidates in descending queue sequence, within the queue's
intrinsic refs bound. Its v2 id is the first 32 hex characters of SHA-256 over
canonical JSON ``[tag, body, refs]``. An existing current projection that
already covers all other candidates is reused. Re-run
inventory conversion once for projects with only v1 inventory projections;
those rows alone no longer provide a replay view.

Only keys declared in ``queues.toml`` ``[queues.work.schema]`` are emitted. The
inventory exposes bounded ``description_preview``, ``scope_preview`` and
``reason_preview`` values rather than full text; those previews are carried in
``body``/``scope``/``reason`` when present, with no undeclared truncation flags.
It exposes no ``checks``, so that declared field is omitted. A work-item holder
is a role name in the store and becomes a ``role:`` principal in the message.
Open inventory rows carry the source ``created_at`` verbatim as an aware ISO
instant; the CLI's closed rows omit it (use chain mode for closed creation
times). Closed rows carry ``snapshot_id`` mapped to ``snapshot``; open rows do
not expose one. Every row is validated before the first append;
a malformed row, invalid JSON or a CLI failure stops the run with a bounded
error.

Chain mode converts one item's whole stored revision chain, including its
creation record and a retirement sidecar if one exists::

    python3 examples/development/convert_work.py \\
        --project-root DIR --item wi_<32hex> [--dry-run]

DIR is the managed project's root (``data/projects/<name>`` under the selected
config); it must resolve to the same root selected by ``MIZU_CONFIG`` (or the
platform default) before chain reads or queue writes. Its directory name is the
project name passed to the public queue CLI. A creation record becomes a
``kind=item`` message, each numbered revision a
``kind=transition``, every revision that carries a wait also a ``kind=wait``
(the wait object is the message's declared ``body`` string), and each
done/dropped revision plus a retirement sidecar a ``kind=completion``. All
fields with a declared counterpart are carried in full: there are no previews,
no skipped declared fields and no guessed values; a field absent from a source
record stays absent from the message. Values are checked against both the
store's durable shape and the declared schema before any append. Revisions
must be contiguous from 2 to the highest numbered file, with no unknown or
unsafe directory entries, matching the store's fail-closed replay rule. Ids
are SHA-256 over compact JSON ``[chain tag, item id, revision, kind]`` (first
32 hex characters). All new chains use the v5 tag because the seed alone
carries the source ``created_at``. This preserves the retry fingerprints of
v1–v4 events. The declared ``smoke_refs`` list on item and
transition events and inside canonical wait payloads preserves live retention
pins. Each event after the seed directly references its predecessor, making
transitions, waits and completions discoverable with ``message_refs``. The
userland ``work_view.py`` selects the newest complete sealed v2–v5 chain for an
item and keeps older projections archival without deleting them. Version-3 seals bind the native terminal record digest for ordinary done and
dropped tails. Version-2 and newer seal manifests bind each
audited completion reopen's event id, revision, challenger and reason digest; the reopen event body and id stay unchanged, so
retrying an already-emitted chain remains safe. Older version-1 seals remain
readable, but a markerless done-to-open history cannot pass replay. After a
cutover, new facts use the selected converted chain identity; existing facts
are not rewritten. Store-only bookkeeping without a declared counterpart
(update timestamps and ordinary transition actors) is not renamed or
invented; declared completion proof fields are
carried by the event mapping. Delivery binding uses a separate declared
projection: when a transition source record carries ``delivery_schema``, its
body carries version 1 there and a bounded canonical ``delivery`` string with
the exact
``{snapshot_id, code_digest, binding_rev, scope_digest}`` queue object, or
canonical ``null`` when the source carries the schema but no binding.
``scope_digest`` is SHA-256 over the canonical scope or null when there is no
scope, taken at the binding revision as userland provenance only. A historical
object is preserved exactly across a later scope revision: it stays
valid history with its binding-revision digest unchanged. A new or rebound
delivery is established doing-to-doing at its binding revision with a
``scope_digest`` matching the scope in force there; omission never infers,
clears, or rebinds. Scope itself stays descriptive text and never gates
editing, binding, or completion. A completion reopen's original challenger is the explicit exception
carried in the seal. A completion carries both the canonical SHA-256 digest
of its seven-field completion-proof bundle as `proof` and that bundle's
canonical JSON bytes as
the declared `proof_bundle` string, bounded to the durable event ceiling, so a
reader can inspect what was attested after the dedicated store is retired.

Inventory mode also reads the declared queue through a non-consuming indexed
query; chain mode reads one stored history. Both require the development work
queue declaration and append only host-authored
archival messages and change no runtime authority: the dedicated work-item store
remains authoritative until cutover. There is no runtime dual-write or product
migration command.
"""
from __future__ import annotations

import argparse
from dataclasses import replace
import datetime as dt
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import tomllib
from pathlib import Path

QUEUE = "work"
SCHEMA_FILE = Path(__file__).resolve().parent / "queues.toml"
SOURCE = Path(__file__).resolve().parents[2] / "src"
INVENTORY_TAG = "work-item-conversion-v2"
INVENTORY_QUERY_PAGES = 64
CHAIN_TAG = "work-item-chain-conversion-v2"
RESOLVED_CHAIN_TAG = "work-item-chain-conversion-v3"
SMOKE_CHAIN_TAG = "work-item-chain-conversion-v4"
CREATED_CHAIN_TAG = "work-item-chain-conversion-v5"
CHAIN_SEAL_TAG = "work-item-chain-seal-v1"
CHAIN_SEAL_REASON = "chain-seal-v1"
WAIT_RESOLUTION_REASON = "mizu:wait-resolution-v1"
RESERVED_TRANSITION_REASONS = (WAIT_RESOLUTION_REASON, CHAIN_SEAL_REASON)
ERROR_CHARS = 600
INVENTORY_PAGE_ROWS = 100
INVENTORY_CURSOR_CHARS = 128

# Store bounds are restated so conversion validation does not depend on
# product internals; config loading below binds the explicit root to the CLI.
MAX_FILE_BYTES = 131072
MAX_EVENT_BYTES = 131593
MAX_REVISIONS = 256
MAX_REOPEN_REV = 252
# Two source revisions per challenge bound tuples inside the declared seal body.
MAX_REOPEN_EVENTS = MAX_REVISIONS // 2
MAX_WAIT_BYTES = 4096
MAX_SMOKE_REFS = 64
# Canonical source wait-resolution record bound, including its proof envelope.
MAX_WAIT_RESOLUTION_BYTES = 521
MAX_DIRECTORY_ENTRIES = MAX_REVISIONS + 3
MAX_TEXT = 4000
MAX_TITLE = 200

MESSAGE_ID = re.compile(r"[0-9a-f]{32}\Z")
ITEM_ID = re.compile(r"wi_[0-9a-f]{32}\Z")
ROLE = re.compile(r"[a-z][a-z0-9_-]{0,62}\Z")
IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
PRINCIPAL = re.compile(r"(?:role:(?:\*|[a-z][a-z0-9_-]{0,62})|host|operator)\Z")
DIGEST = re.compile(r"[0-9a-f]{64}\Z")
SMOKE_ID = re.compile(r"[0-9a-f]{32}\Z")
REVISION_FILE = re.compile(r"(?:[2-9]|[1-9][0-9]{1,2})\.json\Z")
TEMP_FILE = re.compile(r"\.new-[A-Za-z0-9_]{8}\Z")
STATUSES = frozenset({"open", "doing", "blocked", "done", "dropped"})
CHAIN_EVENT_KINDS = frozenset({"item", "transition", "wait", "completion"})
MAX_ORIGIN_CHARS = 512
MAX_ORIGIN_MESSAGE_CHARS = 4096
MAX_SCOPE_CHARS = 4000
PREVIEW_KEYS = frozenset({"description_preview", "scope_preview", "reason_preview"})

if str(SOURCE) not in sys.path:
    sys.path.insert(0, str(SOURCE))
from mizu import platform as _platform  # noqa: E402
from mizu.config import load as _load_config  # noqa: E402
from mizu.errors import MizuError  # noqa: E402
from mizu.kernel.queue_query import MAX_CURSOR_CHARS, MAX_ROWS, query_queue  # noqa: E402
from mizu.kernel.queues import MAX_REFS, QueueStore  # noqa: E402

SEED_KEYS = frozenset({"id", "title", "origin", "status", "rev", "holder",
                       "created_at", "updated_at"})
SEED_OPTIONAL = frozenset({"description", "scope", "smoke_refs"})
DIRECT_KEYS = frozenset({"kind", "actor", "idempotency_key", "work_item"})
IMPORTED_KEYS = frozenset({"kind", "work_item"})
REVISION_KEYS = frozenset({"id", "title", "origin", "status", "rev", "holder",
                           "created_at", "updated_at", "actor", "transition",
                           "reason", "wait", "snapshot_id"})
REVISION_OPTIONAL = frozenset({"description", "scope", "smoke_refs", "verification",
                               "delivered_tree", "delivery_schema", "delivery",
                               "verification_scope", "blocked_since", "wait_resolution",
                               "completion_policy", "completion_evidence", "reopen",
                               "checks"})
RETIREMENT_KEYS = frozenset({"schema", "request", "request_sha256", "chain_sha256",
                             "created_at"})
RETIREMENT_REQUEST_KEYS = frozenset({"id", "expected_rev", "status", "actor", "reason"})


class ConversionError(Exception):
    """A bounded, fail-closed refusal; no event is guessed or partially written."""


def bounded(text: str) -> str:
    text = " ".join(str(text).split())
    return text if len(text) <= ERROR_CHARS else text[:ERROR_CHARS] + "..."


def marked(root):
    try:
        (root / "smoke-ownership.json").lstat()
    except FileNotFoundError:
        return False
    except OSError:
        raise ConversionError("cannot establish smoke ownership") from None
    return True


def check_work_policy(root, actual, rehearsal, *, ownership=False, activate=False):
    """Pre-marker scans accept either exact policy; handoff requires worker only."""
    if not activate and not marked(root) and (not ownership or actual == rehearsal):
        return
    expected = replace(rehearsal, write=("role:worker",), generic_write=False,
                       remove=(), replace=())
    if actual != expected:
        raise ValueError("unexpected work queue declaration")


def selected_config():
    path = os.environ.get("MIZU_CONFIG")
    return _load_config(Path(path) if path else _platform.default_config_file())


def configured_project_root(name: str) -> Path:
    """Resolve the same managed root used by this module's public CLI helper."""
    try:
        config = selected_config()
        root = (config.data / "projects" / name).resolve(strict=True)
        if not root.is_dir():
            raise OSError("configured project root is not a directory")
        return root
    except (MizuError, OSError, RuntimeError, ValueError, TypeError,
            KeyError, AttributeError):
        raise ConversionError("cannot resolve the configured project root") from None


def bind_project_root(supplied: Path, name: str) -> Path:
    """Require direct store reads and public CLI operations to address one root."""
    if not isinstance(name, str) or not IDENTIFIER.fullmatch(name):
        raise ConversionError("invalid project name")
    try:
        if supplied.is_symlink():
            raise OSError("supplied project root is a symlink")
        root = supplied.resolve(strict=True)
        if not root.is_dir():
            raise OSError("supplied project root is not a directory")
    except (OSError, RuntimeError):
        raise ConversionError("cannot resolve the supplied project root") from None
    if root != configured_project_root(name):
        raise ConversionError("supplied project root does not match configured project root")
    return root


def canonical(value: object) -> bytes:
    """The store's canonical JSON framing, used only for identity bindings."""
    return (json.dumps(value, ensure_ascii=False, sort_keys=True,
                       separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")


def reject_constant(value: str):
    raise ValueError("non-finite JSON constant")


def cli(argv: list[str], *, stdin: str | None = None) -> str:
    """Invoke the public CLI over UTF-8 pipes, with bounded, fail-closed detail."""
    command = [sys.executable, "-m", "mizu"]
    config = os.environ.get("MIZU_CONFIG")
    if config:
        command += ["--config", config]
    command += argv
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        part for part in (str(SOURCE), env.get("PYTHONPATH", "")) if part)
    # This helper owns the byte framing on both pipes: pin the child's text
    # encoding so an inherited locale or PYTHONIOENCODING cannot reinterpret it.
    env["PYTHONIOENCODING"] = "utf-8"
    payload = stdin.encode("utf-8") if stdin is not None else None
    try:
        result = subprocess.run(command, input=payload, capture_output=True,
                                text=False, env=env, timeout=120, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        raise ConversionError("CLI invocation failed: " + bounded(exc)) from exc
    try:
        stdout = result.stdout.decode("utf-8")
        stderr = result.stderr.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ConversionError("CLI output is not UTF-8: " + bounded(exc)) from exc
    if result.returncode != 0:
        detail = stderr.strip() or stdout.strip() or "no diagnostic"
        raise ConversionError("CLI failed: " + bounded(detail))
    return stdout


def declaration() -> dict:
    try:
        raw = tomllib.loads(SCHEMA_FILE.read_text(encoding="utf-8"))
        schema = raw["queues"][QUEUE]["schema"]
        if not isinstance(schema, dict):
            raise ConversionError("work queue schema is not a table")
        return schema
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise ConversionError("cannot read work queue schema: " + bounded(exc)) from exc


def validate(value: object, spec: dict, where: str) -> None:
    """Enforce the declared shape of one emitted field, using its own bounds."""
    kind = spec.get("type")
    if kind == "instant":
        timestamp(value, where)
        return
    if value is None:
        if spec.get("required"):
            raise ConversionError(f"{where} is required")
        return
    if kind == "string":
        if not isinstance(value, str) or len(value) > spec.get("max", 1 << 20):
            raise ConversionError(f"{where} exceeds its declared string bound")
        if spec.get("values") and value not in spec["values"]:
            raise ConversionError(f"{where} has a value outside the declaration")
    elif kind == "integer":
        if (type(value) is not int or (spec.get("min") is not None and value < spec["min"])
                or (spec.get("max") is not None and value > spec["max"])):
            raise ConversionError(f"{where} is outside its declared integer bound")
    elif kind == "digest":
        if not isinstance(value, str) or not DIGEST.fullmatch(value):
            raise ConversionError(f"{where} is not a declared digest")
    elif kind == "principal":
        if not isinstance(value, str) or not PRINCIPAL.fullmatch(value):
            raise ConversionError(f"{where} is not a declared principal")
    elif kind == "list":
        item_spec = spec.get("item")
        if not isinstance(value, list) or len(value) > spec.get("max_items", 0) or not isinstance(item_spec, dict):
            raise ConversionError(f"{where} exceeds its declared list bound")
        for index, entry in enumerate(value):
            validate(entry, item_spec, f"{where}[{index}]")
    else:
        raise ConversionError(f"{where} has an unsupported declared type")


def declared(schema: dict, name: str) -> dict:
    spec = schema.get(name)
    if not isinstance(spec, dict):
        raise ConversionError(f"{name} is not declared in the work queue")
    return spec


def preview(row: dict, fields: tuple[str, ...], dest: str, body: dict, schema: dict) -> None:
    for key in fields:
        if key in row:
            value = row[key]
            if value is None:
                return
            if not isinstance(value, str):
                raise ConversionError(f"malformed inventory row: {key} is not a string")
            validate(value, declared(schema, dest), dest)
            body[dest] = value
            return


def holder_of(row: dict, schema: dict) -> str | None:
    if "holder" not in row or row["holder"] is None:
        return None
    value = row["holder"]
    if not isinstance(value, str):
        raise ConversionError("malformed inventory row: holder is not a string")
    if PRINCIPAL.fullmatch(value):
        principal = value
    elif ROLE.fullmatch(value):
        principal = "role:" + value
    else:
        raise ConversionError("malformed inventory row: unrecognised holder")
    validate(principal, declared(schema, "holder"), "holder")
    return principal


def _identity(tag: str, item: str, rev: object, kind: object) -> str:
    seed = json.dumps([tag, item, rev, kind], separators=(",", ":"),
                      ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(seed).hexdigest()[:32]


def legacy_inventory_id(item: str, rev: int, status: str) -> str:
    return _identity("work-item-conversion-v1", item, rev, status)


def inventory_id(body: dict, refs: list[str]) -> str:
    return hashlib.sha256(canonical([INVENTORY_TAG, body, refs])).hexdigest()[:32]


def inventory_version(body: dict, identifier: str, refs: object) -> int:
    """Identify an inventory envelope independently of its author."""
    item, rev, status = body.get("item"), body.get("rev"), body.get("status")
    if (body.get("kind") != "item" or not isinstance(item, str) or not ITEM_ID.fullmatch(item)
            or type(rev) is not int or not 1 <= rev <= MAX_REVISIONS
            or not isinstance(status, str) or status not in STATUSES
            or not isinstance(body.get("title"), str) or not isinstance(refs, list) or len(refs) > MAX_REFS
            or any(not isinstance(ref, str) or not MESSAGE_ID.fullmatch(ref) for ref in refs)):
        return 0
    if identifier == inventory_id(body, refs):
        return 2
    if not refs and identifier == legacy_inventory_id(item, rev, status):
        return 1
    return 0


def chain_message_id(item: str, rev: int, kind: str) -> str:
    return _identity(CHAIN_TAG, item, rev, kind)


def chain_message_id_v3(item: str, rev: int, kind: str) -> str:
    """Use fresh identities when proof-bearing resolution bodies are added."""
    return _identity(RESOLVED_CHAIN_TAG, item, rev, kind)


def chain_message_id_v4(item: str, rev: int, kind: str) -> str:
    """Use fresh identities when smoke-reference bodies are added."""
    return _identity(SMOKE_CHAIN_TAG, item, rev, kind)


def chain_message_id_v5(item: str, rev: int, kind: str) -> str:
    """Use a fresh generation for chains carrying the source creation time."""
    return _identity(CREATED_CHAIN_TAG, item, rev, kind)


def legacy_chain_message_id(item: str, rev: int, kind: str) -> str:
    return _identity("work-item-chain-conversion-v1", item, rev, kind)


def chain_event_version(item: str, rev: int, kind: str, identifier: str) -> int:
    """Classify deterministic chain events independently of their author."""
    if kind in CHAIN_EVENT_KINDS:
        versions = (legacy_chain_message_id, chain_message_id, chain_message_id_v3,
                    chain_message_id_v4, chain_message_id_v5)
        for version in range(len(versions), 0, -1):
            if identifier == versions[version - 1](item, rev, kind):
                return version
    return 0


def chain_manifest(messages: list[dict], reopens: list[list] | None = None,
                   native_digest: str | None = None) -> dict:
    """Commit to converted events and any audited reopen markers."""
    events = [{"id": row["id"], "body": row["body"], "refs": row.get("refs", [])}
              for row in messages]
    last = events[-1]["id"] if events else ""
    metadata = {}
    version = 1
    if reopens:
        if len(reopens) > MAX_REOPEN_EVENTS:
            raise ConversionError("completion reopen manifest exceeds its event bound")
        metadata["reopens"] = reopens
        version = 2
    if native_digest is not None:
        metadata["native_digest"] = native_digest
        version = 3
    material = dict(events=events, **metadata) if metadata else events
    return {"version": version, "count": len(events), "last": last,
            "digest": hashlib.sha256(canonical(material)).hexdigest(), **metadata}


def chain_seal_id(item: str, count: int, digest: str) -> str:
    return _identity(CHAIN_SEAL_TAG, item, count, digest)


def inventory_body(row: object, schema: dict) -> dict:
    """Build and validate one declared inventory body; refuse any malformed row."""
    if not isinstance(row, dict):
        raise ConversionError("malformed inventory row: not an object")
    item, rev = row.get("id"), row.get("rev")
    status, title = row.get("status"), row.get("title")
    if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
        raise ConversionError("malformed inventory row: invalid item id")
    if type(rev) is not int or rev < 1:
        raise ConversionError("malformed inventory row: invalid revision")
    if not isinstance(title, str):
        raise ConversionError("malformed inventory row: title is not a string")
    if not isinstance(status, str):
        raise ConversionError("malformed inventory row: status is not a string")

    body = {"kind": "item", "item": item, "rev": rev, "title": title, "status": status}
    if "created_at" in row:
        body["created_at"] = row["created_at"]
    preview(row, ("description", "description_preview"), "body", body, schema)
    preview(row, ("scope", "scope_preview"), "scope", body, schema)
    preview(row, ("reason", "reason_preview"), "reason", body, schema)
    holder = holder_of(row, schema)
    if holder is not None:
        body["holder"] = holder
    if row.get("snapshot_id") is not None:
        snapshot = row["snapshot_id"]
        validate(snapshot, declared(schema, "snapshot"), "snapshot")
        body["snapshot"] = snapshot
    if "checks" in row:
        validate(row["checks"], declared(schema, "checks"), "checks")
        body["checks"] = row["checks"]

    if "scope" in body:
        scope_field(body["scope"])
    unknown = set(body) - set(schema)
    if unknown:
        raise ConversionError("undeclared work fields: " + ", ".join(sorted(unknown)))
    for name, value in body.items():
        validate(value, schema[name], name)
    return body


def _archival_chain_candidate(body: dict, identifier: str) -> bool:
    """Identify host-authored event ids or seals that can anchor replay fallback."""
    item, rev, kind = body.get("item"), body.get("rev"), body.get("kind")
    if not isinstance(item, str) or ITEM_ID.fullmatch(item) is None:
        return False
    if kind == "transition" and body.get("reason") == CHAIN_SEAL_REASON:
        return True
    return (isinstance(kind, str) and type(rev) is int and 1 <= rev <= MAX_REVISIONS
            and chain_event_version(item, rev, kind, identifier) > 0)


def inventory_candidates(store: QueueStore, item: str) -> dict[str, dict]:
    """Read every older host projection or archival chain row a replay may select."""
    query = {"scope": {"field": "body.item", "value": item}, "count": True,
             "where": {"op": "eq", "field": "author", "value": "host"},
             "select": ["seq", "id", "author", "removed", "message"]}
    cursor = view_at = last_seq = None
    cursors, seen, candidates = set(), set(), {}
    for _ in range(INVENTORY_QUERY_PAGES):
        page = query_queue(store, QUEUE, "host", query=query, cursor=cursor)
        if not isinstance(page, dict):
            raise ConversionError("invalid inventory query page")
        rows, stamp = page.get("rows"), page.get("view_at")
        if (not isinstance(rows, list) or len(rows) > MAX_ROWS or "next" not in page
                or not isinstance(stamp, str) or not stamp.strip()
                or (view_at is not None and stamp != view_at)):
            raise ConversionError("invalid inventory query page or view")
        view_at = stamp
        for row in rows:
            if not isinstance(row, dict):
                raise ConversionError("invalid inventory query row")
            seq, identifier, envelope = row.get("seq"), row.get("id"), row.get("message")
            if (type(seq) is not int or seq < 1 or (last_seq is not None and seq >= last_seq)
                    or not isinstance(identifier, str) or not MESSAGE_ID.fullmatch(identifier)
                    or identifier in seen or row.get("author") != "host"
                    or row.get("removed") is not False or not isinstance(envelope, dict)
                    or set(envelope) != {"body", "refs"}):
                raise ConversionError("invalid or unavailable inventory query message")
            body, refs = envelope["body"], envelope["refs"]
            if not isinstance(body, dict) or body.get("item") != item:
                raise ConversionError("invalid inventory query body")
            last_seq = seq
            seen.add(identifier)
            if (inventory_version(body, identifier, refs)
                    or _archival_chain_candidate(body, identifier)):
                candidates[identifier] = envelope
                # One current projection can cover MAX_REFS other rows.
                if len(candidates) > MAX_REFS + 1:
                    raise ConversionError("inventory history exceeds the queue refs bound")
        cursor = page["next"]
        if cursor is None:
            if (page.get("more") is not False or page.get("pending") is not False
                    or type(page.get("count")) is not int or page["count"] != len(seen)):
                raise ConversionError("inventory query did not prove complete coverage")
            return candidates
        if (not isinstance(cursor, str) or not cursor.strip() or len(cursor) > MAX_CURSOR_CHARS
                or cursor in cursors or page.get("pending") is not True
                or "more" not in page or page["more"] is not None or page.get("count") is not None):
            raise ConversionError("invalid inventory query continuation")
        cursors.add(cursor)
    raise ConversionError("inventory query exceeds its page bound")


def inventory_plan(store: QueueStore, body: dict) -> dict:
    candidates = inventory_candidates(store, body["item"])
    if any(candidate["body"]["rev"] > body["rev"]
           for candidate in candidates.values()):
        raise ConversionError("inventory source revision precedes an existing projection")
    refs = list(candidates)
    if refs:
        # Only the newest candidate could already reference all the others.
        latest = candidates[refs[0]]
        if (latest["body"] == body and latest["refs"] == refs[1:]
                and refs[0] == inventory_id(body, latest["refs"])):
            return {"id": refs[0], **latest}
    if len(refs) > MAX_REFS:
        raise ConversionError("inventory history exceeds the queue refs bound")
    return {"id": inventory_id(body, refs), "body": body, "refs": refs}


def _source_index_count(project: str) -> int:
    """Require a complete source-count and index-divergence audit."""
    try:
        audit = json.loads(cli(["work-items", project, "--audit"]),
                           parse_constant=reject_constant)
    except (ValueError, TypeError, RecursionError) as exc:
        raise ConversionError("invalid source index audit: " + bounded(exc)) from exc
    if not isinstance(audit, dict):
        raise ConversionError("malformed source index audit: not an object")
    count = audit.get("items")
    # ``consistent`` also covers optional check-job state and strict store
    # replay. The source count plus zero divergence establish ID coverage;
    # chain mode separately validates every indexed chain in its legacy shape.
    corrupt_count = audit.get("corrupt_count")
    corrupt = audit.get("corrupt")
    divergent_count = audit.get("divergent_count")
    divergent = audit.get("divergent")
    empty_missing_index = (count == 0 and audit.get("index") == "missing"
                           and corrupt_count == 0 and corrupt == [])
    if (type(count) is not int or count < 0
            or (audit.get("index") != "complete" and not empty_missing_index)
            or type(audit.get("consistent")) is not bool
            or audit.get("repaired") is not False
            or type(corrupt_count) is not int or not 0 <= corrupt_count <= count
            or not isinstance(corrupt, list)
            or type(divergent_count) is not int or divergent_count != 0
            or not isinstance(divergent, list) or divergent != []):
        raise ConversionError("work-item source/index audit is incomplete or divergent")
    return count


def _inventory_page(project: str, *, limit: int, closed: int,
                    cursor: str | None = None, closed_cursor: str | None = None) -> dict:
    args = ["work-items", project, "--limit", str(limit), "--closed", str(closed)]
    if cursor is not None:
        args += ["--cursor", cursor]
    if closed_cursor is not None:
        args += ["--closed-cursor", closed_cursor]
    try:
        page = json.loads(cli(args), parse_constant=reject_constant)
    except (ValueError, TypeError, RecursionError) as exc:
        raise ConversionError("invalid inventory JSON: " + bounded(exc)) from exc
    if not isinstance(page, dict):
        raise ConversionError("malformed inventory: not an object")
    return page


def read_inventory(project: str, *, limit: int = INVENTORY_PAGE_ROWS,
                   closed: int = INVENTORY_PAGE_ROWS) -> list[dict]:
    """Read exact CLI pages after a quiesced source-count/index preflight."""
    limit = integer(limit, 1, INVENTORY_PAGE_ROWS, "--limit")
    closed = integer(closed, 1, INVENTORY_PAGE_ROWS, "--closed")
    source_count = _source_index_count(project)
    first = _inventory_page(project, limit=limit, closed=closed, closed_cursor="")
    result, seen = [], set()
    for section, size in (("open", limit), ("closed", closed)):
        page = first.get(section)
        cursor, total, consumed = None, None, 0
        cursors = set()
        while True:
            error = f"malformed inventory: {section} page"
            if not isinstance(page, dict):
                raise ConversionError(f"{error} is not an object")
            if "cursor" not in page or page["cursor"] != cursor:
                raise ConversionError(f"{error} input cursor disagrees")
            items, count = page.get("items"), page.get("total")
            if not isinstance(items, list) or len(items) > size:
                raise ConversionError(f"{error} has no bounded item list")
            if type(count) is not int or count < 0 or (total is not None and total != count):
                raise ConversionError(f"{error} total disagrees")
            total = count
            consumed += len(items)
            remaining = total - consumed
            overflow = page.get("overflow_count")
            if remaining < 0 or type(overflow) is not int or overflow != remaining:
                raise ConversionError(f"{error} overflow disagrees with coverage")
            more = remaining > 0
            if (page.get("truncated") is not more
                    or page.get("coverage_complete", section == "open") is not True):
                raise ConversionError(f"{error} coverage flags disagree")
            following = page.get("next_cursor")
            if more:
                if (not items or not isinstance(following, str)
                        or not 0 < len(following) <= INVENTORY_CURSOR_CHARS or following in cursors):
                    raise ConversionError(f"{error} has no advancing next cursor")
            elif "next_cursor" not in page or following is not None:
                raise ConversionError(f"{error} must end with a null next cursor")
            for row in items:
                item = row.get("id") if isinstance(row, dict) else None
                if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
                    raise ConversionError(f"{error} has an invalid work item id")
                if item in seen:
                    raise ConversionError("malformed inventory: duplicate work item")
                seen.add(item)
                result.append(row)
            if not more:
                break
            cursor = following
            cursors.add(cursor)
            # Only the section being continued is consumed; minimize the other page.
            if section == "open":
                page = _inventory_page(project, limit=size, closed=0, cursor=cursor).get(section)
            else:
                page = _inventory_page(project, limit=1, closed=size, closed_cursor=cursor).get(section)
    if len(result) != source_count:
        raise ConversionError("complete inventory count disagrees with source index audit")
    return result


# ---- Chain mode: bounded, read-only replay of one item's stored records ----

def _reparse(info: os.stat_result) -> bool:
    return bool(getattr(info, "st_file_attributes", 0) & 0x400)


def pinned_store_directory(root: Path, item: str) -> Path:
    """Refuse any symlink or reparse component from the root to the item."""
    directory = root / "work-items" / item
    components = (root, root / "work-items", directory)
    try:
        infos = [component.lstat() for component in components]
    except OSError:
        raise ConversionError("work item is missing or unreadable") from None
    for info in infos:
        if (not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode)
                or _reparse(info)):
            raise ConversionError("work item path is not a pinned store directory")
    return directory


def read_store_file(root: Path, item: str, name: str, maximum: int) -> dict:
    """Read one pinned regular store file, refusing paths, links and oversize."""
    path = pinned_store_directory(root, item) / name
    try:
        info = path.lstat()
    except OSError:
        raise ConversionError(f"{name} is missing or unreadable") from None
    if (not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode)
            or _reparse(info) or info.st_nlink != 1):
        raise ConversionError(f"{name} is not a regular store file")
    if info.st_size > maximum:
        raise ConversionError(f"{name} exceeds its byte bound")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        raise ConversionError(f"{name} cannot be opened") from None
    with os.fdopen(fd, "rb") as stream:
        raw = stream.read(maximum + 1)
        after = os.fstat(stream.fileno())
    if len(raw) > maximum or after.st_size > maximum or not stat.S_ISREG(after.st_mode):
        raise ConversionError(f"{name} exceeds its byte bound")
    try:
        value = json.loads(raw, parse_constant=reject_constant)
    except (ValueError, UnicodeError, RecursionError):
        raise ConversionError(f"{name} is not valid JSON") from None
    if not isinstance(value, dict):
        raise ConversionError(f"{name} is not an object")
    return value


def revision_numbers(root: Path, item: str) -> list[int]:
    """Enumerate contiguous regular revisions, ignoring recognized temporaries."""
    directory = pinned_store_directory(root, item)
    try:
        with os.scandir(directory) as entries:
            names = sorted(entry.name for entry in entries)
    except OSError:
        raise ConversionError("work item directory cannot be scanned") from None
    if len(names) > MAX_DIRECTORY_ENTRIES:
        raise ConversionError("work item directory exceeds its entry bound")
    revisions, temporaries, committed = [], [], []
    for name in names:
        if name in ("create.json", "retirement.json"):
            try:
                info = (directory / name).lstat()
            except OSError:
                continue  # read_store_file reports the required creation record.
            if stat.S_ISREG(info.st_mode):
                committed.append((info.st_dev, info.st_ino))
            continue
        if TEMP_FILE.fullmatch(name):
            temporaries.append(name)
            continue
        if REVISION_FILE.fullmatch(name) is None:
            raise ConversionError("unexpected work-item directory entry")
        revision = int(name[:-5])
        if revision > MAX_REVISIONS:
            raise ConversionError("work-item history exceeds its revision bound")
        try:
            info = (directory / name).lstat()
        except OSError:
            raise ConversionError("work-item revision is unreadable") from None
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ConversionError("work-item revision is not a regular file")
        committed.append((info.st_dev, info.st_ino))
        revisions.append(revision)
    # Match the store's ordinary read: a lone regular temporary is an
    # uncommitted leftover, and a second link is accepted only when exactly one
    # committed record identifies the same inode. Anything else fails closed.
    for name in temporaries:
        try:
            info = (directory / name).lstat()
        except OSError:
            raise ConversionError("unrecognized work-item temporary") from None
        if not stat.S_ISREG(info.st_mode) or _reparse(info):
            raise ConversionError("unrecognized work-item temporary")
        if info.st_nlink == 1:
            continue
        if info.st_nlink == 2 and committed.count((info.st_dev, info.st_ino)) == 1:
            continue
        raise ConversionError("unrecognized work-item temporary")
    if sorted(revisions) != list(range(2, len(revisions) + 2)):
        raise ConversionError("gapped work-item history")
    return sorted(revisions)


def text_field(value: object, where: str, *, limit: int = MAX_TEXT) -> str:
    if (not isinstance(value, str) or not 1 <= len(value) <= limit
            or not value.strip() or "\x00" in value):
        raise ConversionError(f"{where} is not full bounded text")
    return value


def timestamp(value: object, where: str) -> dt.datetime:
    if not isinstance(value, str) or len(value) > 64:  # Declared instant bound.
        raise ConversionError(f"{where} is not a timestamp")
    try:
        moment = dt.datetime.fromisoformat(value)
    except (ValueError, OverflowError):
        raise ConversionError(f"{where} is not a timestamp") from None
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ConversionError(f"{where} is not an aware timestamp")
    return moment


def delivery_field(value: object) -> None:
    """One canonical queue binding shape for transitions and proofs."""
    if not isinstance(value, dict) or set(value) != {"snapshot_id", "code_digest", "scope_digest", "binding_rev"}:
        raise ConversionError("work delivery binding has an unexpected shape")
    if not all(isinstance(value[k], str) and DIGEST.fullmatch(value[k])
               for k in ("snapshot_id", "code_digest")):
        raise ConversionError("work delivery snapshot binding is invalid")
    scope_digest = value["scope_digest"]
    if scope_digest is not None and (not isinstance(scope_digest, str) or not DIGEST.fullmatch(scope_digest)):
        raise ConversionError("work delivery scope binding is invalid")
    if type(value["binding_rev"]) is not int or not 1 <= value["binding_rev"] <= MAX_REVISIONS:
        raise ConversionError("work delivery binding revision is invalid")


def queue_scope_digest(scope: object) -> str | None:
    """SHA-256 over the canonical scope, or None when there is no scope."""
    if scope is None:
        return None
    return hashlib.sha256(canonical(scope)).hexdigest()


def scope_field(value: object) -> None:
    """Validate one source-compatible work-item scope string."""
    if (not isinstance(value, str) or not 1 <= len(value) <= MAX_SCOPE_CHARS
            or not value.strip() or "\x00" in value):
        raise ConversionError("work-item scope is malformed")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ConversionError("work-item scope is malformed") from None


def origin_field(value: object) -> None:
    if value is None:
        return
    if isinstance(value, str):
        if not 1 <= len(value) <= MAX_ORIGIN_CHARS or not value.strip() or "\x00" in value:
            raise ConversionError("work-item origin is malformed")
        return
    if isinstance(value, dict):
        try:
            if len(canonical(value)) <= MAX_ORIGIN_CHARS:
                return
        except (ValueError, TypeError, RecursionError):
            pass
    raise ConversionError("work-item origin is malformed")


def smoke_refs_field(value: object, where: str = "work-item smoke_refs") -> None:
    if (not isinstance(value, list) or len(value) > MAX_SMOKE_REFS
            or any(not isinstance(ref, str) or not SMOKE_ID.fullmatch(ref) for ref in value)
            or len(set(value)) != len(value)):
        raise ConversionError(f"{where} are malformed")


def wait_field(value: object) -> None:
    if not isinstance(value, dict) or not isinstance(value.get("kind"), str) or not value["kind"].strip():
        raise ConversionError("work-item wait is malformed")
    if "smoke_refs" in value:
        smoke_refs_field(value["smoke_refs"], "work-item wait smoke_refs")
    try:
        size = len(canonical(value))
    except (ValueError, TypeError, RecursionError):
        raise ConversionError("work-item wait is malformed") from None
    if size > MAX_WAIT_BYTES:
        raise ConversionError("work-item wait exceeds its byte bound")


def checks_field(value: object) -> None:
    if (not isinstance(value, list) or len(value) > 64
            or any(not isinstance(entry, str) or len(entry) > 256 for entry in value)):
        raise ConversionError("work-item checks are malformed")


def validate_seed(seed: object, item: str, *, imported: bool) -> dict:
    if not isinstance(seed, dict):
        raise ConversionError("create.json has no work item")
    keys = frozenset(seed)
    allowed = SEED_KEYS | SEED_OPTIONAL | ({"wait"} if imported else set())
    if not SEED_KEYS <= keys or not keys <= allowed or PREVIEW_KEYS & keys:
        raise ConversionError("create.json has an unexpected work-item shape")
    blocked = imported and "wait" in seed
    if seed["id"] != item or not ITEM_ID.fullmatch(item):
        raise ConversionError("create.json item identity is invalid")
    if type(seed["rev"]) is not int or seed["rev"] != 1:
        raise ConversionError("create.json revision is invalid")
    if seed["status"] != ("blocked" if blocked else "open"):
        raise ConversionError("create.json status is invalid")
    if seed["holder"] is not None:
        raise ConversionError("create.json holder must be null")
    if not isinstance(seed["title"], str) or not 1 <= len(seed["title"]) <= MAX_TITLE:
        raise ConversionError("create.json title is invalid")
    if "description" in seed:
        text_field(seed["description"], "create.json description")
    if "scope" in seed:
        text_field(seed["scope"], "create.json scope")
    if "checks" in seed:
        checks_field(seed["checks"])
    if "smoke_refs" in seed:
        smoke_refs_field(seed["smoke_refs"], "create.json smoke_refs")
    if "wait" in seed:
        wait_field(seed["wait"])
    origin_field(seed["origin"])
    timestamp(seed["created_at"], "create.json created_at")
    if seed["updated_at"] != seed["created_at"]:
        raise ConversionError("create.json timestamps disagree")
    return seed


def validate_creation(creation: dict, item: str) -> dict:
    kind = creation.get("kind")
    keys = frozenset(creation)
    if kind == "direct" and keys not in (DIRECT_KEYS, DIRECT_KEYS | {"requested_smoke_refs"}):
        raise ConversionError("create.json has an unexpected direct shape")
    if kind == "imported" and keys != IMPORTED_KEYS:
        raise ConversionError("create.json has an unexpected imported shape")
    if kind not in ("direct", "imported"):
        raise ConversionError("create.json has an unknown kind")
    if kind == "direct":
        if (not isinstance(creation["actor"], str) or not IDENTIFIER.fullmatch(creation["actor"])
                or not isinstance(creation["idempotency_key"], str)
                or not 1 <= len(creation["idempotency_key"]) <= 128):
            raise ConversionError("create.json request is malformed")
    return validate_seed(creation["work_item"], item, imported=kind == "imported")


def validate_wait_resolution(value: object, previous: dict, record: dict) -> None:
    """Check the immutable source binding before projecting its proof bundle."""
    fields = {"wait_rev", "wait_digest", "kind", "evidence", "resolved_at"}
    wait = previous.get("wait")
    if (not isinstance(value, dict) or set(value) != fields
            or previous["status"] != "blocked" or record["status"] != "open"
            or not isinstance(wait, dict) or record["wait"] is not None
            or previous["holder"] is None or record["holder"] != previous["holder"]
            or record["actor"] != previous["holder"]
            or type(value["wait_rev"]) is not int or value["wait_rev"] != previous["rev"]
            or value["kind"] not in ("due", "superseded")
            or not isinstance(value["evidence"], dict) or not value["evidence"]
            or value["resolved_at"] != record["updated_at"]
            or any(record.get(key) != previous.get(key)
                   for key in ("scope", "delivery", "smoke_refs"))):
        raise ConversionError("wait resolution binding is invalid")
    try:
        encoded = canonical(value)
        wait_digest = hashlib.sha256(canonical(wait)).hexdigest()
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ConversionError("wait resolution cannot be encoded: " + bounded(exc)) from exc
    if value["wait_digest"] != wait_digest or len(encoded) > MAX_WAIT_RESOLUTION_BYTES:
        raise ConversionError("wait resolution binding or byte bound is invalid")

    evidence = value["evidence"]
    wait_kind = wait.get("kind")
    if wait_kind == "code_change":
        valid_evidence = (
            value["kind"] == "due" and set(evidence) == {"snapshot_id", "code_digest"}
            and all(isinstance(evidence[name], str) and DIGEST.fullmatch(evidence[name])
                    for name in ("snapshot_id", "code_digest"))
            and evidence["code_digest"] != wait.get("digest"))
    elif wait_kind == "object_resolved":
        subject = wait.get("subject")
        valid_evidence = (
            value["kind"] == "due"
            and set(evidence) == {"event", "digest", "rev", "state"}
            and isinstance(subject, dict) and evidence["event"] == subject.get("id")
            and isinstance(evidence["event"], str) and ITEM_ID.fullmatch(evidence["event"])
            and isinstance(evidence["digest"], str) and DIGEST.fullmatch(evidence["digest"])
            and type(evidence["rev"]) is int and 1 <= evidence["rev"] <= MAX_REVISIONS
            and evidence["state"] in ("done", "dropped"))
    elif wait_kind == "publication_ci":
        delivery = previous.get("delivery")
        valid_evidence = (
            value["kind"] == "superseded" and set(evidence) == {
                "snapshot_id", "code_digest", "publication_id", "receipt_digest"}
            and all(isinstance(evidence[name], str) and DIGEST.fullmatch(evidence[name])
                    for name in ("snapshot_id", "code_digest", "publication_id", "receipt_digest"))
            and isinstance(delivery, dict)
            and evidence["code_digest"] not in (wait.get("code_digest"),
                                                delivery.get("code_digest")))
    else:
        valid_evidence = False
    if not valid_evidence:
        raise ConversionError("wait resolution evidence does not match its wait")


def validate_revision(record: dict, previous: dict, item: str, rev: int) -> None:
    keys = frozenset(record)
    if (not REVISION_KEYS <= keys or not keys <= (REVISION_KEYS | REVISION_OPTIONAL)
            or PREVIEW_KEYS & keys):
        raise ConversionError("revision has an unexpected shape")
    if record["id"] != item or type(record["rev"]) is not int or record["rev"] != rev:
        raise ConversionError("revision identity is invalid")
    if record["title"] != previous["title"] or record["created_at"] != previous["created_at"]:
        raise ConversionError("revision changed immutable creation data")
    if "description" in previous and (
            "description" not in record or record["description"] != previous["description"]):
        raise ConversionError("revision changed the immutable description")
    if record["status"] not in STATUSES:
        raise ConversionError("revision status is invalid")
    transition = record["transition"]
    if (not isinstance(transition, dict) or set(transition) != {"from", "to"}
            or transition != {"from": previous["status"], "to": record["status"]}):
        raise ConversionError("revision transition is invalid")
    if not isinstance(record["actor"], str) or not IDENTIFIER.fullmatch(record["actor"]):
        raise ConversionError("revision actor is invalid")
    timestamp(record["updated_at"], "revision updated_at")
    if record["holder"] is not None and (
            not isinstance(record["holder"], str) or not ROLE.fullmatch(record["holder"])):
        raise ConversionError("revision holder is invalid")
    if record["reason"] is not None:
        text_field(record["reason"], "revision reason")
    if record["wait"] is not None:
        wait_field(record["wait"])
    if record["snapshot_id"] is not None and not DIGEST.fullmatch(record["snapshot_id"]):
        raise ConversionError("revision snapshot is invalid")
    if "description" in record:
        text_field(record["description"], "revision description")
    if "scope" in record and record["scope"] is not None:
        text_field(record["scope"], "revision scope")
    if "checks" in record:
        checks_field(record["checks"])
    if "smoke_refs" in record:
        smoke_refs_field(record["smoke_refs"], "revision smoke_refs")
    if "blocked_since" in record and record["blocked_since"] is not None:
        timestamp(record["blocked_since"], "revision blocked_since")
    if "wait_resolution" in record:
        validate_wait_resolution(record["wait_resolution"], previous, record)
    reopening = "reopen" in record
    done_to_open = previous["status"] == "done" and record["status"] == "open"
    if reopening != done_to_open:
        raise ConversionError("completion reopen marker does not match its transition")
    if reopening:
        marker = record["reopen"]
        reason = record["reason"]
        if (previous["rev"] > MAX_REOPEN_REV or not isinstance(marker, dict)
                or set(marker) != {"challenged_rev", "challenger", "reason_digest"}
                or type(marker["challenged_rev"]) is not int
                or marker["challenged_rev"] != previous["rev"]
                or not isinstance(marker["challenger"], str)
                or not IDENTIFIER.fullmatch(marker["challenger"])
                or marker["challenger"] != record["actor"]
                or not isinstance(reason, str) or not reason.strip() or len(reason) > MAX_TEXT
                or record.get("scope") != previous.get("scope")
                or any(key in record for key in
                       ("completion_policy", "completion_evidence", "wait_resolution"))
                or any(record.get(key) is not None for key in
                       ("holder", "wait", "snapshot_id", "verification", "delivered_tree",
                        "verification_scope", "delivery", "blocked_since"))):
            raise ConversionError("completion reopen marker or state is invalid")
        try:
            expected = hashlib.sha256(canonical(reason)).hexdigest()
        except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
            raise ConversionError("completion reopen reason cannot be encoded: "
                                  + bounded(exc)) from exc
        if marker["reason_digest"] != expected:
            raise ConversionError("completion reopen reason digest does not match")


def validate_retirement(record: object, chain: list[dict], item: str) -> dict:
    if not isinstance(record, dict) or frozenset(record) != RETIREMENT_KEYS:
        raise ConversionError("retirement.json has an unexpected shape")
    request = record["request"]
    if not isinstance(request, dict) or frozenset(request) != RETIREMENT_REQUEST_KEYS:
        raise ConversionError("retirement request has an unexpected shape")
    if type(record["schema"]) is not int or record["schema"] != 1:
        raise ConversionError("retirement schema is invalid")
    if request["id"] != item or type(request["expected_rev"]) is not int:
        raise ConversionError("retirement identity is invalid")
    if request["expected_rev"] != MAX_REVISIONS:
        raise ConversionError("retirement does not bind the exhausted revision")
    if request["status"] != "dropped" or not isinstance(request["actor"], str) or not IDENTIFIER.fullmatch(request["actor"]):
        raise ConversionError("retirement request is invalid")
    text_field(request["reason"], "retirement reason")
    if request["reason"].strip() != request["reason"]:
        raise ConversionError("retirement reason is not normalized")
    timestamp(record["created_at"], "retirement created_at")
    if not isinstance(record["request_sha256"], str) or not DIGEST.fullmatch(record["request_sha256"]):
        raise ConversionError("retirement request digest is invalid")
    if not isinstance(record["chain_sha256"], str) or not DIGEST.fullmatch(record["chain_sha256"]):
        raise ConversionError("retirement chain digest is invalid")
    if record["request_sha256"] != hashlib.sha256(canonical(request)).hexdigest():
        raise ConversionError("retirement request digest does not bind")
    chain_digest = hashlib.sha256()
    for entry in chain:
        chain_digest.update(canonical(entry) + b"\n")
    if record["chain_sha256"] != chain_digest.hexdigest():
        raise ConversionError("retirement chain digest does not bind")
    last = chain[-1]
    if request["expected_rev"] != last["rev"] or last["status"] not in ("open", "doing", "blocked"):
        raise ConversionError("retirement does not bind the terminal chain state")
    return request


def load_chain(root: Path, item: str) -> tuple[list[dict], dict | None, str | None]:
    creation = read_store_file(root, item, "create.json", MAX_FILE_BYTES)
    seed = validate_creation(creation, item)
    creator = creation["actor"] if creation["kind"] == "direct" else None
    chain = [seed]
    previous = seed
    for rev in revision_numbers(root, item):
        record = read_store_file(root, item, f"{rev}.json", MAX_EVENT_BYTES)
        validate_revision(record, previous, item, rev)
        chain.append(record)
        previous = record
    try:
        (pinned_store_directory(root, item) / "retirement.json").lstat()
    except OSError:
        return chain, None, creator
    retirement = read_store_file(root, item, "retirement.json", MAX_FILE_BYTES)
    return chain, validate_retirement(retirement, chain, item), creator


def chain_body(record: dict, item: str, rev: int, kind: str, schema: dict,
               *, payload: str | None = None, reason: str | None = None,
               status: str | None = None, terminal: bool = False,
               previous: dict | None = None, creator: str | None = None) -> dict:
    """Build one declared body from a stored record, without guessing values."""
    body = {"kind": kind, "item": item, "rev": rev, "title": record["title"]}
    body["status"] = status if status is not None else record["status"]
    if kind == "item":
        if creator is not None:
            if not isinstance(creator, str) or not IDENTIFIER.fullmatch(creator):
                raise ConversionError("stored item creator is invalid")
            body["creator"] = creator
        body["created_at"] = record.get("created_at")
    if payload is not None:
        body["body"] = payload
    elif "description" in record:
        body["body"] = record["description"]
    if "scope" in record and record["scope"] is not None:
        body["scope"] = record["scope"]
    if kind == "item" and record.get("origin") is not None:
        encoded = canonical(record["origin"]).decode("utf-8")
        if len(encoded) > MAX_ORIGIN_MESSAGE_CHARS:
            raise ConversionError("work-item origin exceeds its declared field")
        body["origin"] = encoded
    if kind in {"item", "transition"} and "smoke_refs" in record:
        smoke_refs_field(record["smoke_refs"], "stored work-item smoke_refs")
        body["smoke_refs"] = record["smoke_refs"]
    if kind == "transition" and "wait_resolution" in record:
        body["reason"] = WAIT_RESOLUTION_REASON
    elif reason is not None:
        body["reason"] = reason
    elif record.get("reason") is not None:
        body["reason"] = record["reason"]
    if (kind == "transition" and previous is not None
            and "delivery_schema" in previous and "delivery_schema" not in record):
        raise ConversionError("stored delivery schema was removed")
    if kind == "transition" and "delivery_schema" in record:
        schema_version = record["delivery_schema"]
        if schema_version != 1 or type(schema_version) is not int:
            raise ConversionError("stored delivery schema is invalid")
        if "delivery" not in record:
            raise ConversionError("stored delivery schema has no binding field")
        stored_delivery = record["delivery"]
        previous_delivery = (previous.get("delivery")
                             if previous is not None
                             and "delivery_schema" in previous else None)
        if stored_delivery is None:
            if previous_delivery is not None and "reopen" not in record:
                raise ConversionError("stored delivery binding was cleared without completion reopen")
        else:
            # Queue-only single format: exactly four keys. Native three-key
            # records are augmented in chain_plan before this body runs.
            delivery_field(stored_delivery)
            binding_rev = stored_delivery["binding_rev"]
            if binding_rev > rev:
                raise ConversionError("stored delivery binding revision is invalid")
            if previous is not None:
                if stored_delivery == previous_delivery:
                    if binding_rev >= rev:
                        raise ConversionError("stored delivery binding revision is invalid")
                elif (binding_rev != rev or previous["status"] != "doing"
                      or record["status"] != "doing"):
                    raise ConversionError("stored delivery binding revision is invalid")
            # Later scope changes never rebind an existing delivery.
            if binding_rev == rev and stored_delivery["scope_digest"] != queue_scope_digest(record.get("scope")):
                raise ConversionError("work delivery scope digest mismatch")
        if (record["status"] == "done"
                and record.get("completion_policy", "verified_snapshot_v1") == "verified_snapshot_v1"
                and stored_delivery is None):
            raise ConversionError("stored delivery binding is missing")
        # A carried object is preserved exactly as history with its
        # binding-revision digest unchanged; a verified completion still
        # requires a binding. Scope never gates completion.
        try:
            encoded_delivery = canonical(stored_delivery)
        except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
            raise ConversionError("work delivery cannot be encoded: " + bounded(exc)) from exc
        if len(encoded_delivery) > 1024:
            raise ConversionError("work delivery exceeds its declared bound")
        body["delivery_schema"] = 1
        body["delivery"] = encoded_delivery.decode("utf-8")
    holder = record.get("holder")
    if not terminal and isinstance(holder, str) and ROLE.fullmatch(holder):
        body["holder"] = "role:" + holder
    # Retirement projects a terminal state with snapshot and proof fields
    # cleared; its completion must not inherit them from the last revision.
    if not terminal:
        if record.get("snapshot_id") is not None:
            body["snapshot"] = record["snapshot_id"]
        if "checks" in record and record["checks"] is not None:
            body["checks"] = record["checks"]
        bundle = None
        if kind == "transition" and "wait_resolution" in record:
            resolution = record["wait_resolution"]
            bundle = {name: resolution[name] for name in ("wait_rev", "wait_digest", "evidence")}
        elif kind == "completion":
            if record.get("delivery") is not None:
                delivery_field(record["delivery"])
            bundle = {name: record[name] for name in (
                "verification", "delivered_tree", "delivery", "delivery_schema",
                "verification_scope", "completion_policy", "completion_evidence",
            ) if record.get(name) is not None}
        if bundle is not None:
            try:
                encoded = canonical(bundle)
            except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
                raise ConversionError("work proof bundle cannot be encoded: "
                                      + bounded(exc)) from exc
            # Completion bundles include more than the bounded evidence object;
            # both bundle forms fit the durable source event ceiling.
            if len(encoded) > MAX_EVENT_BYTES:
                raise ConversionError("work proof bundle exceeds its byte bound")
            body["proof"] = hashlib.sha256(encoded).hexdigest()
            body["proof_bundle"] = encoded.decode("utf-8")

    if "scope" in body:
        scope_field(body["scope"])
    unknown = set(body) - set(schema)
    if unknown:
        raise ConversionError("undeclared work fields: " + ", ".join(sorted(unknown)))
    for name, value in body.items():
        validate(value, declared(schema, name), name)
    return body


def queue_record(record: dict, chain: list[dict]) -> dict:
    """Project a native binding using the contiguous, validated revision chain."""
    native = record.get("delivery")
    if native is None:
        return record
    if not isinstance(native, dict) or set(native) != {"snapshot_id", "code_digest", "binding_rev"}:
        raise ConversionError("work delivery binding has an unexpected shape")
    rev = native["binding_rev"]
    if type(rev) is not int or not 1 <= rev <= record["rev"]:
        raise ConversionError("stored delivery binding revision is invalid")
    digest = queue_scope_digest(chain[rev - 1].get("scope"))
    return {**record, "delivery": {**native, "scope_digest": digest}}


def chain_plan(root: Path, item: str, schema: dict) -> tuple[str, list[dict]]:
    if not isinstance(item, str) or not ITEM_ID.fullmatch(item):
        raise ConversionError("--item must be wi_ plus 32 lowercase hex characters")
    if not isinstance(root, Path) or not root.is_dir() or root.is_symlink():
        raise ConversionError("--project-root is not a directory")
    project = root.name
    if not IDENTIFIER.fullmatch(project):
        raise ConversionError("--project-root name is not a project name")
    chain, retirement, creator = load_chain(root, item)
    messages = []
    reopens = []
    previous_id = None

    def append(record: dict, kind: str, **kwargs) -> None:
        nonlocal previous_id
        rev = kwargs.pop("rev", record["rev"])
        previous = kwargs.pop("previous", None)
        body = chain_body(record, item, rev, kind, schema,
                          previous=previous, **kwargs)
        current = {"id": chain_message_id_v5(item, rev, kind), "body": body}
        if previous_id is not None:
            current["refs"] = [previous_id]
        messages.append(current)
        previous_id = current["id"]
        if kind == "transition" and "reopen" in record:
            marker = record["reopen"]
            reopens.append([current["id"], rev, marker["challenged_rev"],
                            marker["challenger"], marker["reason_digest"]])

    previous = None
    for index, native in enumerate(chain):
        record = queue_record(native, chain)
        append(record, "item" if index == 0 else "transition", previous=previous,
               creator=creator if index == 0 else None)
        wait = record.get("wait")
        if wait is not None:
            try:
                payload = json.dumps(wait, ensure_ascii=False, sort_keys=True,
                                     separators=(",", ":"), allow_nan=False)
            except (ValueError, TypeError, RecursionError):
                raise ConversionError("work-item wait cannot be encoded") from None
            append(record, "wait", payload=payload, previous=previous)
        if record["status"] in ("done", "dropped"):
            append(record, "completion", previous=previous)
        previous = record
    if retirement is not None:
        append(previous, "completion", rev=retirement["expected_rev"],
               reason=retirement["reason"], status="dropped", terminal=True)
    # Native object proofs hash the complete record, not its lossy queue projection.
    native_digest = None
    if retirement is None and chain[-1]["status"] in ("done", "dropped"):
        native_digest = hashlib.sha256(canonical(chain[-1])).hexdigest()
    manifest = chain_manifest(messages, reopens, native_digest)
    last_body = messages[-1]["body"]
    seal_body = {
        "kind": "transition", "item": item, "rev": last_body["rev"],
        "title": last_body["title"], "status": last_body["status"],
        "reason": CHAIN_SEAL_REASON,
        "body": canonical(manifest).decode("utf-8").rstrip("\n"),
    }
    for name, value in seal_body.items():
        validate(value, declared(schema, name), name)
    messages.append({"id": chain_seal_id(item, manifest["count"], manifest["digest"]),
                     "body": seal_body, "refs": [manifest["last"]]})
    if len({row["id"] for row in messages}) != len(messages):
        raise ConversionError("chain conversion produced duplicate message ids")
    return project, messages


def integer(value: object, low: int, high: int, where: str) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ConversionError(f"{where} must be an integer from {low} to {high}")
    return value


def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    cli.add_argument("project", nargs="?", help="Managed project name (inventory mode)")
    cli.add_argument("--limit", type=int, default=None, help="Open page size (1-100; default: 25)")
    cli.add_argument("--closed", type=int, default=None, help="Closed page size (1-100; default: 10)")
    cli.add_argument("--dry-run", action="store_true", help="Print planned bodies without appending")
    cli.add_argument("--project-root", metavar="DIR", help="Chain mode: managed project root")
    cli.add_argument("--item", metavar="WI", help="Chain mode: one wi_<32hex> item")
    return cli


VALUE_OPTIONS = frozenset({"--limit", "--closed", "--project-root", "--item"})


def mixed_options(raw: list[str]) -> bool:
    """Catch a positional project supplied beside chain options before argparse."""
    chain = any(token == "--item" or token.startswith("--item=")
                or token == "--project-root" or token.startswith("--project-root=")
                for token in raw)
    if not chain:
        return False
    expect_value = False
    for token in raw:
        if expect_value:
            expect_value = False
        elif token in VALUE_OPTIONS:
            expect_value = True
        elif not token.startswith("-"):
            return True
    return False


def main(argv: list[str] | None = None) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    if mixed_options(raw):
        print("convert_work: chain options cannot be mixed with inventory options",
              file=sys.stderr)
        return 1
    args = parser().parse_args(argv)
    try:
        schema = declaration()
        chain_mode = args.project_root is not None or args.item is not None
        if chain_mode:
            if args.project is not None or args.limit is not None or args.closed is not None:
                raise ConversionError("chain options cannot be mixed with inventory options")
            if args.project_root is None or args.item is None:
                raise ConversionError("--project-root and --item must be given together")
            root = Path(args.project_root)
            project = root.name
            root = bind_project_root(root, project)
            project, messages = chain_plan(root, args.item, schema)
        else:
            if args.project is None:
                raise ConversionError("a project name or --project-root is required")
            project = args.project
            inventory = read_inventory(project, limit=args.limit if args.limit is not None else 25,
                                       closed=args.closed if args.closed is not None else 10)
            bodies = [inventory_body(row, schema) for row in inventory]
            messages = []
            if bodies:
                config = selected_config()
                root = configured_project_root(project)
                queue = QueueStore(root, config.queues)
                messages = [inventory_plan(queue, body) for body in bodies]
        if args.dry_run:
            for current in messages:
                print(json.dumps(current, ensure_ascii=True, sort_keys=True))
            return 0
        if messages and marked(root):
            raise ConversionError("cannot append conversion history after smoke ownership handoff")
        for current in messages:
            command = ["queue", project, "write", QUEUE, "--body", "-",
                       "--id", current["id"], "--host"]
            for ref in current.get("refs", []):
                command.extend(["--ref", ref])
            cli(command, stdin=json.dumps(current["body"], ensure_ascii=False,
                                          sort_keys=True))
        print(json.dumps({"project": project, "appended": len(messages)},
                         ensure_ascii=True, sort_keys=True))
        return 0
    except (ConversionError, MizuError) as exc:
        print("convert_work: " + bounded(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
