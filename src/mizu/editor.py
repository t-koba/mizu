"""A small stdio MCP server for exported, immutable Editor capsules.

This process is NOT an OS sandbox. Launch the Editor itself in a container or a
separate account with only the exported bundle and outbox mounted.
"""
from __future__ import annotations

import itertools
import os
import re
import shutil
import stat
import tempfile
import uuid
from pathlib import Path

from .config import EDITOR_SEARCH_FIELDS, Editor, editor_settings
from .errors import ConfigError, Denied, LimitExceeded
from .kernel.queues import MessageRejected
from .fs import (MAX_FRAME, PREVIEW_BYTES, loads_finite, atomic_write, canonical,
                 digest, managed_directory, mkdir, now, path_present, relative_parts, rename_exclusive,
                 safe_read, sync_dir, touch_directory, unique_object, write_json, page, lock)
from .project import Project
from .protocol import MCP_VERSIONS, PAGE_FIELDS, obj, text, validate
assert MCP_VERSIONS is not None  # re-exported: single-sourced in protocol.py, framed in mcp_loop.py

#: Per-document framing shared by the bundle writer and reader.
BUNDLE_METADATA_BYTES = 16 * 1024 * 1024
#: Fixed read cap for the three-integer exported settings object, not search policy.
EDITOR_SEARCH_SETTINGS_BYTES = 4096
#: Canonical result reserve for MCP's structured + escaped text copies
#: and JSON-RPC envelope. Independent of operator scan and result-row policy.
EDITOR_RESPONSE_BYTES = MAX_FRAME // 4
EDITOR_SEARCH_SKIPPED_BYTES = EDITOR_RESPONSE_BYTES // 4

_OFFSET = {"offset": PAGE_FIELDS["offset"]}
_PAGING = " For paged JSON, repeat with offset=next_offset and concatenate page strings until next_offset is null."

TOOLS = {
    "get_changes": ("Read the exported diff and recent summaries." + _PAGING, obj(_OFFSET)),
    "get_status": ("Read the exported project state and timestamp." + _PAGING, obj(_OFFSET)),
    "list_files": ("List the files in this immutable snapshot; use offset/limit for subsequent pages.", obj(PAGE_FIELDS)),
    "read_file": ("Read one exported file." + _PAGING, obj({"path": text(4096), **_OFFSET}, ("path",))),
    "search_files": (
        "Search literal text in the exported snapshot.",
        obj({"query": text(1000)}, ("query",))),
    # Outbox ingest accepts only title and body.
    "write_message": ("Send a message with a title and body to the project's configured editor "
                      "queue, where its readers see it; no editing or control authority.",
                      obj({"title": text(200), "body": text(60000)}, ("title", "body"))),
}


def export_public_source(snapshot: dict) -> dict:
    """Derive the versioned public-source identity of an exported snapshot.

    Schema: ``{"snapshot", "code_digest", "projection_schema",
    "projection_algorithm", "projection_digest", "captured_files",
    "public_files"}``. The whole-capture ``code_digest`` keeps its exact
    meaning; the projection digest binds only the filtered public manifest
    and must never be compared as a ``code_digest``. Bounds: no filesystem
    access beyond the snapshot record. Failure: ``Denied`` on malformed
    snapshot file metadata (never inspects ignored private state).
    """
    from .distribution import public_source_identity, public_projection
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("files"), dict):
        raise Denied("Export requires snapshot file metadata")
    if not isinstance(snapshot.get("code_digest"), str):
        raise Denied("Export requires a snapshot code digest")
    try:
        identity = public_source_identity(snapshot["files"])
        public_files = len(public_projection(snapshot["files"]))
    except ValueError as exc:
        raise Denied(f"Export requires projectable snapshot files: {exc}") from exc
    return {"snapshot": snapshot.get("id"), "code_digest": snapshot["code_digest"],
            "projection_schema": identity["schema"],
            "projection_algorithm": identity["algorithm"],
            "projection_digest": identity["digest"],
            "captured_files": len(snapshot["files"]), "public_files": public_files}


def _write_metadata(path, value):
    data = canonical(value)
    if len(data) > BUNDLE_METADATA_BYTES:
        raise LimitExceeded(f"{path.name} exceeds the editor bundle metadata limit")
    atomic_write(path, data)


def export(project: Project, destination: Path, settings: Editor = Editor()) -> dict:
    # Resolve the containing directory, never a dangling final symlink.
    destination = destination.parent.resolve() / destination.name
    if path_present(destination):
        raise Denied("Export destination already exists")
    mkdir(destination.parent)
    stage = Path(tempfile.mkdtemp(prefix=".export-", dir=destination.parent))
    try:
        policy = {name: getattr(settings, name) for name in EDITOR_SEARCH_FIELDS}
        editor_settings(policy)
        write_json(stage / "editor-search.json", policy)
        snapshot = project.snapshots.get()
        _write_metadata(stage / "snapshot.json", snapshot)
        public_source = export_public_source(snapshot)
        _write_metadata(stage / "public_source.json", public_source)
        _write_metadata(stage / "changes.json", project.snapshots.changes(snapshot["id"]))
        history = [{k: item[k] for k in ("id", "created_at", "summary", "outcome", "code_digest")}
                   for item in project.snapshots.history(snapshot["id"])]
        _write_metadata(stage / "history.json", history)
        project.snapshots.materialize(snapshot, stage / "code")
        atomic_write(stage / "PROJECT.md", snapshot["goal"].encode())
        atomic_write(stage / "STATE.md", snapshot["state"].encode())
        try:
            rename_exclusive(stage, destination)
        except FileExistsError as exc:
            raise Denied("Export destination already exists") from exc
        sync_dir(destination.parent)
        return {"bundle": str(destination), "snapshot": snapshot["id"], "created_at": snapshot["created_at"],
                "code_digest": snapshot["code_digest"],
                "projection_schema": public_source["projection_schema"],
                "projection_algorithm": public_source["projection_algorithm"],
                "projection_digest": public_source["projection_digest"],
                "public_files": public_source["public_files"]}
    finally:
        if stage.exists():
            shutil.rmtree(stage)


class Capsule:
    def __init__(self, bundle: Path, outbox: Path):
        self.bundle, self.outbox = bundle.resolve(), outbox.resolve()
        if self.bundle == self.outbox or self.bundle in self.outbox.parents or self.outbox in self.bundle.parents:
            raise Denied("Outbox must be separate from the immutable bundle")
        self.snapshot = loads_finite(safe_read(self.bundle, "snapshot.json", BUNDLE_METADATA_BYTES),
                                     object_pairs_hook=unique_object)
        body = {k: v for k, v in self.snapshot.items() if k != "id"}
        if digest(canonical(body)) != self.snapshot.get("id"):
            raise Denied("Bundle manifest integrity failure")
        # Every bundle carries the explicit projection identity and search
        # settings. A missing, unsafe, unreadable, oversized or malformed
        # file fails closed. Both files are read directly with safe_read,
        # which pins/validates each entry and propagates every refusal.
        try:
            candidate = loads_finite(
                safe_read(self.bundle, "public_source.json", BUNDLE_METADATA_BYTES),
                object_pairs_hook=unique_object)
        except ValueError as exc:
            raise Denied("Bundle public-source integrity failure") from exc
        expected = export_public_source(self.snapshot)
        if (not isinstance(candidate, dict)
                or set(candidate) != set(expected)
                or any(type(candidate[key]) is not type(value) or candidate[key] != value
                       for key, value in expected.items())):
            raise Denied("Bundle public-source integrity failure")
        self.public_source = candidate
        try:
            settings = loads_finite(
                safe_read(self.bundle, "editor-search.json", EDITOR_SEARCH_SETTINGS_BYTES),
                object_pairs_hook=unique_object)
            if not isinstance(settings, dict) or settings.keys() != EDITOR_SEARCH_FIELDS.keys():
                raise ValueError("Expected all editor-search settings")
            self.editor = editor_settings(settings)
        except (ValueError, ConfigError) as exc:
            raise Denied("Invalid bundle editor-search settings") from exc
        files = self.snapshot["files"]
        self._paths = sorted(files)
        if self._paths != list(files):
            self.snapshot["files"] = {path: files[path] for path in self._paths}
        self._large_metadata = {}
        mkdir(self.outbox)

    def tools(self) -> list[dict]:
        policy = self.editor
        description = (
            f"Search literal text in the exported snapshot; scan at most {policy.search_max_bytes} bytes, "
            f"return at most {policy.search_max_matches} matches, clip lines to {policy.search_match_chars} characters. "
            f"Files above {PREVIEW_BYTES} bytes are skipped; canonical results including skipped names "
            f"are capped at {EDITOR_RESPONSE_BYTES} bytes (truncated on exhaustion).")
        return [{"name": n, "description": description if n == "search_files" else d,
                 "inputSchema": schema} for n, (d, schema) in TOOLS.items()]

    def read(self, name: str) -> str:
        relative_parts(name)
        entry = self.snapshot["files"].get(name)
        if entry is None:
            raise Denied("File is not part of the exported snapshot")
        data = safe_read(self.bundle / "code", name, PREVIEW_BYTES)
        if digest(data) != entry["sha256"]:
            raise Denied("Exported file integrity failure")
        return data.decode("utf-8", "replace")

    def _document(self, name, arguments):
        if name == "get_changes":
            return {key: loads_finite(safe_read(self.bundle, key + ".json", BUNDLE_METADATA_BYTES),
                                      object_pairs_hook=unique_object) for key in ("changes", "history")}
        if name == "get_status":
            status = {k: self.snapshot[k] for k in ("id", "created_at", "code_digest", "goal",
                                                     "state", "outcome", "summary", "verification")}
            status["public_source"] = self.public_source
            return status
        return {"path": arguments["path"], "text": self.read(arguments["path"])}

    def _document_page(self, name, arguments):
        # Cache only the two immutable metadata responses for this capsule's
        # lifetime. File reads always recheck the snapshot hash.
        data = self._large_metadata.get(name)
        offset = arguments.get("offset", 0)
        if data is None:
            value = self._document(name, arguments)
            data = canonical(value)
            if len(data) <= EDITOR_RESPONSE_BYTES:
                if offset:
                    raise Denied("Unexpected offset for an unpaged result")
                return value
            if name != "read_file":
                self._large_metadata[name] = data
        if offset >= len(data) or 0x80 <= data[offset] < 0xc0:
            raise Denied("Invalid UTF-8 offset for editor result")
        # Canonical JSON contains no raw controls except the final LF. Even
        # when every byte needs escaping, leave room for the page envelope.
        chunk = data[offset:offset + (EDITOR_RESPONSE_BYTES - 256) // 2].decode("utf-8", "ignore")
        end = offset + len(chunk.encode())
        return {"page": chunk, "offset": offset, "next_offset": end if end < len(data) else None,
                "total_bytes": len(data)}

    def call(self, name: str, arguments: dict) -> dict:
        if name not in TOOLS:
            raise Denied("Unknown tool")
        validate(arguments, TOOLS[name][1])
        if name in ("get_status", "get_changes", "read_file"):
            return self._document_page(name, arguments)
        if name == "list_files":
            result = page(self._paths, arguments.get("offset", 0), arguments.get("limit", 1000))
            result["files"] = result.pop("items")
            return result
        if name == "search_files":
            if not arguments["query"].strip():
                raise Denied("A nonempty literal query is required")
            hits, scanned, skipped = [], 0, []
            result = {"matches": hits, "truncated": False, "skipped": skipped}
            # Account once for the envelope and once per candidate, including
            # list commas but excluding canonical's trailing LF. Reserve the
            # longer false spelling so switching to true always fits.
            result_bytes = len(canonical(result))
            skipped_bytes = 0

            def append_bounded(rows, item, *, skipped_budget=None):
                nonlocal result_bytes, skipped_bytes
                size = len(canonical(item)) - 1 + bool(rows)
                if (result_bytes + size > EDITOR_RESPONSE_BYTES
                        or (skipped_budget is not None
                            and skipped_bytes + size > skipped_budget)):
                    return False
                rows.append(item)
                result_bytes += size
                if skipped_budget is not None:
                    skipped_bytes += size
                return True
            for path, entry in self.snapshot["files"].items():
                if (entry["bytes"] > PREVIEW_BYTES
                        or scanned + entry["bytes"] > self.editor.search_max_bytes):
                    result["truncated"] = True
                    if not append_bounded(skipped, path,
                                          skipped_budget=EDITOR_SEARCH_SKIPPED_BYTES):
                        result["truncated"] = True
                    continue
                scanned += entry["bytes"]
                for line, value in enumerate(self.read(path).splitlines(), 1):
                    if arguments["query"] in value:
                        hit = {"path": path, "line": line,
                               "text": value[:self.editor.search_match_chars]}
                        if not append_bounded(hits, hit) or len(hits) == self.editor.search_max_matches:
                            result["truncated"] = True
                            return result
            return result
        _check_message(arguments)
        message_id = uuid.uuid4().hex
        # The outbox is the only shared mount with the project.
        write_json(self.outbox / f"{message_id}.json", arguments, exclusive=True)
        # Non-authoritative hint for the daemon's fixed-path watch, never
        # admission evidence: ingest reads the committed outbox files.
        touch_directory(self.outbox)
        return {"id": message_id, "status": "written_to_outbox"}


#: Outbox files ingested per call; the rest wait for the next call.
INGEST_BATCH = 100


def _check_message(record):
    if not record["title"].strip() or not record["body"].strip():
        raise Denied("Message title and body must be nonempty")
    if len(canonical(record)) > PREVIEW_BYTES:
        raise Denied("Message exceeds outbox ingest byte bound")


def _ingest_message(project, queue, path):
    if not re.fullmatch(r"[0-9a-f]{32}\.json", path.name):
        raise MessageRejected("Invalid outbox message name")
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > PREVIEW_BYTES
            or getattr(info, "st_file_attributes", 0) & 0x400):
        raise MessageRejected("Unsafe or oversized outbox file")
    # An unavailable or changing file is not evidence of a bad proposal.
    raw = safe_read(path.parent, path.name, PREVIEW_BYTES)
    try:
        record = loads_finite(raw, object_pairs_hook=unique_object)
        validate(record, TOOLS["write_message"][1])
        _check_message(record)
    except (ValueError, Denied) as exc:
        raise MessageRejected(str(exc)) from exc
    project.kernel_queues.append(queue, record, "host", id=path.stem)


def ingest(project) -> dict:
    """Quarantine invalid proposals; leave uncertain appends for exact ID retry."""
    queue = project.config.editor.queue
    if not queue:
        return {"accepted": 0, "rejected": 0}
    accepted = rejected = 0
    spool = project.root / "spool/editor"
    with lock(project.root / "locks/editor-ingest.lock"):
        if not managed_directory(project.root, "spool/editor"):
            return {"accepted": 0, "rejected": 0}
        with os.scandir(spool) as entries:
            messages = (Path(e.path) for e in entries if e.name.endswith(".json"))
            paths = list(itertools.islice(messages, INGEST_BATCH))
        for path in paths:
            try:
                _ingest_message(project, queue, path)
            except MessageRejected as exc:
                quarantine_id = uuid.uuid4().hex
                managed_directory(project.root, "rejected", create=True)
                rename_exclusive(path, project.root / "rejected" / (quarantine_id + ".item"))
                write_json(project.root / "rejected" / f"{quarantine_id}.json",
                           {"name": path.name.encode(errors="backslashreplace").decode(),
                            "error": str(exc), "created_at": now()})
                rejected += 1
            else:
                path.unlink()
                accepted += 1
    return {"accepted": accepted, "rejected": rejected}


def serve(bundle: Path, outbox: Path, *, input_stream=None, output_stream=None) -> None:
    """Newline-delimited JSON-RPC; stdout is exclusively protocol output."""
    from .mcp_loop import serve_stdio
    capsule = Capsule(bundle, outbox)

    serve_stdio(input_stream=input_stream, output_stream=output_stream,
                server_name="mizu-editor", list_tools=capsule.tools, call_tool=capsule.call)
