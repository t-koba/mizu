"""Read-only workspace observations exposed by the runtime context."""
from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING

from .errors import Busy, Denied, LimitExceeded
from .wake_evidence import _role_cursor, observed
from .fs import (DIGEST, READ_PAGE_CHARS, digest, page, safe_read)

MAX_READ_IDENTITIES = 1024

if TYPE_CHECKING:
    from .runtime import Context


def op_diff(context: Context, args: dict) -> dict:
    base = observed_diff_base(context)
    if base is not None:
        try:
            return context.project.snapshots.changes(context.snapshot["id"], base=base)
        except Denied:
            pass
    return context.project.snapshots.changes(context.snapshot["id"])


def observed_diff_base(context: Context) -> str | None:
    """Use only a retained observation; the snapshot store checks ancestry."""
    cursor = _role_cursor(context.project, context.role.name)
    snapshot_id = cursor.get("snapshot")
    if not isinstance(snapshot_id, str) or not DIGEST.fullmatch(snapshot_id):
        return None
    try:
        source = context.project.snapshots.get(snapshot_id)
    except (OSError, ValueError, Busy, Denied, LimitExceeded):
        return None
    if observed(context.project, context.role.name, cursor, source):
        return snapshot_id
    return None


def op_files(context: Context, args: dict) -> dict:
    if context.role.workspace == "none":
        names = []
    elif context.role.workspace != "write":
        names = list(context.snapshot["files"])
    else:
        names = []
        for directory, dirs, files in os.walk(context.workspace, followlinks=False):
            rel = Path(directory).relative_to(context.workspace)
            dirs[:] = [d for d in dirs if not context.project.snapshots.excluded((rel / d).as_posix())]
            for name in files:
                path = (rel / name).as_posix()
                if not context.project.snapshots.excluded(path):
                    names.append(path)
                    if len(names) > context.config.limits.snapshot_files:
                        raise LimitExceeded("Workspace file count exceeded")
    if context.role.workspace != "none":
        projection = context.project.snapshots.projection
        if projection is not None:
            names.extend(projection.virtual_paths(context.project.root))
        names.sort()
    result = page(names, args.get("offset", 0), args.get("limit", 1000))
    result["files"] = result.pop("items")
    return result


def _read_data(context: Context, path: str) -> bytes:
    if context.role.workspace == "none":
        raise Denied("Path is not exposed to this role")
    snapshots = context.project.snapshots
    if snapshots.reserved_path(path):
        text = snapshots.projection.read_virtual(context.project.root, context.workspace, path)
        return text.encode("utf-8")
    if snapshots.excluded(path):
        raise Denied("Path is not exposed to this role")
    # Bound the full file here; op_read separately bounds its returned page.
    return safe_read(context.workspace, path, context.config.limits.file_bytes)


def current_content_id(context: Context, path: str) -> str:
    """Read a bounded current identity without changing the caller's page pins."""
    return digest(_read_data(context, path))


def op_read(context: Context, args: dict, *, max_identities: int = MAX_READ_IDENTITIES) -> dict:
    path = args["path"]
    offset, limit = args.get("offset", 0), args.get("limit", READ_PAGE_CHARS)
    expected = args.get("content_id")
    if offset and expected is None:
        expected = context.read_content_ids.get(path)
    if expected is not None and (not isinstance(expected, str) or not DIGEST.fullmatch(expected)):
        raise Denied("Invalid read content_id")
    data = _read_data(context, path)
    text = data.decode("utf-8", "replace")
    content_id = digest(data)
    if expected is not None and expected != content_id:
        raise Denied("Read file changed since the previous page")
    if path not in context.read_content_ids and len(context.read_content_ids) >= max_identities:
        raise LimitExceeded("Read identity retention bound exceeded")
    context.read_content_ids[path] = content_id
    end = min(len(text), offset + limit)
    return {"path": path, "text": text[offset:end], "content_id": content_id,
            "offset": offset, "next_offset": end if end < len(text) else None,
            "truncated": end < len(text)}
