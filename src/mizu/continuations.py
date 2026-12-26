"""Host-only durable writer continuation admission; no yield trigger.

Publication proves the intent; started.json is its single-use execution fence.
Recovery reports interruption rather than replaying a provider session.
"""
from __future__ import annotations

import stat
import time

from .errors import Denied
from .pending_units import PendingUnits, identity
from .snapshot import pointer_at
from .run_records import RUN_BYTES, RUN_ID, require_unit_start, valid_envelopes, writer_start
from mizu_development.progress import handoff_step, matches_seal, requires_successor
from .fs import DIGEST, ID, canonical, lock, publish_pointer, read_json, write_json, now, sync_dir


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def publication_metadata(store, pending, snapshot, yielded_by):
    """Under publication.lock, commit a successor only with its new source seal.

    The caller owns execution exclusions. Snapshot publication checks the
    parent CAS; the host yield identity must match the stored seal and start.
    Until pointer replacement the workspace fence alone owns recovery.
    """
    if yielded_by is not None:
        role, source = yielded_by
        if (not _matches(ID, role) or not _matches(RUN_ID, source)
                or snapshot.get("run") != source or snapshot.get("author") != role
                or not snapshot.get("parent")):
            raise Denied("Continuation source binding mismatch")
        handoff_step(store.config.roles.get(role), snapshot, publishing=True)
        root = pending.roots.get(role)
        pending = pending.extended(role, source, snapshot["id"])
        directory, started = writer_start(store, source, role, snapshot["parent"])
        if root and started.get("continuation") != root:
            raise Denied("Continuation start binding mismatch")
        result, error = _writer_records(directory)
        if (error is not None
                or (result is not None and (
                    not valid_envelopes(source, started, {"result.json": result}, time.time(), prepared=True)
                    or result.get("snapshot") != snapshot["id"]
                    or not matches_seal(snapshot, result.get("finish"))
                    or not requires_successor(result["finish"])))):
            raise Denied("Continuation source is terminal or mismatched")
    return pending.metadata()


def bind(store, expected, role):
    """Under execution exclusions, bind a committed root to the current tree."""
    with lock(store.root / "locks" / "publication.lock"):
        pointer = pointer_at(store.root)
        row = PendingUnits(pointer).roots.get(role.name)
        if row != identity(expected):
            return None
        seal = store.get(row["snapshot"])
        if seal.get("run") != row["source_run"]:
            raise Denied("Continuation seal binding mismatch")
        step = handoff_step(role, seal)
        current = store._history_at(pointer)[-1]
        if current != seal["id"]:
            store.get(current)  # Also validate the later manifest before recovery.
        return {**row, "current_snapshot": current, "next_step": step}


def _started(store, row):
    directory, started = writer_start(store, row["successor"], row["role"], optional=True)
    if started is not None:
        if started.get("continuation") != identity(row):
            raise Denied("Continuation start binding mismatch")
        store.get(started["snapshot"])
    return directory, started


def _result_snapshot(store, result, started, row):
    """Bind result snapshot evidence to this successor's exact input tree."""
    snapshot_id = result.get("snapshot")
    if snapshot_id is None:
        raise Denied("Continuation result has no snapshot binding")
    if not _matches(DIGEST, snapshot_id):
        raise Denied("Invalid continuation result snapshot")
    if snapshot_id == started["snapshot"]:
        if result.get("finish") is not None:
            raise Denied("Continuation output snapshot is missing")
        return
    snapshot = store.get(snapshot_id)
    if (snapshot.get("run") != row["successor"]
            or snapshot.get("author") != row["role"]
            or snapshot.get("parent") != started["snapshot"]):
        raise Denied("Continuation output snapshot binding mismatch")
    if not matches_seal(snapshot, result.get("finish")):
        raise Denied("Continuation output seal binding mismatch")


def _writer_records(directory):
    """Only absence may stand for missing evidence; children cannot publish."""
    missing = object()

    def optional(name):
        try:
            record = read_json(directory / name, missing, max_bytes=RUN_BYTES)
        except ValueError as exc:
            raise Denied("Invalid continuation terminal record: " + name) from exc
        if record is missing:
            return None
        if not isinstance(record, dict) or "parent_run" in record:
            raise Denied("Invalid continuation terminal record: " + name)
        return record

    if optional("child.json") is not None:
        raise Denied("Child evidence conflicts with writer continuation")
    return optional("result.json"), optional("error.json")


def _terminal(store, records, row, started):
    result, error = records
    if result is not None:
        if (result.get("run") != row["successor"]
                or result.get("role") != row["role"]):
            raise Denied("Continuation result binding mismatch")
        if ("continuation" in result and result["continuation"] != identity(row)):
            raise Denied("Continuation result identity mismatch")
        _result_snapshot(store, result, started, row)
        if result.get("status") == "prepared":
            if not valid_envelopes(row["successor"], started, {"result.json": result}, time.time(), prepared=True):
                raise Denied("Invalid prepared continuation evidence")
            if error is not None:
                _validate_lifecycle(row, started, None, error)
            return None
    if result is None and error is None:
        return None
    _validate_lifecycle(row, started, result, error)
    return result


def _validate_lifecycle(row, started, result, error):
    """Reuse the existing bounded run-envelope validator before settlement."""
    records = {"result.json": result, "error.json": error}
    if not valid_envelopes(row["successor"], started, records, time.time()):
        raise Denied("Invalid continuation terminal evidence")


def _unstarted_directory(directory):
    # atomic_write may leave an uncommitted temporary on process death. It is
    # not a start marker; leave it untouched. Never reuse other unbound files.
    if directory.exists():
        for child in directory.iterdir():
            info = child.lstat()
            if (not child.name.startswith(".new-") or not stat.S_ISREG(info.st_mode)
                    or info.st_nlink != 1):
                raise Denied("Continuation run has files without a durable start")


def _root_start(store, row):
    pending = PendingUnits(pointer_at(store.root))
    if pending.roots.get(row["role"]) != identity(row):
        raise Denied("Continuation requires the committed root")
    directory, started = _started(store, row)
    if started is None and row["successor"] in pending.sources:
        raise Denied("Published continuation child without its parent's start")
    return directory, started


def recover(store, row):
    """Under execution exclusions, reconcile a start, never dispatch it twice.

    Empty directories left before start may be reused; other unbound files
    fail closed. A prepared result is not terminal/publication proof. Recovery
    records interruption without attempting publication or provider replay.
    The registry remains pinned if any evidence write or settlement fails.
    """
    directory, started = _root_start(store, row)
    if started is None:
        _unstarted_directory(directory)
        return None
    records = _writer_records(directory)
    result = _terminal(store, records, row, started)
    if result is None:
        previous, error = records
        # Preserve the exact validated prepared seal and any runtime error.
        interruption = error if error is not None else {
            "run": row["successor"], "role": row["role"],
            "status": "interrupted", "finished_at": now(),
            "error": "Continuation started without a terminal result; execution not replayed"}
        result = {**(previous or {}), **interruption, "continuation": identity(row),
                  "snapshot": previous["snapshot"] if previous is not None else started["snapshot"]}
        _result_snapshot(store, result, started, row)
        _validate_lifecycle(row, started, result, error)
        if canonical(records) != canonical(_writer_records(directory)):
            raise Denied("Continuation evidence changed during recovery")
        write_json(directory / "result.json", result, exclusive=previous is None)
    active = store.root / "active" / (row["role"] + ".json")
    active_record = read_json(active, {}, max_bytes=RUN_BYTES)
    if isinstance(active_record, dict) and active_record.get("run") == row["successor"]:
        active.unlink()
        sync_dir(active.parent)
    settle(store, row)
    return result


def require_unstarted(store, row, started):
    """Validate the single-use input before admission creates its start."""
    directory, previous = _root_start(store, row)
    if previous is not None:
        raise Denied("Continuation already started")
    _unstarted_directory(directory)
    require_unit_start(started, row["successor"], row["role"], row["current_snapshot"])
    return directory


def settle(store, row):
    """Retire only an exact durably started terminal admission, idempotently.

    Caller holds execution exclusions. Keep the row throughout execution and
    until this atomic replacement, including across errors and later seals.
    Only the root can retire; removing it exposes a committed child in this
    same write. An absent exact identity is an already-retired no-op, even if
    later rows of that role remain.
    """
    directory, started = _started(store, row)
    if started is None or _terminal(store, _writer_records(directory), row, started) is None:
        return False
    with lock(store.root / "locks" / "publication.lock"):
        pointer = pointer_at(store.root)
        metadata = PendingUnits(pointer).retired(row)
        if metadata is None:
            return True
        store._history_at(pointer)  # Never promote a child on a torn publication.
        pointer.pop("continuations")
        pointer.update(metadata)
        publish_pointer(store.root, pointer, name="current.json")
    return True
