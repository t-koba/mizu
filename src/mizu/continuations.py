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
from .run_records import RUN_BYTES, RUN_ID, require_unit_start, valid_envelopes, writer_records, writer_start
from mizu_development.progress import authorize_handoff, handoff_step, matches_seal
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
        root = pending.roots.get(role)
        pending = pending.extended(role, source, snapshot["id"])
        directory, started = writer_start(store, source, role, snapshot["parent"])

        if started.get("continuation") != root or (root is None and "continuation" in started):
            raise Denied("Continuation start binding mismatch")
        records = writer_records(directory)
        if ("error.json" in records or not valid_envelopes(source, started, records, time.time(), prepared=True)
                or records["result.json"].get("snapshot") != snapshot["id"]):
            raise Denied("Continuation requires an exact prepared source")
        authorize_handoff(store.config.roles.get(role), snapshot, records["result.json"]["finish"])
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


def _terminal(store, records, row, started):
    result = records.get("result.json")
    prepared = result is not None and result.get("status") == "prepared"
    if records and not valid_envelopes(row["successor"], started, records, time.time(), prepared=prepared):
        raise Denied("Invalid continuation lifecycle evidence")
    if result is not None:
        _result_snapshot(store, result, started, row)
    return None if prepared else result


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
    records = writer_records(directory)
    result = _terminal(store, records, row, started)
    if result is None:
        previous, error = records.get("result.json"), records.get("error.json")
        # Preserve the exact validated prepared seal and any runtime error.
        interruption = error if error is not None else {
            "run": row["successor"], "role": row["role"],
            "status": "interrupted", "finished_at": now(),
            "error": "Continuation started without a terminal result; execution not replayed"}
        result = {**(previous or {}), **interruption, "continuation": identity(row),
                  "snapshot": previous["snapshot"] if previous is not None else started["snapshot"]}
        _terminal(store, {**records, "result.json": result}, row, started)
        if canonical(records) != canonical(writer_records(directory)):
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
    if started is None or _terminal(store, writer_records(directory), row, started) is None:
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
