"""Host-only durable writer continuation admission; no yield trigger.

Publication proves the intent; started.json is its single-use execution fence.
Recovery reports interruption rather than replaying a provider session.
"""
from __future__ import annotations

import contextlib
import re
import stat
import time
from datetime import datetime

from .errors import Denied, Busy
from mizu_development.progress import continues, matches_seal
from .fs import DIGEST, ID, canonical, digest, lock, publish_pointer, read_json, write_json, now, mkdir, sync_dir

MAX_PENDING = 64
MAX_PER_ROLE = 2  # One reserved root plus its immediate, not-yet-eligible child.
POINTER_BYTES = 64 * 1024
RUN_BYTES = 1024 * 1024
_RUN = re.compile(r"[0-9a-f]{32}\Z")
_FIELDS = {"role", "source_run", "snapshot", "successor", "state"}


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _successor(role, source_run, snapshot):
    return digest(canonical(["writer-continuation-v1", role, source_run, snapshot]))[:32]


def entries(pointer):
    """Validate optional version-1 pointer metadata (64 rows, fixed fields).

    A role has at most two rows: a reserved parent and its committed
    child, linked by parent.successor == child.source_run. Return parents first
    regardless of on-disk order. A child becomes a root only when the parent is
    atomically retired; no separate promotion write or link field is needed.

    Local coordination data, never model input. Unknown shapes fail closed;
    absent metadata is an empty registry. Returned rows are copies.
    """
    if not isinstance(pointer, dict):
        raise Denied("Invalid continuation publication pointer")
    if "continuations" not in pointer:
        return []
    value = pointer["continuations"]
    if (not isinstance(value, dict) or set(value) != {"version", "entries"}
            or type(value["version"]) is not int or value["version"] != 1
            or not isinstance(value["entries"], list) or len(value["entries"]) > MAX_PENDING):
        raise Denied("Invalid continuation registry")
    sources, successors = set(), set()
    roles = {}
    result = []
    for row in value["entries"]:
        if (not isinstance(row, dict) or set(row) != _FIELDS
                or not _matches(ID, row["role"])
                or not _matches(_RUN, row["source_run"])
                or not _matches(DIGEST, row["snapshot"])
                or not _matches(_RUN, row["successor"])
                or row["successor"] != _successor(row["role"], row["source_run"], row["snapshot"])
                or row["state"] not in ("committed", "reserved")
                or row["source_run"] in sources
                or row["successor"] in successors):
            raise Denied("Invalid continuation entry")
        roles.setdefault(row["role"], []).append(row)
        sources.add(row["source_run"])
        successors.add(row["successor"])
        result.append(dict(row))
    children = set()
    for group in roles.values():
        if len(group) > MAX_PER_ROLE:
            raise Denied("Continuation chain is too deep")
        roots = [r for r in group if r["source_run"] not in successors]
        if len(roots) != 1:
            raise Denied("Invalid continuation chain")
        if len(group) == 2:
            parent = roots[0]
            child = next(r for r in group if r is not parent)
            if (parent["state"] != "reserved" or child["state"] == "reserved"
                    or child["source_run"] != parent["successor"]):
                raise Denied("Invalid continuation child")
            children.add(child["source_run"])
    return sorted(result, key=lambda row: row["source_run"] in children)


def pointer_at(root):
    """Bounded, link-safe read; the publication lock serializes mutations."""
    pointer = read_json(root / "current.json", {}, max_bytes=POINTER_BYTES)
    entries(pointer)
    return pointer


def _with_entries(pointer, rows):
    return {**pointer, "continuations": {"version": 1, "entries": rows}}


def publication_metadata(store, pointer, snapshot, yielded_by):
    """Under publication.lock, commit a successor only with its new source seal.

    The caller owns execution exclusions. Snapshot publication checks the
    parent CAS; the host yield identity must match the stored seal and start.
    Until pointer replacement the workspace fence alone owns recovery.
    """
    rows = entries(pointer)
    if yielded_by is not None:
        role, source = yielded_by
        if (not _matches(ID, role) or not _matches(_RUN, source)
                or snapshot.get("run") != source or not snapshot.get("parent")
                or not continues(store.config, role, snapshot)
                or snapshot["outcome"] not in store.config.roles[role].finish_outcomes):
            raise Denied("Continuation requires a new writer continuation seal")
        if len(rows) >= MAX_PENDING:
            raise Busy("Continuation registry is full")
        chain = [row for row in rows if row["role"] == role]
        if chain:
            parent = chain[0]
            if (len(chain) >= MAX_PER_ROLE or parent["state"] != "reserved"
                    or parent["successor"] != source):
                raise Busy("Writer already has a pending continuation")
            _, started = _started(store, parent)
        else:
            started = read_json(store.root / "runs" / source / "started.json", None, max_bytes=RUN_BYTES)
        if (not isinstance(started, dict) or started.get("run") != source
                or started.get("role") != role or started.get("snapshot") != snapshot["parent"]):
            raise Denied("Continuation requires an exact started writer")
        directory = store.root / "runs" / source
        _, result = _optional_terminal_record(directory / "result.json")
        if (_optional_terminal_record(directory / "error.json")[0]
                or (result is not None and (result.get("status") != "prepared"
                    or result.get("run") != source or result.get("role") != role
                    or result.get("snapshot") != snapshot["id"]
                    or not matches_seal(snapshot, result.get("finish"))))):
            raise Denied("Continuation source is terminal or mismatched")
        rows.append({"role": role, "source_run": source, "snapshot": snapshot["id"],
                     "successor": _successor(role, source, snapshot["id"]), "state": "committed"})
        entries(_with_entries(pointer, rows))
    return {"continuations": {"version": 1, "entries": rows}} if rows else {}


def ready(store, role):
    """Read the root intent only; a linked child is never independently ready."""
    return next((row for row in entries(pointer_at(store.root)) if row["role"] == role), None)


@contextlib.contextmanager
def reservation(engine, project, role_name, *, wait=False, enqueue=False,
                observation_sink=None, identity_sink=None, expected=None, owner_stack=None):
    """Reserve the same successor through normal FIFO, under execution locks.

    Fresh stop/authority/budget/disk checks and ordinary queue capacity apply
    through Engine._admit. A refusal changes no intent. Never hold publication
    while waiting for admission. Re-read after admission so racing wakes all
    observe one identity and the then-current tree, not the yield's old tree.
    Yield None for no matching committed intent (a stale wake). Otherwise
    hold all execution exclusions until Engine acceptance/settlement completes.
    Retries reserve the same ID. No registry mutation precedes admission.
    """
    role = engine.config.roles.get(role_name)
    if role_name not in project.roles or role is None or role.workspace != "write":
        raise Denied("Continuation requires an enabled writer")
    row = ready(project.snapshots, role_name)
    if (row is None
            or (expected is not None and identity(row) != identity(expected))):
        yield None
        return
    with contextlib.ExitStack() as stack:
        # Selector waits may release admission locks inside Engine.run. Keep
        # identity ownership for that whole invocation, not just its slot
        # lease, so another wake cannot mistake a live start for a crash.
        owner = owner_stack if owner_stack is not None else stack
        owner.enter_context(lock(project.root / "locks" / f"continuation-{role_name}.lock",
                                 blocking=False))
        engine._check_admission(project)
        elapsed = engine._admit(project, role_name, role, stack, wait=wait,
                                enqueue=enqueue, observation_sink=observation_sink, identity_sink=identity_sink)
        store = project.snapshots
        with lock(store.root / "locks" / "publication.lock"):
            pointer = pointer_at(store.root)
            rows = entries(pointer)
            row = next((r for r in rows if r["role"] == role_name), None)
            if (row is None
                    or (expected is not None and identity(row) != identity(expected))):
                descriptor = None
            else:
                seal = store.get(row["snapshot"])
                if seal.get("run") != row["source_run"] or not continues(store.config, row["role"], seal):
                    raise Denied("Continuation seal binding mismatch")
                current = store.get()
                # Validate the current history generation as well as manifest.
                if store._history_ids()[-1] != current["id"]:
                    raise Denied("Continuation publication pointer mismatch")
                if row["state"] != "reserved":
                    row["state"] = "reserved"
                    publish_pointer(store.root, _with_entries(pointer, rows), name="current.json")
                descriptor = {**row, "current_snapshot": current["id"],
                              "next_step": seal.get("next_step"),
                              "admission_elapsed_seconds": elapsed}
        yield descriptor


def identity(row):
    """Stable binding copied into started.json; reservation state is not identity."""
    return {key: row[key] for key in ("role", "source_run", "snapshot", "successor")}


def _started(store, row):
    directory = store.root / "runs" / row["successor"]
    if directory.exists() or directory.is_symlink():
        if not stat.S_ISDIR(directory.lstat().st_mode):
            raise Denied("Invalid continuation run directory")
    started = read_json(directory / "started.json", None, max_bytes=RUN_BYTES)
    if started is not None:
        if (not isinstance(started, dict) or started.get("run") != row["successor"]
                or started.get("role") != row["role"]
                or started.get("continuation") != identity(row)
                or not _matches(DIGEST, started.get("snapshot"))
                or not _aware_time(started.get("started_at"))):
            raise Denied("Continuation start binding mismatch")
        store.get(started["snapshot"])
    return directory, started


def _aware_time(value):
    if not isinstance(value, str) or len(value) > 32:
        return False
    try:
        return datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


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


def _optional_terminal_record(path):
    """Read bounded optional evidence; only absence may return no object."""
    missing = object()
    try:
        record = read_json(path, missing, max_bytes=RUN_BYTES)
    except ValueError as exc:
        raise Denied("Invalid continuation terminal record: " + path.name) from exc
    if record is missing:
        return False, None
    if not isinstance(record, dict):
        raise Denied("Invalid continuation terminal record: " + path.name)
    return True, record


def _terminal(store, directory, row, started):
    result_present, result = _optional_terminal_record(directory / "result.json")
    error_present, error = _optional_terminal_record(directory / "error.json")
    if result_present:
        if (result.get("run") != row["successor"]
                or result.get("role") != row["role"]):
            raise Denied("Continuation result binding mismatch")
        if ("continuation" in result and result["continuation"] != identity(row)):
            raise Denied("Continuation result identity mismatch")
        if result.get("status") == "prepared":
            _result_snapshot(store, result, started, row)
            if error_present:
                _validate_lifecycle(row, started, None, error)
            return None
        if result.get("status") not in ("completed", "waiting", "bounded", "interrupted"):
            raise Denied("Invalid continuation result state")
        _result_snapshot(store, result, started, row)
    if not result_present and not error_present:
        return None
    _validate_lifecycle(row, started, result, error)
    return result


def _validate_lifecycle(row, started, result, error):
    """Reuse the existing bounded run-envelope validator before settlement."""
    from .storage_runs import _terminal as valid_run_terminal
    records = {"result.json": result, "error.json": error}
    if not valid_run_terminal(row["successor"], started, records, time.time()):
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


def _require_reserved_root(store, row):
    root = ready(store, row["role"])
    if root is None or identity(root) != identity(row) or root["state"] != "reserved":
        raise Denied("Continuation requires the reserved root")


def recover(store, row):
    """Under execution exclusions, reconcile a start, never dispatch it twice.

    Empty directories left before start may be reused; other unbound files
    fail closed. A prepared result is not terminal/publication proof. Recovery
    records interruption without attempting publication or provider replay.
    The registry remains pinned if any evidence write or settlement fails.
    """
    _require_reserved_root(store, row)
    directory, started = _started(store, row)
    if started is None:
        _unstarted_directory(directory)
        return None
    result = _terminal(store, directory, row, started)
    if result is None:
        _, previous = _optional_terminal_record(directory / "result.json")
        error_present, error = _optional_terminal_record(directory / "error.json")
        if error_present:
            # Preserve any runtime error envelope exactly; result.json is the
            # lifecycle index used by readers and must contain every error field.
            result = {**(previous or {}), **error,
                      "snapshot": (previous.get("snapshot") if previous is not None
                                   and previous.get("snapshot") is not None else started["snapshot"]),
                      "continuation": identity(row)}
        else:
            result = {**(previous or {}),
                      "run": row["successor"], "role": row["role"],
                      "status": "interrupted", "finished_at": now(),
                      "snapshot": (previous.get("snapshot") if previous is not None
                                   and previous.get("snapshot") is not None else started["snapshot"]),
                      "continuation": identity(row),
                      "error": "Continuation started without a terminal result; execution not replayed"}
        _result_snapshot(store, result, started, row)
        _validate_lifecycle(row, started, result, error)
        write_json(directory / "result.json", result)
    active = store.root / "active" / (row["role"] + ".json")
    active_record = read_json(active, {}, max_bytes=RUN_BYTES)
    if isinstance(active_record, dict) and active_record.get("run") == row["successor"]:
        active.unlink()
        sync_dir(active.parent)
    settle(store, row)
    return result


def start(store, row, started):
    """Durable create-only acceptance before active pointer/model execution."""
    _require_reserved_root(store, row)
    directory, previous = _started(store, row)
    if previous is not None:
        raise Denied("Continuation already started")
    _unstarted_directory(directory)
    if (not isinstance(started, dict) or started.get("run") != row["successor"]
            or started.get("role") != row["role"]
            or started.get("snapshot") != row["current_snapshot"]
            or not _aware_time(started.get("started_at"))):
        raise Denied("Continuation input binding mismatch")
    mkdir(directory)
    sync_dir(directory.parent)
    write_json(directory / "started.json", {**started, "continuation": identity(row)}, exclusive=True)


def settle(store, row):
    """Retire only an exact durably started terminal admission, idempotently.

    Caller holds execution exclusions. Keep the row throughout execution and
    until this atomic replacement, including across errors and later seals.
    Only the root can retire; removing it exposes a committed child in this
    same write. An absent exact identity is an already-retired no-op, even if
    later rows of that role remain.
    """
    directory, started = _started(store, row)
    if started is None or _terminal(store, directory, row, started) is None:
        return False
    with lock(store.root / "locks" / "publication.lock"):
        pointer = pointer_at(store.root)
        rows = entries(pointer)
        current = next((r for r in rows if identity(r) == identity(row)), None)
        if current is None:
            # A replay after retirement must not consume the now-root child
            # (or any later row of the same role).
            return True
        root = next(r for r in rows if r["role"] == row["role"])
        if current != root:
            raise Denied("Continuation settlement binding mismatch")
        publish_pointer(store.root, _with_entries(pointer, [r for r in rows if r != current]),
                        name="current.json")
    return True
