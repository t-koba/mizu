"""Single-use unit commitments in one publication pointer generation.

No scheduling or execution policy. The pointer owner commits edits atomically
with the source publication or after proving terminal execution of a root.
"""
import stat

from .errors import Busy, Denied
from .fs import DIGEST, ID, canonical, digest, lock, now, publish_pointer, read_json, sync_dir, write_json
from .run_records import RUN_BYTES, RUN_ID, require_unit_start, writer_records, writer_start, writer_terminal
from .snapshot import pointer_at

MAX_PENDING = 64
_FIELDS = {"role": ID, "source_run": RUN_ID, "snapshot": DIGEST, "successor": RUN_ID}


def successor(role, source_run, snapshot):
    return digest(canonical(["writer-continuation-v1", role, source_run, snapshot]))[:32]


def identity(row):
    return {key: row[key] for key in _FIELDS}


def binding(row):
    return {} if row is None else {"continuation": identity(row)}


def committed_handoff(project, role):
    """A committed successor preempts ordinary demand only for its writer."""
    return ready(project.snapshots, role.name) if role.workspace == "write" else None


def ready(store, role):
    """Read the root intent only; a linked child is never independently ready."""
    return PendingUnits(pointer_at(store.root)).roots.get(role)


def bind(store, expected, role):
    """Under execution exclusions, bind a committed root to the current tree."""
    with lock(store.root / "locks" / "publication.lock"):
        pointer = pointer_at(store.root)
        row = PendingUnits(pointer).roots.get(role)
        if row != identity(expected):
            return None
        seal = store.get(row["snapshot"])
        if seal.get("run") != row["source_run"] or seal.get("author") != role:
            raise Denied("Continuation seal binding mismatch")
        current = store._history_at(pointer)[-1]
        if current != seal["id"]:
            store.get(current)  # Also validate the later manifest before recovery.
        return {**row, "current_snapshot": current}, seal


class PendingUnits:
    def __init__(self, pointer):
        self.roots = {}
        self.sources = {}
        if not isinstance(pointer, dict):
            raise Denied("Invalid continuation publication pointer")
        if "continuations" not in pointer:
            return
        value = pointer["continuations"]
        if (not isinstance(value, dict) or set(value) != {"version", "entries"}
                or type(value["version"]) is not int or value["version"] != 2
                or not isinstance(value["entries"], list) or len(value["entries"]) > MAX_PENDING):
            raise Denied("Invalid continuation registry")
        successors = set()
        for row in value["entries"]:
            if (not isinstance(row, dict) or row.keys() != _FIELDS.keys()
                    or any(not isinstance(row[k], str) or not pattern.fullmatch(row[k])
                           for k, pattern in _FIELDS.items())
                    or row["successor"] != successor(row["role"], row["source_run"], row["snapshot"])
                    or row["source_run"] in self.sources or row["successor"] in successors):
                raise Denied("Invalid continuation entry")
            self.sources[row["source_run"]] = dict(row)
            successors.add(row["successor"])
        # Independent of wire order: every non-root must be the immediate
        # child of the unique root of its own role, never of another child.
        for source, row in self.sources.items():
            if source not in successors:
                if row["role"] in self.roots:
                    raise Denied("Duplicate continuation root")
                self.roots[row["role"]] = row
        for source in successors.intersection(self.sources):
            root = self.roots.get(self.sources[source]["role"])
            if root is None or root["successor"] != source:
                raise Denied("Invalid continuation chain")

    @property
    def rows(self):
        roots = list(self.roots.values())
        return roots + [self.sources[r["successor"]] for r in roots if r["successor"] in self.sources]

    def metadata(self):
        return _metadata(self.rows)

    def extend(self, store, snapshot, requested):
        """Prove the proposed source under publication.lock before policy approval."""
        role, source = requested
        if (not isinstance(role, str) or not ID.fullmatch(role)
                or not isinstance(source, str) or not RUN_ID.fullmatch(source)
                or snapshot.get("run") != source or snapshot.get("author") != role
                or not snapshot.get("parent")):
            raise Denied("Continuation source binding mismatch")
        if len(self.sources) >= MAX_PENDING:
            raise Busy("Continuation registry is full")
        root = self.roots.get(role)
        if root and (root["successor"] != source or source in self.sources):
            raise Busy("Writer already has a pending continuation")
        directory, started = writer_start(store, source, role, snapshot["parent"])
        if started.get("continuation") != root or (root is None and "continuation" in started):
            raise Denied("Continuation start binding mismatch")
        records = writer_records(directory)
        writer_terminal(store, started, records, publishing=snapshot)
        row = {"role": role, "source_run": source, "snapshot": snapshot["id"],
               "successor": successor(role, source, snapshot["id"])}
        return PendingUnits(_metadata([*self.sources.values(), row])), records["result.json"]["finish"]

    def retired(self, row):
        """A replay cannot retire a promoted child or a later root."""
        current = self.sources.get(row["source_run"])
        if current != identity(row):
            return None
        if current != self.roots[row["role"]]:
            raise Denied("Continuation settlement binding mismatch")
        return _metadata([r for r in self.rows if r != current])


def _metadata(rows):
    return {"continuations": {"version": 2, "entries": rows}} if rows else {}


def _started(store, row):
    directory, started = writer_start(store, row["successor"], row["role"], optional=True)
    if started is not None:
        if started.get("continuation") != identity(row):
            raise Denied("Continuation start binding mismatch")
        store.get(started["snapshot"])
    return directory, started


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
    pointer = pointer_at(store.root)
    pending = PendingUnits(pointer)
    if pending.roots.get(row["role"]) != identity(row):
        raise Denied("Continuation requires the committed root")
    directory, started = _started(store, row)
    if started is None and row["successor"] in pending.sources:
        raise Denied("Published continuation child without its parent's start")
    return directory, started, pointer["snapshot"]


def recover(store, row):
    """Under execution exclusions, reconcile a start, never dispatch it twice.

    Empty directories left before start may be reused; other unbound files
    fail closed. A prepared result is not terminal/publication proof. Recovery
    records interruption without attempting publication or provider replay.
    The registry remains pinned if any evidence write or settlement fails.
    """
    directory, started, _ = _root_start(store, row)
    if started is None:
        _unstarted_directory(directory)
        return None
    records = writer_records(directory)
    result = writer_terminal(store, started, records)
    if result is None:
        previous, error = records.get("result.json"), records.get("error.json")
        # Preserve the exact validated prepared seal and any runtime error.
        interruption = error if error is not None else {
            "run": row["successor"], "role": row["role"],
            "status": "interrupted", "finished_at": now(),
            "error": "Continuation started without a terminal result; execution not replayed"}
        result = {**(previous or {}), **interruption, "continuation": identity(row),
                  "snapshot": previous["snapshot"] if previous is not None else started["snapshot"]}
        writer_terminal(store, started, {**records, "result.json": result})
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
    directory, previous, head = _root_start(store, row)
    if previous is not None:
        raise Denied("Continuation already started")
    if row["current_snapshot"] != head:
        raise Denied("Continuation admission no longer names the published head")
    _unstarted_directory(directory)
    require_unit_start(started, row["successor"], row["role"], head)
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
    if started is None or writer_terminal(store, started, writer_records(directory)) is None:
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
