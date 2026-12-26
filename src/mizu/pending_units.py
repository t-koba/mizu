"""Single-use unit commitments in one publication pointer generation.

No scheduling or execution policy. The pointer owner commits edits atomically
with the source publication or after proving terminal execution of a root.
"""
from .errors import Busy, Denied
from .fs import DIGEST, ID, canonical, digest, lock
from .run_records import RUN_ID

MAX_PENDING = 64
_FIELDS = {"role": ID, "source_run": RUN_ID, "snapshot": DIGEST, "successor": RUN_ID}


def successor(role, source_run, snapshot):
    return digest(canonical(["writer-continuation-v1", role, source_run, snapshot]))[:32]


def identity(row):
    return {key: row[key] for key in _FIELDS}


def binding(row):
    return {} if row is None else {"continuation": identity(row)}


def ready(store, role):
    """Read the root intent only; a linked child is never independently ready."""
    from .snapshot import pointer_at
    return PendingUnits(pointer_at(store.root)).roots.get(role)


def bind(store, expected, role):
    """Under execution exclusions, bind a committed root to the current tree."""
    from .snapshot import pointer_at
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

    def extended(self, role, source, snapshot):
        if len(self.sources) >= MAX_PENDING:
            raise Busy("Continuation registry is full")
        root = self.roots.get(role)
        if root and (root["successor"] != source or source in self.sources):
            raise Busy("Writer already has a pending continuation")
        row = {"role": role, "source_run": source, "snapshot": snapshot,
               "successor": successor(role, source, snapshot)}
        return PendingUnits(_metadata([*self.sources.values(), row]))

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
