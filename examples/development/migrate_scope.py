"""Project legacy scope bindings and proof hashes during stopped history migration."""
if __name__ == "__main__":
    from migrate_history import main
    raise SystemExit(main())

import hashlib
from types import SimpleNamespace

from mizu import work_item_retirement
from mizu_development.completion import snapshot_completion
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.work_items import HISTORY_RETIREMENT_ORDINAL as RETIRE, WorkItems


def _scope(record):
    scope = record.get("scope")
    return digest(canonical(scope)) if scope is not None else None


def _project(record):
    delivery = record.get("delivery")
    if isinstance(delivery, dict) and "scope_digest" in delivery:
        return {**record, "delivery": {k: v for k, v in delivery.items() if k != "scope_digest"}}
    return record


def _proof(record, checksum):
    resolution = record["wait_resolution"]
    return {**resolution, "evidence": {**resolution["evidence"], "digest": checksum}}


def _legacy(record, bound):
    return {**record, "delivery": {**record["delivery"], "scope_digest": bound}}


class Preview(WorkItems):
    """Strict runtime replay over projected reads, without reattaching stores."""

    def __init__(self, items, source):
        self.__dict__.update(vars(items))
        self.source = source
        self.changed = 0
        self.rehashed = False
        self.bound = self.digests = None

    def _target(self, record, child):
        # object_waits.validate selects an immutable revision via history(),
        # or the projected retirement via _get(). Offer the legacy variant
        # only on an exact digest match; runtime replay checks everything else.
        if record["status"] in ("done", "dropped") and record.get("delivery"):
            old = _legacy(record, child.bound)
            proof = self.raw["wait_resolution"]["evidence"]
            if record["rev"] == proof["rev"]:
                self.digests = digest(canonical(old)), digest(canonical(record))
                if proof["digest"] == self.digests[0]:
                    return old
        return record

    def history(self, item_id):
        child = Preview(self, self.source)
        revisions = self.source.revisions(item_id)
        for record in child._iter_chain(item_id, history_revisions=revisions):
            yield self._target(record, child)

    def _get(self, item_id):
        child = Preview(self, self.source)
        revisions = self.source.revisions(item_id)
        record = WorkItems._get(child, item_id, history_revisions=revisions)
        return self._target(record, child)

    def _validated_revisions(self, *args):
        # Substitute only after replay checks the old proof, before chain hashing.
        for record in super()._validated_revisions(*args):
            if self.digests:
                old, new = self.digests
                if record["wait_resolution"]["evidence"]["digest"] == old:
                    record["wait_resolution"] = _proof(record, new)
            yield record

    def _history_record(self, item_id, ordinal):
        record = self.source.read(item_id, ordinal)
        if ordinal == 1:
            if record is None:
                raise Denied("Missing legacy work-item seed")
            self.creation = record
            return record
        if ordinal == RETIRE:
            if record is None:
                return None
            if (self.original.digest() != self.projected.digest()
                    and record.get("chain_sha256") == self.original.hexdigest()):
                # Validate the old request and event bound before substituting
                # the projected hash for native retirement validation.
                raw = SimpleNamespace(_history_record=self.source.read)
                work_item_retirement.read(raw, self.raw, self.original.hexdigest())
                self.rehashed = True
                return {**record, "chain_sha256": self.projected.hexdigest()}
            return record  # Runtime replay requires the projected hash.
        self.digests = None
        self.raw = record
        return _project(record.copy() if "wait_resolution" in record else record)

    def _iter_chain(self, item_id, **kwargs):
        retired = RETIRE in self.source.slots.get(item_id, ())
        if retired:
            self.original = hashlib.sha256()
            self.projected = hashlib.sha256()
        previous = None
        for record in super()._iter_chain(item_id, **kwargs):
            delivery = record.get("delivery")
            legacy = delivery is not None and "scope_digest" in self.raw["delivery"]
            if previous is not None and record != self.raw:
                self.changed += 1
            if delivery is not None:
                # Runtime replay establishes the binding and exact inheritance,
                # even when the binding revision was migrated before a crash.
                if type(delivery["binding_rev"]) is not int:
                    raise Denied("Invalid delivery binding revision")
                if delivery["binding_rev"] == record["rev"]:
                    self.bound = _scope(record)
                    if legacy and previous.get("scope") != record.get("scope"):
                        raise Denied("Old delivery binding requires unchanged scope")
                if legacy:
                    if (self.raw["delivery"]["scope_digest"] != self.bound
                            or (snapshot_completion(record)
                                and self.bound != _scope(record))):
                        raise Denied(f"Old delivery scope binding mismatch at rev {record['rev']}")
            if retired:
                original = _legacy(record, self.bound) if delivery else record
                if self.digests:
                    original = {**original, "wait_resolution": _proof(record, self.digests[0])}
                self.original.update(canonical(original) + b"\n")
                self.projected.update(canonical(record) + b"\n")
            previous = record
            yield record
