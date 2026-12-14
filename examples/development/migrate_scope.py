"""Project legacy completions, scope bindings and proofs during stopped history migration."""
if __name__ == "__main__":
    from migrate_history import main
    raise SystemExit(main())

import hashlib

from mizu_development import lifecycle
from mizu_development.completion import VERIFIED_SNAPSHOT, snapshot_completion
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.work_items import HISTORY_RETIREMENT_ORDINAL as RETIRE, WorkItems


def _scope(record):
    scope = record.get("scope")
    return digest(canonical(scope)) if scope is not None else None


def _explicit_completion(record):
    if (record.get("status") == "done" and "completion_policy" not in record
            and "completion_evidence" not in record):
        record = {**record, "completion_policy": VERIFIED_SNAPSHOT, "completion_evidence": None}
    return record


def _without_scope(record):
    delivery = record.get("delivery")
    if isinstance(delivery, dict) and "scope_digest" in delivery:
        return {**record, "delivery": {k: v for k, v in delivery.items() if k != "scope_digest"}}
    return record


def _proof(resolution, checksum):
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
        if record["status"] not in ("done", "dropped"):
            return record
        proof = self.raw["wait_resolution"]["evidence"]
        if record["rev"] != proof["rev"]:
            return record
        # Only scope removal could have been interrupted in place. Never
        # invent a completion contract for the source of an old proof.
        source = child.raw if record["status"] == "done" else record
        old = _legacy(source, child.bound) if source.get("delivery") else source
        self.digests = digest(canonical(old)), digest(canonical(record))
        return old if proof["digest"] == self.digests[0] else _without_scope(source)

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
                record["wait_resolution"] = _proof(record["wait_resolution"], self.digests[1])
            yield record

    def _history_record(self, item_id, ordinal, prior=None):
        record = self.source.read(item_id, ordinal)
        if ordinal == 1:
            if record is None:
                raise Denied("Missing legacy work-item seed")
            self.creation = record
            return record
        if ordinal == RETIRE:
            if record is None:
                return None
            chain = record.get("chain_sha256")
            if (chain != self.projected.hexdigest()
                    and chain in (self.raw_chain.hexdigest(), self.original.hexdigest())):
                # Validate the old request and event bound before substituting
                # the projected hash for retirement replay.
                lifecycle.replay_retirement(self.raw, record, chain)
                self.rehashed = True
                return {**record, "chain_sha256": self.projected.hexdigest()}
            return record  # Runtime replay requires the projected hash.
        self.digests = None
        self.raw = record
        return _explicit_completion(_without_scope(record.copy() if "wait_resolution" in record else record))

    def _iter_chain(self, item_id, **kwargs):
        retired = RETIRE in self.source.slots.get(item_id, ())
        if retired:
            # A waiter can retire after scope removal but before completion
            # projection. Its exact chain differs from both other formats.
            self.raw_chain = hashlib.sha256()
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
                original = self.raw if previous is not None else record
                self.raw_chain.update(canonical(original) + b"\n")
                if delivery:
                    original = _legacy(original, self.bound)
                if self.digests:
                    original = {**original, "wait_resolution": _proof(record["wait_resolution"], self.digests[0])}
                self.original.update(canonical(original) + b"\n")
                self.projected.update(canonical(record) + b"\n")
            previous = record
            yield record
