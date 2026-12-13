r"""Drop the retired delivery scope_digest from native work-item history.

The runtime now binds delivery with exactly snapshot_id, code_digest and
binding_rev. The previous shape additionally carried scope_digest, the digest
of the canonical scope in force at the binding revision (or null when the
item had no scope): inherited exactly by later revisions and rechecked on a
strict verified-snapshot completion. This migration removes that field and rehashes
object-resolution proofs of affected terminal revisions and retirement
chains. verification_scope is preserved.

Pause the project and stop all writers. Keep them stopped through
verification: lock probes detect contention, not a running installation.
Preview with

    python3 examples/development/migrate_scope.py --config config.toml \
        --project-root DATA/projects/NAME

Then repeat with --apply. Apply preflights every history before the first
write, then rewrites each revision atomically under the records lock, updates
any retirement.json chain hash, and rebuilds the derived index with a strict
audit. After interruption rerun unchanged: projection is idempotent, already
migrated revisions are skipped, and a stale retirement hash is recognized by
reconstructing original deliveries and proof digests at their exact revisions.
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from mizu import work_item_retirement  # noqa: E402
from mizu.completion_evidence import VERIFIED_SNAPSHOT, recorded_policy  # noqa: E402
from mizu.config import load  # noqa: E402
from mizu.errors import Denied, MizuError  # noqa: E402
from mizu.fs import PREVIEW_BYTES, canonical, digest, lock, reuse_owned_locks, safe_read, write_json  # noqa: E402
from mizu.project import Project  # noqa: E402
from mizu.work_items import WorkItems, _present  # noqa: E402


class _OfflineProject(Project):
    def _index_roles(self):
        # Even a read-only startup can rebuild a missing index by replaying
        # unmigrated history. Defer event seeding to the next normal open.
        pass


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


class _Preview(WorkItems):
    """Strict native replay over projected reads, without reattaching stores."""

    def __init__(self, items):
        self.__dict__.update(vars(items))
        self.source = items
        self.changed = 0
        self.retirement_hash = None
        self.proofs = {}
        self.bound = self.digests = None

    def _target(self, record, child):
        # object_waits.validate selects an immutable revision via history(),
        # or the projected retirement via _get(). Offer the legacy variant
        # only on an exact digest match; native replay checks everything else.
        if record["status"] in ("done", "dropped") and record.get("delivery"):
            old = _legacy(record, child.bound)
            proof = self.raw["wait_resolution"]["evidence"]
            if record["rev"] == proof["rev"]:
                self.digests = digest(canonical(old)), digest(canonical(record))
                if proof["digest"] == self.digests[0]:
                    return old
        return record

    def history(self, item_id):
        child = _Preview(self.source)
        revisions = self._history_revisions(item_id, recover=False)
        for record in child._iter_chain(item_id, history_revisions=revisions):
            yield self._target(record, child)

    def _get(self, item_id):
        child = _Preview(self.source)
        revisions = self._history_revisions(item_id, recover=False)
        record = WorkItems._get(child, item_id, history_revisions=revisions)
        return self._target(record, child)

    def _validate_transition(self, previous, record, **kwargs):
        self.digests = None
        super()._validate_transition(previous, record, **kwargs)
        if self.digests:
            old, new = self.digests
            if record["wait_resolution"]["evidence"]["digest"] == old:
                record["wait_resolution"] = _proof(record, new)
                self.proofs[record["rev"]] = new

    def _read(self, name):
        record = self.source._read(name)
        if name.endswith("/retirement.json"):
            if (self.original.digest() != self.projected.digest()
                    and record.get("chain_sha256") == self.original.hexdigest()):
                # Validate the old request and event bound before substituting
                # the projected hash for native retirement validation.
                work_item_retirement.read(self.source, self.raw, self.original.hexdigest())
                self.retirement_hash = self.projected.hexdigest()
                return {**record, "chain_sha256": self.retirement_hash}
            return record  # Native replay requires the projected hash.
        self.raw = record
        return _project(record.copy() if "wait_resolution" in record else record)

    def _iter_chain(self, item_id, **kwargs):
        retired = _present(self.root / "work-items" / item_id / "retirement.json")
        if retired:
            self.original = hashlib.sha256()
            self.projected = hashlib.sha256()
        previous = None
        for record in super()._iter_chain(item_id, **kwargs):
            delivery = record.get("delivery")
            legacy = delivery is not None and "scope_digest" in self.raw["delivery"]
            if legacy or record["rev"] in self.proofs:
                self.changed += 1
            if delivery is not None:
                # Native replay establishes the binding and exact inheritance,
                # even when the binding revision was migrated before a crash.
                if type(delivery["binding_rev"]) is not int:
                    raise Denied("Invalid delivery binding revision")
                if delivery["binding_rev"] == record["rev"]:
                    self.bound = _scope(record)
                    if legacy and previous.get("scope") != record.get("scope"):
                        raise Denied("Old delivery binding requires unchanged scope")
                if legacy:
                    if (self.raw["delivery"]["scope_digest"] != self.bound
                            or (record["status"] == "done" and recorded_policy(record) == VERIFIED_SNAPSHOT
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


def _rewrite(items, name, record):
    write_json(items.root / name, record)
    if items._read(name) != record:
        raise Denied(f"Incorrect migrated record: {name}")


def migrate(items: WorkItems, apply: bool):
    root = items.root
    plans = {}
    records = root / "locks/records.lock"
    with lock(records, blocking=False), reuse_owned_locks((records,)):
        control = json.loads(safe_read(root, "control.json", PREVIEW_BYTES))
        if not isinstance(control, dict) or control.get("paused") is not True:
            raise Denied("Pause the project and stop the installation first")
        queues = root / "locks/queues.lock"
        if queues.exists():
            with lock(queues, blocking=False, create=False):
                pass
        items.require_native_writer()
        for item_id, _, revisions in items._iter_items(recover=False):
            preview = _Preview(items)
            for _ in preview._iter_chain(item_id, history_revisions=revisions):
                pass
            if preview.changed or preview.retirement_hash:
                plans[item_id] = preview.changed, preview.retirement_hash, preview.proofs
        if apply:
            # Recover recognized temporaries even on otherwise unchanged chains.
            for item_id, _, revisions in items._iter_items(recover=True):
                if item_id not in plans:
                    continue
                count, retirement, proofs = plans[item_id]
                prefix = f"work-items/{item_id}"
                if count:
                    for rev in sorted(revisions):
                        name = f"{prefix}/{rev}.json"
                        raw = items._read(name)
                        projected = _project(raw)
                        if rev in proofs:
                            projected = {**projected, "wait_resolution": _proof(projected, proofs[rev])}
                        if projected is not raw:
                            _rewrite(items, name, projected)
                if retirement:
                    name = f"{prefix}/retirement.json"
                    _rewrite(items, name, {**items._read(name), "chain_sha256": retirement})

        # Even after the final rename the index may still need repair.
        repair = bool(plans)
        if apply or not plans:
            audit = items.audit(repair=apply)
            if audit["corrupt_count"] or audit.get("check_jobs", {}).get("corrupt_count"):
                raise Denied("Project audit failed")
            repair = not audit["consistent"]
        if not apply:
            return {"planned": [{"item": key, "revisions": count, "retirement": bool(retirement)}
                                for key, (count, retirement, _) in sorted(plans.items())],
                    "repair_index": repair}
        if not items.audit()["consistent"]:
            raise Denied("Migration left an inconsistent ledger")
    return {"migrated": {"items": len(plans), "revisions": sum(n for n, _, _ in plans.values()),
                         "retirements": sum(bool(h) for _, h, _ in plans.values())}, "verified": True}


def main(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False, description=__doc__.splitlines()[0])
    parser.add_argument("--project-root", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    try:
        root = args.project_root
        if root.is_symlink() or args.config.is_symlink() or not args.config.is_file():
            raise Denied("Use a real project directory and configuration file")
        project = _OfflineProject(load(args.config), root.name, read_only=True)
        if project.root.resolve(strict=True) != root.resolve(strict=True):
            raise Denied("Project root does not match configuration")
        print(json.dumps({"project": project.name, **migrate(project.work_items, args.apply)}))
        return 0
    except (MizuError, OSError, ValueError, RecursionError) as exc:
        print(f"migrate_scope: {str(exc)[:600]}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
