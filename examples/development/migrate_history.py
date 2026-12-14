"""Move stopped, paused work-items/ into work_history, including old scope bindings.

Preview with --config FILE --project-root DIR; repeat with --apply while all
writers remain stopped. --max-records bounds the scan (default 100000).
Retry unchanged after interruption, including after rename to work-items.archive.
Run migrate_reminders.py first for current deadlines.

--audit-queued counts implicit completions and affected proofs, retirements
and notice heads without changing the project. If any completion is implicit,
allow temporary space for a full translated history queue and its indexes.
The audit replays this queue but never installs it. --max-records bounds each pass.
"""
import argparse
import hashlib
import json
import os
import sys
from copy import copy
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path[:0] = [str(Path(__file__).resolve().parents[2] / "src"), str(Path(__file__).resolve().parent)]

from mizu.config import load  # noqa: E402
from mizu.errors import Denied, LimitExceeded, MizuError  # noqa: E402
from mizu.fs import PREVIEW_BYTES, canonical, digest, lock, reuse_owned_locks, safe_read, sync_dir  # noqa: E402
from mizu.kernel import QueueStore  # noqa: E402
from mizu.kernel.queues import MAX_MESSAGE_BYTES  # noqa: E402
from mizu.object_waits import subject_of  # noqa: E402
from mizu.project import Project  # noqa: E402
from mizu.work_items import (  # noqa: E402
    HISTORY_QUEUE, HISTORY_RETIREMENT_ORDINAL as RETIRE, MAX_EVENT_BYTES, MAX_REVISIONS, WorkItems,
    _decode_history, _directory, _history_decl, _history_get, _link, _pointer, _present, _queue_inventory, _record,
    _reject_json_constant, history_id, history_inventory,
)
from mizu.work_notices import INTENT_NAME as NOTICES_INTENT, bind  # noqa: E402
from mizu_development import notices  # noqa: E402
from migrate_scope import Preview, _explicit_completion, _proof  # noqa: E402


NAMES = {1: "create.json", **{i: f"{i}.json" for i in range(2, MAX_REVISIONS + 1)},
         RETIRE: "retirement.json"}


def _unique(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise Denied("Duplicate legacy JSON key")
    return value


class Legacy:
    def __init__(self, path, limit):
        self.path = path
        self.slots = {}
        ordinals = {name: i for i, name in NAMES.items()}
        with os.scandir(path) as entries:
            for entry in entries:
                item = entry.name
                history_id(item, 1)
                if not _directory(path / item):
                    raise Denied("Missing legacy item directory")
                slots = []
                with os.scandir(entry.path) as files:
                    for file in files:
                        limit -= 1
                        if limit < 0 or file.name not in ordinals:
                            raise Denied("Legacy record limit exceeded or unknown file")
                        slots.append(ordinals[file.name])
                if not slots or sorted(slots) != list(range(1, len(slots) + 1)):
                    raise Denied("Incomplete legacy history")
                self.slots[item] = range(1, len(slots) + 1)

    def revisions(self, item):
        return set(self.slots.get(item, ())) - {1, RETIRE}

    def read(self, item, ordinal):
        if ordinal not in self.slots.get(item, ()):
            return None
        name = f"{item}/{NAMES[ordinal]}"
        raw = safe_read(self.path, name, PREVIEW_BYTES if ordinal in (1, RETIRE) else MAX_EVENT_BYTES)
        record = json.loads(raw.decode(), object_pairs_hook=_unique, parse_constant=_reject_json_constant)
        if not isinstance(record, dict) or (len(raw) > PREVIEW_BYTES and "wait_resolution" not in record):
            raise Denied(f"Invalid legacy record: {name}")
        return record

    def stage(self, items, staged):
        plans = []
        for item in sorted(self.slots):
            preview = Preview(items, self)
            terminal = {}
            chain = preview._iter_chain(item, history_revisions=self.revisions(item), retirement=terminal)
            for ordinal, record in enumerate(chain, 1):
                staged._append_history(item, ordinal, preview.creation if ordinal == 1 else record)
            if terminal["record"]:
                staged._append_history(item, RETIRE, terminal["record"])
            elif active_deadline(record):  # Last revision; retirement above clears the wait.
                raise Denied(f"Current deadline on {item}; run migrate_reminders.py before migrate_history.py")
            if preview.changed or preview.rehashed:
                plans.append({"item": item, "revisions": preview.changed, "retirement": preview.rehashed})
        # Replay exactly the staged bytes, keeping real snapshot, receipt and wait dependencies.
        replay = copy(items)
        replay._history_record = staged._history_record
        replay._history_revisions = self.revisions
        for item in self.slots:
            replay._ledger_row(item, strict=True)
        return plans

    def order(self):
        for item in sorted(self.slots):
            for ordinal in self.slots[item]:
                yield item, ordinal

    def prefix(self, store, staged):
        count = sum(map(len, self.slots.values()))
        inventory = _queue_inventory(store, name_limit=count)
        head = sum(map(len, inventory.values()))
        for seq, (item, ordinal) in enumerate(self.order(), 1):
            pointer = _pointer(store, history_id(item, ordinal))
            if pointer != (seq if seq <= head else None) or (pointer and canonical(
                    _record(store, item, ordinal)) != canonical(staged._history_record(item, ordinal))):
                raise Denied("Destination is not an exact prefix of legacy history")
        return head


def active_deadline(item):
    return (item["status"] in ("blocked", "doing")
            and (item.get("wait") or {}).get("kind") == "deadline")


class Destination(WorkItems):
    def __init__(self, items):
        self.__dict__.update(vars(items))

    # Only the stopped importer can append with work-items/ still present.
    def check_source(self):
        _history_decl(self.queues)


class QueuedReplay(WorkItems):
    """Share one source inventory and read budget across recursive object proofs."""

    def __init__(self, items, limit, history_root=None):
        self.__dict__.update(vars(items))
        self.history_root = history_root or self.root
        self.slots = history_inventory(self.history_root, self.queues, name_limit=limit)
        self.remaining = limit

    def _history_revisions(self, item_id):
        # Do not open the ledger (even its witness uses a read-write connection).
        if item_id not in self.slots:
            raise Denied("Missing queued proof target")
        return set(self.slots[item_id]) - {1, RETIRE}

    def _history_record(self, item_id, ordinal, prior=None):
        if not self.remaining:
            raise LimitExceeded("Queued replay read budget exceeded; increase --max-records")
        self.remaining -= 1
        return _history_get(self.history_root, self.queues, item_id, ordinal, prior)


def _prove_queued_conversion(replay, limit, count, completions, resolutions, retired):
    def translate(key, record):
        if key in completions:
            return _explicit_completion(record)
        if key in resolutions:
            field = "wait_result" if "wait_result" in record else "wait_resolution"
            return {**record, field: _proof(record[field], resolutions[key])}
        return record

    # Hash logical revisions (including the seed), not compact queue messages.
    replay.remaining = limit
    chains = {}
    for item in retired:
        chain = hashlib.sha256()
        for record in replay.history(item):
            chain.update(canonical(translate((item, record["rev"]), record)) + b"\n")
        chains[item] = chain.hexdigest()

    source = QueueStore(replay.root, replay.queues)
    with TemporaryDirectory() as tmp:
        staged = copy(replay)
        staged.root = Path(tmp)
        for seq in range(1, count + 1):
            row = source._retained_row(HISTORY_QUEUE, seq)
            body = _link(source, row, row["id"], seq)
            item, ordinal = body["item"], body["ordinal"]
            record = translate((item, ordinal), _decode_history(body))
            if ordinal == RETIRE and item in chains:
                record["chain_sha256"] = chains[item]
            staged._append_history(item, ordinal, record)

        check = QueuedReplay(replay, limit, staged.root)
        for item, slots in check.slots.items():
            for record in check.history(item):
                if record["status"] == "done" and "completion_policy" not in record:
                    raise Denied("Staged history still has implicit completion")
            head = item, slots[-1]
            if head in completions or head in resolutions:
                bind(source, record, notices.messages(check, record, required=False))


def audit_queued(items, limit):
    if _present(items.root / "queues/intent.json") or _present(items.root / NOTICES_INTENT):
        raise Denied("Pending queue or work-notice operation")
    replay = QueuedReplay(items, limit)
    proofs = {}
    new_digests = {}
    for item in replay.slots:
        wait = {}
        for record in replay.history(item):
            key = item, record["rev"]
            if record["status"] == "done" and "completion_policy" not in record:
                new_digests[key] = digest(canonical(_explicit_completion(record)))
            elif "wait_resolution" in record and subject_of(wait):
                # Replay already validated the exact revision, state and digest.
                proof = record["wait_resolution"]["evidence"]
                proofs[key] = proof["event"], proof["rev"]
            wait = record.get("wait") or {}
    resolutions = {key: new_digests[target] for key, target in proofs.items() if target in new_digests}
    changed = new_digests.keys() | resolutions.keys()
    retired = {item for item, _ in changed if replay.slots[item][-1] == RETIRE}
    count = sum(map(len, replay.slots.values()))
    if new_digests:
        _prove_queued_conversion(replay, limit, count, new_digests, resolutions, retired)
    return {"items": len(replay.slots), "records": count,
            "implicit_done": len(new_digests), "affected_resolutions": len(resolutions),
            "affected_retirements": len(retired),
            "notice_heads": sum(replay.slots[item][-1] == rev for item, rev in changed)}


def migrate(items, apply, limit, *, audit=False):
    if limit < 1:
        raise Denied("--max-records must be positive")
    root = items.root
    records = root / "locks/records.lock"
    with lock(records, blocking=False, create=False), reuse_owned_locks((records,)):
        control = json.loads(safe_read(root, "control.json", PREVIEW_BYTES))
        if not isinstance(control, dict) or control.get("paused") is not True:
            raise Denied("Pause the project and stop the installation first")
        queues = root / "locks/queues.lock"
        if _present(queues):
            with lock(queues, blocking=False, create=False):
                pass
        items.require_native_writer()
        _history_decl(items.queues)
        if audit:
            return audit_queued(items, limit)
        active, archive = root / "work-items", root / "work-items.archive"
        pending = _directory(active)
        if pending == _directory(archive):
            raise Denied("Expected exactly one legacy source or archive")
        source = Legacy(active if pending else archive, limit)
        total = sum(map(len, source.slots.values()))
        store = QueueStore(root, items.queues)
        with TemporaryDirectory() as tmp:
            staged = copy(items)
            staged.root = Path(tmp)
            plans = source.stage(items, staged)
            destination = Destination(items)
            if _present(root / "queues/intent.json"):
                if not apply:
                    raise Denied("Queue recovery pending; retry with --apply")
                intent = store._retention_json("queues/intent.json", "Invalid pending append", MAX_MESSAGE_BYTES)
                message = intent.get("message")
                seq = message.get("seq") if isinstance(message, dict) else None
                if intent.get("kind", "append") != "append" or type(seq) is not int or not 1 <= seq <= total:
                    raise Denied("Unexpected pending queue operation")
                expected = QueueStore(staged.root, items.queues)._retained_row(HISTORY_QUEUE, seq)
                if canonical({**message, "at": expected["at"]}) != canonical(expected):
                    raise Denied("Pending append disagrees with legacy history")
                destination._recover_history()
            head = source.prefix(store, staged)
            if not pending and head != total:
                raise Denied("Archived history is incomplete in destination")
            result = {"items": len(source.slots), "records": total, "existing": head, "planned": plans}
            if not apply:
                return result
            if pending:
                for seq, (item, ordinal) in enumerate(source.order(), 1):
                    if seq > head:
                        destination._append_history(item, ordinal, staged._history_record(item, ordinal))
                if source.prefix(store, staged) != total or _present(archive):
                    raise Denied("Cannot archive unverified history or overwrite archive")
                active.rename(archive)
                sync_dir(root)
        items.audit(repair=True)
        if not items.audit()["consistent"]:
            raise Denied("Migration left an inconsistent ledger")
        return {**result, "verified": True}


def main(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False, description=__doc__.splitlines()[0])
    parser.add_argument("--project-root", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--apply", action="store_true")
    group.add_argument("--audit-queued", action="store_true",
                       help="Read-only queued implicit-done preflight (no project writes)")
    parser.add_argument("--max-records", type=int, default=100000)
    args = parser.parse_args(argv)
    try:
        root = args.project_root
        if root.is_symlink() or args.config.is_symlink() or not args.config.is_file():
            raise Denied("Use a real project directory and configuration file")
        project = Project(load(args.config), root.name, read_only=True)
        if project.root.resolve(strict=True) != root.resolve(strict=True):
            raise Denied("Project root does not match configuration")
        result = migrate(project.work_items, args.apply, args.max_records, audit=args.audit_queued)
        print(json.dumps({"project": project.name, **result}))
        return 0
    except (MizuError, OSError, ValueError, RecursionError) as exc:
        print(f"migrate_history: {str(exc)[:600]}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
