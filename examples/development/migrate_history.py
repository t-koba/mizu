"""Move stopped, paused work-items/ into work_history, including old scope bindings.

Preview with --config FILE --project-root DIR; repeat with --apply while all
writers remain stopped. --max-records bounds the scan (default 100000).
Retry unchanged after interruption, including after rename to work-items.archive.
Run migrate_reminders.py first for current deadlines.

--audit-queued counts implicit completions and affected proofs, retirements
and notice heads without changing the project. If any completion is implicit,
allow temporary space for a full translated history queue and its indexes.
Use --upgrade-queued to install and retry while still stopped and paused.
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
from mizu.fs import rename_exclusive, safe_read_stream  # noqa: E402
from mizu.kernel import QueueStore  # noqa: E402
from mizu.kernel.queues import MAX_MESSAGE_BYTES  # noqa: E402
from mizu.object_waits import subject_of  # noqa: E402
from mizu.project import Project  # noqa: E402
from mizu.work_items import (  # noqa: E402
    HISTORY_QUEUE, HISTORY_UPGRADE, HISTORY_RETIREMENT_ORDINAL as RETIRE, MAX_EVENT_BYTES, MAX_REVISIONS, WorkItems,
    _decode_history, _directory, _history_decl, _history_get, _link, _pointer, _present, _queue_inventory, _record,
    _reject_json_constant, history_id, history_inventory,
)
from mizu.work_notices import INTENT_NAME as NOTICES_INTENT, bind, message_id  # noqa: E402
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


def _prove_queued_conversion(replay, limit, count, completions, resolutions, retired, emit):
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
        translated = QueueStore(staged.root, staged.queues)
        for seq in range(1, count + 1):
            row = source._retained_row(HISTORY_QUEUE, seq)
            body = _link(source, row, row["id"], seq)
            item, ordinal = body["item"], body["ordinal"]
            record = translate((item, ordinal), _decode_history(body))
            if ordinal == RETIRE and item in chains:
                record["chain_sha256"] = chains[item]
            staged._append_history(item, ordinal, record)
            if emit and ((item, ordinal) in completions or (item, ordinal) in resolutions
                         or (ordinal == RETIRE and item in chains)):
                emit(row, translated._retained_row(HISTORY_QUEUE, seq)["body"])

        check = QueuedReplay(replay, limit, staged.root)
        for item, slots in check.slots.items():
            for record in check.history(item):
                if record["status"] == "done" and "completion_policy" not in record:
                    raise Denied("Staged history still has implicit completion")
            head = item, slots[-1]
            if head in completions or head in resolutions:
                bind(source, record, notices.messages(check, record, required=False))


def audit_queued(items, limit, emit=None):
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
        _prove_queued_conversion(replay, limit, count, new_digests, resolutions, retired, emit)
    return {"items": len(replay.slots), "records": count,
            "implicit_done": len(new_digests), "affected_resolutions": len(resolutions),
            "affected_retirements": len(retired),
            "notice_heads": sum(replay.slots[item][-1] == rev for item, rev in changed)}


# One reserved scratch file, outside the strict queue directories. Rename the
# completed stream to commit; reuse scratch for each atomic replacement.
SCRATCH = HISTORY_UPGRADE + ".partial"
HEADER = canonical("work_history.upgrade.v1")
OPERATION_BYTES = 512  # QueueStore._operation_fact uses the retention JSON bound.
PAIR_BYTES = 2 * MAX_MESSAGE_BYTES + OPERATION_BYTES + 8  # envelope, translated body, operation, framing


def _scratch(path):
    return os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb")


def _operation(store, row):
    hid = row["id"]
    if _pointer(store, hid) != row["seq"]:
        raise Denied("History pointer changed")
    return store._pointer_operation(hid, store._id_pointer(hid), "operation",
                                    store._operation_state(HISTORY_QUEUE))


def _stage_upgrade(items, store, limit, scratch):
    chain = hashlib.sha256()
    count = 0

    def emit(row, body):
        nonlocal count
        fact = _operation(store, row)
        line = canonical([row, body, fact])
        if len(line) > PAIR_BYTES:
            raise LimitExceeded("Oversized history upgrade pair")
        stream.write(line)
        chain.update(line)
        count += 1

    with _scratch(scratch) as stream:
        stream.write(HEADER)
        audit_queued(items, limit, emit)
        stream.write(canonical({"pairs": count, "limit": limit, "sha256": chain.hexdigest()}))
        stream.flush()
        os.fsync(stream.fileno())
    return count


def _install_pair(store, row, body, fact, previous, scratch, install):
    seq = row.get("seq")
    if (type(seq) is not int or seq <= previous or row.get("queue") != HISTORY_QUEUE
            or not isinstance(row.get("body"), dict)):
        raise Denied("Invalid history upgrade order")
    hid = store._validate_retained_message(row)
    updated = {**row, "body": body}
    for message in (row, updated):
        _decode_history(_link(store, message, hid, seq))
    if body["ordinal"] != RETIRE:
        for name in store.queues:
            if store._message_by_id(message_id(name, body["item"], body["ordinal"])) is not None:
                raise Denied(f"Affected history has a live notice in {name}")

    def replace(path, old, new, maximum):
        data = canonical(new)
        current = safe_read(store.root, path.relative_to(store.root).as_posix(), maximum)
        if len(data) > maximum or current not in (canonical(old), data):
            raise Denied("History upgrade destination mismatch or oversized replacement")
        if not install:
            return
        if current != data:
            if _present(scratch):
                partial = safe_read(store.root, SCRATCH, maximum)
                if not data.startswith(partial):
                    raise Denied("Unexpected history upgrade scratch file")
                scratch.unlink()
            with _scratch(scratch) as out:
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
            os.replace(scratch, path)
        sync_dir(path.parent)
        sync_dir(store.root)

    live = _operation(store, row)
    if live is not None:
        store._validate_operation(fact, HISTORY_QUEUE)
        if (fact["operation"] != live["operation"] or fact["kind"] != "append"
                or fact["author"] != row["author"] or fact["fingerprint"] != store._fingerprint(row)):
            raise Denied("Invalid history upgrade operation or fingerprint")
        path = store.root / store._operation_name(HISTORY_QUEUE, live["operation"])
        replace(path, fact, {**fact, "fingerprint": store._fingerprint(updated)}, OPERATION_BYTES)
    elif fact is not None:
        raise Denied("History operation boundary changed")
    replace(store._body_path(HISTORY_QUEUE, seq), row, updated, MAX_MESSAGE_BYTES)
    return seq


def _upgrade(items, limit):
    root = items.root
    journal, scratch = root / HISTORY_UPGRADE, root / SCRATCH
    store = QueueStore(root, items.queues)
    maximum = (limit + 1) * PAIR_BYTES

    def scan(stream, install=False):
        if stream.read(len(HEADER)) != HEADER:
            raise Denied("Invalid history upgrade header")
        previous = 0
        chain = hashlib.sha256()
        for count in range(limit + 1):
            line = stream.readline(PAIR_BYTES + 1)
            if len(line) > PAIR_BYTES:
                break
            if line.startswith(b"{"):
                footer = {"pairs": count, "limit": limit, "sha256": chain.hexdigest()}
                if line == canonical(footer) and not stream.read(1):
                    return count
                break
            pair = json.loads(line, object_pairs_hook=_unique, parse_constant=_reject_json_constant)
            if (count == limit or not isinstance(pair, list) or len(pair) != 3
                    or not all(isinstance(v, dict) for v in pair[:2])):
                break
            previous = _install_pair(store, *pair, previous, scratch, install)
            chain.update(line)
        raise Denied("Invalid queued history upgrade journal; retry with original --max-records")

    recovering = _present(journal)

    def resume(stream):
        if recovering:
            scan(stream)  # Check every pair before writing any, on the same pinned file.
            stream.seek(0)
        return scan(stream, True)

    def check_partial(stream):
        if not HEADER.startswith(stream.read(len(HEADER))):
            raise Denied("Unexpected history upgrade scratch file")

    if not recovering:
        if _present(scratch):
            safe_read_stream(root, SCRATCH, maximum, check_partial)
            scratch.unlink()
        try:
            if not _stage_upgrade(items, store, limit, scratch):
                return 0
            safe_read_stream(root, SCRATCH, maximum, scan)
            rename_exclusive(scratch, journal)
            sync_dir(root)
        finally:
            scratch.unlink(missing_ok=True)
    count = safe_read_stream(root, HISTORY_UPGRADE, maximum, resume)
    journal.unlink()
    sync_dir(root)
    return count


def migrate(items, apply, limit, *, audit=False, upgrade=False):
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
        if upgrade:
            if (_present(root / "work-items") or _present(root / "queues/intent.json")
                    or _present(root / NOTICES_INTENT)):
                raise Denied("Legacy history or pending queue or work-notice operation")
            upgraded = _upgrade(items, limit)
            result = audit_queued(items, limit)
            if result["implicit_done"]:
                raise Denied("Installed history still has implicit completions")
            return _verify(items, {**result, "upgraded": upgraded})
        if _present(root / HISTORY_UPGRADE):
            raise Denied("Retry interrupted --upgrade-queued first")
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
        return _verify(items, result)


def _verify(items, result):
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
    group.add_argument("--upgrade-queued", action="store_true", help="Install or resume queued history conversion")
    parser.add_argument("--max-records", type=int, default=100000)
    args = parser.parse_args(argv)
    try:
        root = args.project_root
        if root.is_symlink() or args.config.is_symlink() or not args.config.is_file():
            raise Denied("Use a real project directory and configuration file")
        project = Project(load(args.config), root.name, read_only=True)
        if project.root.resolve(strict=True) != root.resolve(strict=True):
            raise Denied("Project root does not match configuration")
        result = migrate(project.work_items, args.apply, args.max_records, audit=args.audit_queued,
                         upgrade=args.upgrade_queued)
        print(json.dumps({"project": project.name, **result}))
        return 0
    except (MizuError, OSError, ValueError, RecursionError) as exc:
        print(f"migrate_history: {str(exc)[:600]}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
