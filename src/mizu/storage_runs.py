"""Bounded, typed live-run references and interruptible run retirement.

Internal to storage.prune; callers hold the project maintenance exclusions.
No prose, provider CI IDs, historical audit run fields or snapshot references
are roots. Unknown run envelopes are retained, never interpreted as completion.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import os
import re
import shutil
import stat
import time
import uuid
from array import array
from bisect import bisect_left
from pathlib import Path

from .config import MAX_STORAGE_RUN_ENTRIES, is_outcome_name
from .run_activity import RUN_RECORDS
from .errors import Denied, LimitExceeded
from .fs import DIGEST, canonical, digest, identifier, loads_finite, read_json, safe_read, sync_dir, write_json

MAX_ENTRIES = MAX_STORAGE_RUN_ENTRIES
MAX_BYTES = 64 * 1024 * 1024
RECORD_BYTES = 1024 * 1024
PREVIEW_ROWS = 100
MAX_DEPTH = 8
RUN_ID = re.compile(r"[0-9a-f]{32}\Z")


def _directory(path):
    info = path.lstat()
    return stat.S_ISDIR(info.st_mode) and not getattr(info, "st_file_attributes", 0) & 0x400


def _stamp(value):
    if not isinstance(value, str):
        raise ValueError("missing timestamp")
    value = dt.datetime.fromisoformat(value)
    if value.tzinfo is None:
        raise ValueError("naive timestamp")
    return value.timestamp()


class Scan:
    def __init__(self, root):
        self.root = root
        self.entries = self.bytes = 0

    def children(self, directory, limit=MAX_ENTRIES):
        try:
            directory.lstat()
        except FileNotFoundError:
            return []
        if not _directory(directory):
            raise Denied("Unsafe run-reference directory")
        result = []
        with os.scandir(directory) as entries:
            for entry in entries:
                self.entries += 1
                if self.entries > MAX_ENTRIES or len(result) >= limit:
                    raise LimitExceeded("Run-reference entry bound exceeded")
                result.append(Path(entry.path))
        return sorted(result)

    def each(self, directory):
        """Yield one directory's entries one at a time.

        Unlike :meth:`children` this keeps no aggregate count: every entry is
        its own bounded step, so a directory may hold any number of entries.
        The caller validates each entry and reads it under its own limit.
        """
        try:
            directory.lstat()
        except FileNotFoundError:
            return
        if not _directory(directory):
            raise Denied("Unsafe run-reference directory")
        with os.scandir(directory) as entries:
            for entry in entries:
                yield Path(entry.path)

    def raw(self, path, limit=RECORD_BYTES, *, aggregate=True):
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or getattr(info, "st_file_attributes", 0) & 0x400):
            raise Denied("Unsafe run-reference record")
        raw = safe_read(self.root, path.relative_to(self.root).as_posix(), limit)
        if aggregate:
            self.bytes += len(raw)
            if self.bytes > MAX_BYTES:
                raise LimitExceeded("Run-reference byte bound exceeded")
        return raw

    def record(self, path, limit=RECORD_BYTES, *, aggregate=True):
        value = loads_finite(self.raw(path, limit, aggregate=aggregate))
        if not isinstance(value, dict):
            raise Denied("Malformed run-reference record")
        return value

    def optional(self, path, *, aggregate=True):
        try:
            path.lstat()
        except FileNotFoundError:
            return None
        return self.record(path, aggregate=aggregate)

    def preflight(self, directory, depth=0, *, file_limit=RECORD_BYTES):
        """lstat every member before ledger reads or recursive retirement.

        One entry is one step: a merely large payload is never refused by an
        aggregate count or byte total, only by depth and by its individual
        files. Opaque payloads (file_limit=None) need no parsing or byte
        budget. Never descend through a link or Windows reparse point,
        including ones hidden under otherwise safe dirs.
        """
        if depth > MAX_DEPTH:
            raise LimitExceeded("Run-reference subtree depth bound exceeded")
        for path in self.each(directory):
            info = path.lstat()
            if getattr(info, "st_file_attributes", 0) & 0x400:
                raise Denied("Unsafe run-reference subtree entry")
            if stat.S_ISDIR(info.st_mode):
                self.preflight(path, depth + 1, file_limit=file_limit)
            elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                if file_limit is not None and info.st_size > file_limit:
                    raise LimitExceeded("Run-reference subtree byte bound exceeded")
            else:
                raise Denied("Unsafe run-reference subtree entry")


def _run(value):
    if not isinstance(value, str) or RUN_ID.fullmatch(value) is None:
        raise Denied("Invalid local run reference")
    return value



def _terminal(run, started, records, clock):
    """Validate lifecycle envelopes, not delivery effects or opaque payloads.

    plan separately roots unresolved delivery_settlement records; this status
    predicate is never evidence that a SharedRecords receipt effect settled.
    """
    try:
        if (not started or started.get("run") != run or not RUN_ID.fullmatch(run)
                or not isinstance(started.get("snapshot"), str)
                or not DIGEST.fullmatch(started["snapshot"])):
            return False
        identifier(started["role"])
        stamp = _stamp(started["started_at"])
        if stamp > clock:
            return False
        child = "parent_run" in started
        if child and _run(started["parent_run"]) == run:
            return False
        envelopes = {name: record for name, record in records.items() if record is not None}
        if len(envelopes) > 1:
            # Runtime may record an error then rewrite its result by merging
            # that same error. No other pair of terminal envelopes is emitted
            # by a consistent successful or interrupted lifecycle.
            if set(envelopes) != {"result.json", "error.json"} or child:
                return False
            error, result = envelopes["error.json"], envelopes["result.json"]
            if (error.get("status") != "interrupted" or result.get("status") != "interrupted"
                    or any(key not in result or result[key] != value for key, value in error.items())):
                return False
        found = False
        for name, record in records.items():
            if record is None:
                continue
            if (record.get("run") != run or record.get("role") != started["role"]
                    or not stamp <= _stamp(record.get("finished_at")) <= clock):
                return False
            if child:
                if (name == "result.json" or record.get("parent_run") != started["parent_run"]
                        or record.get("snapshot") != started["snapshot"]):
                    return False
            elif name == "child.json" or "parent_run" in record:
                return False
            status = record.get("status")
            if name == "error.json" or (name == "result.json" and status in ("interrupted", "bounded")):
                if status not in ("interrupted", "bounded") or not isinstance(record.get("error"), str):
                    return False
            elif name == "child.json":
                if status == "bounded":
                    if record.get("bound") not in ("deadline", "drain", "requests", "tools"):
                        return False
                elif status != "completed" or "bound" in record:
                    return False
                if not isinstance(record.get("answer"), str):
                    return False
            elif name == "result.json" and status in ("completed", "waiting"):
                # Prepared is recoverable intermediate evidence: publication
                # and post-processing have not yet completed.
                finish = record.get("finish")
                if finish is not None:
                    if (not isinstance(record.get("snapshot"), str)
                            or not DIGEST.fullmatch(record["snapshot"])):
                        return False
                    if (not isinstance(finish, dict) or not is_outcome_name(finish.get("outcome"))
                            or not isinstance(finish.get("summary"), str)
                            or not isinstance(finish.get("state"), str)):
                        return False
                elif not (status == "waiting" and isinstance(record.get("selection"), dict)
                          and "profile" in record["selection"]
                          and record["selection"]["profile"] in (None, "")):
                    return False
            else:
                return False
            found = True
        return found
    except (ValueError, KeyError, TypeError, Denied, OverflowError):
        return False



def _live_source_refs(project):
    from .fs import lock, reuse_owned_locks

    path = project.root / "locks" / "queues.lock"
    with reuse_owned_locks((path,)), lock(path, blocking=False):
        return _live_source_refs_locked(project)


def _live_source_refs_locked(project):
    """Every source address a live reference names, one bounded entry at a time.

    Their number belongs to the deployment's live state, so no constant caps
    the total: each queue body and each WorkItem head is read under its own
    step bound.
    """
    refs = set()
    for declaration in project.config.queues.values():
        if not any(field.type == "source_ref" or
                   field.type == "list" and field.item is not None and field.item.type == "source_ref"
                   for field in declaration.fields.values()):
            continue
        for body in project.kernel_queues.current_bodies(declaration):
            refs.update(declaration.source_references(body))
    for head in project.work_items.validated_live_heads():
        refs.update(head.get("source_refs", ()))
    return refs


def _source_receipt_present(root, path):
    try:
        relative = path.relative_to(root)
    except ValueError as exc:
        raise Denied("Source-receipt path escaped project") from exc
    cursor = root
    for part in relative.parts:
        cursor = cursor / part
        try:
            info = cursor.lstat()
        except FileNotFoundError:
            return False
        except OSError as exc:
            raise Denied("Cannot inspect source-receipt path") from exc
        if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
            raise Denied("Unsafe source-receipt directory")
    return True


def _source_receipt_shape(scan, receipt_dir, record, max_body):
    result, body = record.get("result"), record.get("body")
    if (not isinstance(result, dict) or not isinstance(body, dict)
            or result.get("raw_available") is not True
            or body.get("representation") != "raw-response-body"
            or type(body.get("byte_length")) is not int
            or not 0 <= body["byte_length"] <= max_body
            or not isinstance(body.get("sha256"), str) or not DIGEST.fullmatch(body["sha256"])
            or result.get("sha256") != body["sha256"]):
        raise Denied("Source reference does not name a retained fetch body")
    expected = {"receipt.json", "payload"} | ({"decoded"} if "decoded" in record else set())
    if {path.name for path in scan.children(receipt_dir)} != expected:
        raise Denied("Unexpected source receipt contents")
    payload = receipt_dir / "payload"
    if [path.name for path in scan.children(payload)] != ["body"]:
        raise Denied("Invalid retained source payload")
    body_info = (payload / "body").lstat()
    if (not stat.S_ISREG(body_info.st_mode) or body_info.st_nlink != 1
            or getattr(body_info, "st_file_attributes", 0) & 0x400
            or body_info.st_size != body["byte_length"]):
        raise Denied("Invalid retained source payload")
    if "decoded" in record:
        from .web import DECODED_REPRESENTATION
        metadata = record["decoded"]
        try:
            info = (receipt_dir / "decoded").lstat()
        except OSError as exc:
            raise Denied("Missing retained decoded source") from exc
        if (not isinstance(metadata, dict)
                or metadata.get("representation") != DECODED_REPRESENTATION
                or type(metadata.get("byte_length")) is not int
                or not 0 <= metadata["byte_length"] <= MAX_BYTES
                or not isinstance(metadata.get("sha256"), str)
                or not DIGEST.fullmatch(metadata["sha256"])
                or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or getattr(info, "st_file_attributes", 0) & 0x400
                or info.st_size != metadata["byte_length"]):
            raise Denied("Invalid retained decoded source")


def _source_record(project, scan, receipts, identity, record_limit, *, portable=False):
    from .web import _validation_scope_for, validate_retained_record

    receipt_dir = receipts / identity
    record = scan.record(receipt_dir / "receipt.json", limit=record_limit)
    validate_retained_record(record, receipts,
                             _validation_scope_for(receipts, portable=portable), identity, "fetch")
    _source_receipt_shape(scan, receipt_dir, record, project.config.web["max_bytes"])
    return record


def _validate_source_ref(project, scan, run, identity, record_limit, *, portable=False):
    root = project.root
    archive = root / "source-receipts" / run / "sources"
    local = root / "runs" / run / "sources"
    archive_dir = archive / identity
    local_dir = local / identity
    archived = _source_receipt_present(root, archive_dir)
    local_present = _source_receipt_present(root, local_dir)
    if archived and local_present:
        raise Denied("Ambiguous duplicate source receipt locations")
    receipts = archive if archived else local
    if archived or local_present:
        _source_record(project, scan, receipts, identity, record_limit, portable=portable)
        return archived
    raise Denied("Missing or invalid retained source receipt")


def _source_archive_inventory(project, scan, live_refs):
    """Every archived receipt, one bounded step at a time.

    The archive grows with retained history, so no aggregate entry total may
    decide how much of it exists: each run and receipt is listed and checked
    on its own, and each victim's payload is preflighted under its own budget.
    """
    root = project.root / "source-receipts"
    victims, empty_runs = [], []
    for run_dir in scan.each(root):
        if not RUN_ID.fullmatch(run_dir.name) or not _directory(run_dir):
            raise Denied("Unexpected source-receipt archive entry")
        members = 0
        for member in scan.each(run_dir):
            members += 1
            if member.name != "sources":
                raise Denied("Unexpected source-receipt archive member")
        receipts = 0
        if members:
            for receipt_dir in scan.each(run_dir / "sources"):
                receipts += 1
                if not DIGEST.fullmatch(receipt_dir.name) or not _directory(receipt_dir):
                    raise Denied("Unexpected archived source receipt")
                address = f"{run_dir.name}:{receipt_dir.name}"
                if address not in live_refs:
                    Scan(project.root).preflight(receipt_dir, file_limit=None)
                    victims.append(address)
        if not receipts:
            empty_runs.append(run_dir.name)
    return sorted(victims), sorted(empty_runs)


JOURNAL = "maintenance/run-retention"
JOURNAL_VERSION = 2
#: One carried run is one record: it is read under the same 64 MiB bound as
#: every other managed record. Exceeding it drops that entry only (the cache
#: is rebuilt by a later pass), never blocks deletion.
JOURNAL_ENTRY_BYTES = MAX_BYTES


def _journal_entry(run, entry):
    """Validate one carried run fact; any defect drops that entry only."""
    if (not isinstance(run, str) or not run or len(run) > 255 or run in (".", "..")
            or "/" in run or "\\" in run or not isinstance(entry, dict)):
        return None
    if set(entry) != {"refs", "terminal", "stamp", "fingerprint"}:
        return None
    refs = entry["refs"]
    # A run's own record set is bounded by its per-record limits, not by the
    # entry budget of one pass: capping it here would make a run with more
    # records than a pass discard the whole journal on every load and so
    # restart the same pass forever.
    if (not isinstance(refs, list)
            or any(not isinstance(ref, str) or RUN_ID.fullmatch(ref) is None for ref in refs)):
        return None
    if type(entry["terminal"]) is not bool:
        return None
    stamp = entry["stamp"]
    if stamp is not None and (type(stamp) not in (int, float) or not 0 <= stamp < 2 ** 63):
        return None
    rows = entry["fingerprint"]
    if not isinstance(rows, list) or not rows:
        return None
    fingerprint, names = [], set()
    for row in rows:
        if not isinstance(row, list) or len(row) != 3:
            return None
        name, size, mtime = row
        if not isinstance(name, str) or not name or len(name) > 4096:
            return None
        if name != ".":
            parts = name.split("/")
            if (name.startswith("/") or "\\" in name
                    or any(part in ("", ".", "..") for part in parts)):
                return None
        if type(size) is not int or size < 0 or type(mtime) is not int:
            return None
        if name in names:
            return None
        names.add(name)
        fingerprint.append([name, size, mtime])
    return {"refs": refs, "terminal": entry["terminal"],
            "stamp": None if stamp is None else float(stamp),
            "fingerprint": fingerprint}


class Journal:
    """Per-run facts carried between bounded retention passes.

    Each run's facts are their own record under
    ``maintenance/run-retention/runs/<run>``, so a pass reads and writes only
    the runs it touched: no single file holds the whole history and no constant
    decides how much of it may exist.

    A cache, never evidence: an entry is reused only while the exact record
    metadata it was derived from is unchanged, and a missing, corrupt or
    oversized entry is discarded and rebuilt by a later pass. Nothing is
    deleted from its contents alone; the complete carried graph is closed over
    the live pin sources of the same pass before any retirement.
    """

    def __init__(self, project):
        self.directory = project.root / JOURNAL / "runs"

    def _path(self, run):
        return self.directory / run

    def get(self, run):
        try:
            raw = read_json(self._path(run), None, max_bytes=JOURNAL_ENTRY_BYTES)
        except (Denied, LimitExceeded, OSError, ValueError):
            return None
        if (not isinstance(raw, dict) or raw.get("version") != JOURNAL_VERSION
                or raw.get("run") != run):
            return None
        return _journal_entry(run, raw.get("facts"))

    def put(self, run, facts):
        write_json(self._path(run), {"version": JOURNAL_VERSION, "run": run, "facts": facts})

    def forget(self, runs):
        for run in runs:
            try:
                self._path(run).unlink()
            except FileNotFoundError:
                pass

    def names(self):
        try:
            with os.scandir(self.directory) as entries:
                return [entry.name for entry in entries]
        except FileNotFoundError:
            return []

    def __len__(self):
        return len(self.names())


def _run_names(root):
    """Every run directory name in name order; safety is checked by the caller."""
    try:
        with os.scandir(root / "runs") as entries:
            return sorted(entry.name for entry in entries)
    except FileNotFoundError:
        return []


def _journal_current(facts, directory):
    """True while every record the facts were derived from is unchanged."""
    try:
        for name, size, mtime in facts["fingerprint"]:
            info = (directory if name == "." else directory / name).lstat()
            if info.st_size != size or info.st_mtime_ns != mtime:
                return False
    except OSError:
        return False
    return True


def _run_facts(scan, directory, clock):
    """Read one run's reference facts under the pass budget, with a fingerprint.

    The fingerprint covers every record read and every directory listed, so a
    later add, removal or rewrite of anything they were derived from
    invalidates the entry instead of reusing stale facts.
    """
    fingerprint = []

    def seen(path):
        info = path.lstat()
        fingerprint.append(["." if path == directory else path.relative_to(directory).as_posix(),
                            info.st_size, info.st_mtime_ns])

    seen(directory)
    started = scan.optional(directory / "started.json")
    if started is not None:
        seen(directory / "started.json")
    records = {}
    for name in RUN_RECORDS:
        record = scan.optional(directory / name)
        records[name] = record
        if record is not None:
            seen(directory / name)
    refs = []
    for record in (started, *records.values()):
        if record and "parent_run" in record:
            refs.append(record["parent_run"])
    for name in ("consultations", "delegations"):
        listed = False
        for path in scan.each(directory / name):
            if not listed:
                seen(directory / name)
                listed = True
            # One record is one step: a run may keep any number of them.
            record = Scan(directory).record(path)
            seen(path)
            if name == "delegations":
                refs.append(record.get("run"))
            else:
                answers = record.get("answers")
                if not isinstance(answers, list):
                    raise Denied("Malformed consultation links")
                for answer in answers:
                    if not isinstance(answer, dict):
                        raise Denied("Malformed consultation link")
                    refs.append(answer.get("run"))
    terminal = _terminal(directory.name, started, records, clock)
    return {"refs": refs, "terminal": terminal,
            "stamp": _stamp(started["started_at"]) if terminal else None,
            "fingerprint": fingerprint}


def _incomplete(days, limited, reason, progress=None):
    """One pass that could not finish; nothing may be retired from it."""
    result = {"complete": False, "days": days, "limited": limited, "reason": reason,
              "component_count": 0, "run_count": 0, "runs": [], "truncated": False}
    if progress is not None:
        result["progress"] = progress
    return result


class _RunPassLimited(Exception):
    """A journal-backed pass reached its per-run source-read budget."""


def _components(names, facts, pins, clock, days):
    """Yield retiring components from sorted run names, one at a time.

    ``facts(run)`` returns one run's carried facts. One pass reads every run
    once and links it to its references in a union-find over indices; memory
    is a few integers per run plus one component, and nothing is held for a
    component after it is yielded. Components arrive in run-name order.
    """
    count = len(names)
    parent = array("q", range(count))
    eligible = bytearray(count)

    def find(index):
        while parent[index] != index:
            parent[index] = parent[parent[index]]
            index = parent[index]
        return index

    for index, name in enumerate(names):
        entry = facts(name)
        if entry["terminal"] and clock - entry["stamp"] > days * 86400:
            eligible[index] = 1
        for linked in entry["refs"]:
            linked = _run(linked)
            other = bisect_left(names, linked)
            if other == count or names[other] != linked:
                raise Denied("Missing referenced run member")
            left, right = find(index), find(other)
            if left != right:
                if left < right:
                    parent[right] = left
                else:
                    parent[left] = right
    # Bucket members by root; each component becomes one contiguous,
    # already-sorted slice.
    start = array("q", [0]) * (count + 1)
    for index in range(count):
        start[find(index) + 1] += 1
    for index in range(count):
        start[index + 1] += start[index]
    cursor = array("q", start)
    order = array("q", [0]) * count
    for index in range(count):
        root = find(index)
        order[cursor[root]] = index
        cursor[root] += 1
    for root in range(count):
        first, last = start[root], start[root + 1]
        if first == last:
            continue
        members = [names[order[position]] for position in range(first, last)]
        if (days and all(eligible[order[position]] for position in range(first, last))
                and not any(run in pins for run in members)):
            yield members


def plan(project, *, settlement_pins=None, scan=None, journal=None):
    """Recomputed under locks on every preview/apply. Bounds close globally."""
    root = project.root
    scan = scan if scan is not None else Scan(root)
    days = project.config.limits.run_retention_days
    if type(days) is not int or not 0 <= days <= 3650:
        raise Denied("Invalid run_retention_days (expected 0–3650)")
    clock = time.time()
    if settlement_pins is None:
        from . import delivery_settlement
        try:
            settlement_pins, _, _ = delivery_settlement.inventory(root, Scan(root))
        except (Denied, LimitExceeded, OSError, ValueError, TypeError) as exc:
            return _incomplete(days, isinstance(exc, LimitExceeded), str(exc)[:256])
    spool_path = None
    try:
        from .source_refs import parse_source_ref
        from .web import portable_source_scope
        portable = portable_source_scope(root)
        source_refs = _live_source_refs(project)
        source_record_limit = min(6 * project.config.web["max_bytes"] + 4 * 1024 * 1024, MAX_BYTES)
        local_source_refs = {}
        for source_ref in sorted(source_refs):
            run, identity = parse_source_ref(source_ref)
            # One receipt is one step: its own limits bound it however many
            # live references the deployment holds.
            if not _validate_source_ref(project, Scan(root), run, identity, source_record_limit,
                                        portable=portable):
                local_source_refs[source_ref] = (run, identity)
        source_archives = []
        source_victims, source_empty_dirs = _source_archive_inventory(project, scan, source_refs)
        if not days:
            hasher = hashlib.sha256()
            hasher.update(b"facts " + canonical({"source_archives": source_archives,
                                                  "source_victims": source_victims,
                                                  "source_empty_dirs": source_empty_dirs}))
            return {"complete": True, "days": days, "scanned_at": clock,
                    "component_count": 0, "run_count": 0, "runs": [], "truncated": False,
                    "pinned_runs": 0, "runs_seen": 0,
                    "source_archives": source_archives, "source_victims": source_victims,
                    "source_empty_dirs": source_empty_dirs,
                    "plan_sha256": hasher.hexdigest(), "spool": None}
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
            OverflowError, RecursionError) as exc:
        # ``limited`` separates a capacity bound (history larger than one pass)
        # from unsafe, malformed or unreadable state; only the former permits
        # cleanup that needs no reference graph.
        return _incomplete(days, isinstance(exc, LimitExceeded), str(exc)[:256])
    pins, names = set(), []

    def present(value):
        run = _run(value)
        index = bisect_left(names, run)
        return index < len(names) and names[index] == run

    def existing(value):
        if not present(value):
            raise Denied("Missing referenced run member")
        return value

    def pin(value):
        # No cap on the pin total: pins are the live references the deployment
        # actually holds, and each one is reached through a bounded source
        # entry. A cap here would refuse every pass once real live state
        # outgrows one constant, and would protect nothing (a pin only keeps
        # a run).
        pins.add(existing(value))

    try:
        # Physical-run policy is independent of usage reports and the aggregate
        # entry/byte safety budgets for nested evidence and permanent ledgers.
        # The listing is the deployment's run set: every entry is its own
        # step, so no constant decides how many runs a pass can see.
        names = _run_names(root)
        for name in names:
            if not _directory(root / "runs" / name):
                raise Denied("Unsafe run directory")
        reads = 0
        facts_by_run = {} if journal is None else None
        if journal is None:
            for run in names:
                # One run is one step: its records get their own entry and byte
                # budgets, so another run's size cannot refuse it.
                facts_by_run[run] = _run_facts(Scan(root), root / "runs" / run, clock)
        else:
            journal.forget(set(journal.names()) - set(names))

        # A current typed review owns its immutable run receipt. Replacing the
        # observer cursor releases it; historical snapshot.run is still audit
        # metadata rather than a general run-retention root.
        from mizu_development.review_policy import cursor_evidence
        for path in scan.each(root / "observed"):
            cursor = scan.record(path, aggregate=False)
            evidence = cursor_evidence(cursor, path.stem)
            if evidence:
                pin(evidence.run)

        for run in settlement_pins:
            pin(run)

        # Pending scheduler continuations own both their source evidence and
        # any already-created successor. The reserved ID can precede its run
        # directory; source evidence, by contrast, must exist. Pointer metadata
        # is bounded and validated by its single owner.
        from .continuations import entries as continuation_entries, pointer_at
        for intent in continuation_entries(pointer_at(root)):
            pin(intent["source_run"])
            if present(intent["successor"]):
                pin(intent["successor"])

        from . import safe_point
        fence = safe_point.read(project.snapshots)
        if fence is not None:
            pin(fence["source_run"])
            pin(fence["run"])

        for path in scan.each(root / "active"):
            pin(scan.record(path, aggregate=False).get("run"))
        for path in scan.each(root / "selection"):
            # Other classification caches contain no live run pointer.
            if path.name.endswith("-wait.json"):
                record = scan.record(path, aggregate=False)
                if (record.get("version") == 1 and isinstance(record.get("fingerprint"), str)
                        and DIGEST.fullmatch(record["fingerprint"])):
                    run = record.get("run")
                    if run == "":  # documented invalidation sentinel
                        continue
                    existing(run)
                    saved = scan.optional(root / "runs" / run / "result.json", aggregate=False)
                    selection = scan.optional(root / "runs" / run / "selection.json", aggregate=False)
                    if saved and saved.get("run") == run and saved.get("status") == "waiting" and selection is not None:
                        pin(run)
                else:
                    raise Denied("Malformed selection wait")



        def carried(run):
            nonlocal reads
            if facts_by_run is not None:
                return facts_by_run[run]
            directory = root / "runs" / run
            entry = journal.get(run)
            if entry is not None and _journal_current(entry, directory):
                return entry
            if reads >= max(1, project.config.limits.run_retention_scan_runs):
                raise _RunPassLimited("Run-retention pass budget reached")
            try:
                entry = _run_facts(Scan(root), directory, clock)
            except LimitExceeded as exc:
                raise _RunPassLimited(str(exc)) from exc
            journal.put(run, entry)
            reads += 1
            return entry

        by_run = {}
        for address, (run, _) in local_source_refs.items():
            by_run.setdefault(run, []).append(address)
        source_archives = []
        # The plan is streamed, never materialized: one component at a time,
        # one run's facts at a time, each preflight and each manifest under
        # its own step budget. How much history expires is the deployment's
        # decision, so no total may refuse the deletion that enforces it.
        hasher = hashlib.sha256()
        runs_preview, component_count, run_count = [], 0, 0
        stream = None
        if journal is not None:
            maintenance = root / "maintenance"
            maintenance.mkdir(parents=True, exist_ok=True)
            # A previous apply may have died between writing its spool and
            # consuming it. Nothing references an old spool: the plan is
            # recomputed on every pass and the quarantine manifests hold the
            # durable intent.
            for stale in maintenance.glob("prune-runs-*.jsonl"):
                stale.unlink(missing_ok=True)
            spool_path = maintenance / f"prune-runs-{uuid.uuid4().hex}.jsonl"
            stream = open(spool_path, "wb")
        try:
            for component in _components(names, carried, pins, clock, days):
                component_count += 1
                run_count += len(component)
                if len(runs_preview) < PREVIEW_ROWS:
                    runs_preview.extend(component[:PREVIEW_ROWS - len(runs_preview)])
                hasher.update(b"component " + canonical(component))
                for run in component:
                    source_archives.extend(by_run.get(run, ()))
                    # Check the entire payload, not only the lifecycle/link
                    # JSON that made the run eligible.
                    Scan(root).preflight(root / "runs" / run, file_limit=None)
                if len(canonical(component)) + 1024 > RECORD_BYTES:
                    raise LimitExceeded("Run component exceeds quarantine manifest bound")
                if stream is not None:
                    stream.write(canonical({"kind": "component", "runs": component}))
            source_archives.sort()
            # Validate raw bodies only when their run is actually leaving the
            # retained-run tree. Young, pinned and disabled-retention runs keep
            # the local receipt and need no relocation work.
            for address in source_archives:
                run, identity = parse_source_ref(address)
                _source_tree(project, Scan(root), root / "runs" / run / "sources", identity,
                             source_record_limit, portable=portable)
            facts = {"source_archives": source_archives, "source_victims": source_victims,
                     "source_empty_dirs": source_empty_dirs}
            hasher.update(b"facts " + canonical(facts))
            plan_sha256 = hasher.hexdigest()
            if stream is not None:
                stream.write(canonical({"kind": "plan", "version": 1, "days": days,
                                        "scanned_at": clock, "plan_sha256": plan_sha256,
                                        "component_count": component_count,
                                        "run_count": run_count}))
        finally:
            if stream is not None:
                stream.close()
        return {"complete": True, "days": days, "scanned_at": clock,
                "component_count": component_count, "run_count": run_count,
                "runs": runs_preview, "truncated": run_count > PREVIEW_ROWS,
                "pinned_runs": len(pins), "runs_seen": len(names),
                "source_archives": source_archives, "source_victims": source_victims,
                "source_empty_dirs": source_empty_dirs, "plan_sha256": plan_sha256,
                "spool": None if spool_path is None else spool_path.relative_to(root).as_posix()}
    except _RunPassLimited as exc:
        if spool_path is not None:
            try:
                spool_path.unlink()
            except FileNotFoundError:
                pass
        return _incomplete(days, True, str(exc)[:256],
                           progress={"carried": len(journal), "listed": len(names)})
    except (Denied, LimitExceeded, ValueError, TypeError, KeyError, OverflowError, RecursionError) as exc:
        if spool_path is not None:
            try:
                spool_path.unlink()
            except FileNotFoundError:
                pass
        # ``limited`` separates a capacity bound (history larger than one pass)
        # from unsafe, malformed or unreadable state; only the former permits
        # cleanup that needs no reference graph.
        return _incomplete(days, isinstance(exc, LimitExceeded), str(exc)[:256])


def preview(plan):
    """The plan's bounded public summary; components stay in their spool."""
    archives = plan.get("source_archives", [])
    victims = plan.get("source_victims", [])
    empty_dirs = plan.get("source_empty_dirs", [])
    visible = {k: v for k, v in plan.items()
               if k not in {"source_archives", "source_victims", "source_empty_dirs", "spool"}}
    return {**visible, "source_archive_count": len(archives),
            "source_archive_sha256": digest(canonical(archives)),
            "source_victim_count": len(victims),
            "source_victim_sha256": digest(canonical(victims)),
            "source_empty_count": len(empty_dirs),
            "source_empty_sha256": digest(canonical(empty_dirs))}



def _source_tree(project, scan, receipts, identity, record_limit, *, portable=False):
    from .web import DECODED_REPRESENTATION

    record = _source_record(project, scan, receipts, identity, record_limit, portable=portable)
    metadata = record["body"]
    raw = scan.raw(receipts / identity / "payload" / "body",
                   min(project.config.web["max_bytes"], MAX_BYTES))
    if (len(raw) != metadata["byte_length"] or digest(raw) != metadata["sha256"]):
        raise Denied("Retained source body does not match its receipt")
    if "decoded" in record:
        decoded_meta = record["decoded"]
        decoded = scan.raw(receipts / identity / "decoded", MAX_BYTES)
        if (decoded_meta["representation"] != DECODED_REPRESENTATION
                or len(decoded) != decoded_meta["byte_length"]
                or digest(decoded) != decoded_meta["sha256"]):
            raise Denied("Retained decoded source does not match its receipt")
    return record


def _remove_readonly_file(function, name, exc_info):
    error = exc_info[1]
    path = Path(name)
    if (os.name != "nt" or not isinstance(error, PermissionError)
            or function not in (os.unlink, os.remove)):
        raise error
    try:
        info = path.lstat()
    except OSError:
        raise error
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or getattr(info, "st_file_attributes", 0) & 0x400):
        raise error
    # Retained response bodies are deliberately read-only; Windows requires
    # clearing that attribute before unlinking. The caller preflights the full
    # receipt tree, and this callback changes only a regular, contained leaf.
    os.chmod(path, stat.S_IREAD | stat.S_IWRITE)
    function(name)


def _remove_source_tree(project, path, scan):
    if not _source_receipt_present(project.root, path):
        return
    scan.preflight(path, file_limit=None)
    shutil.rmtree(path, onerror=_remove_readonly_file)
    sync_dir(path.parent)


def _ensure_source_parent(project, path):
    root = project.root
    current = root
    relative = path.relative_to(root)
    for part in relative.parts:
        current = current / part
        try:
            current.mkdir(mode=0o700)
        except FileExistsError:
            pass
        if not _directory(current):
            raise Denied("Unsafe source archive directory")


def archive_sources(project, plan):
    """Move only live cited receipts out of runs that are being retired."""
    from .source_refs import parse_source_ref

    limit = min(6 * project.config.web["max_bytes"] + 4 * 1024 * 1024, MAX_BYTES)
    from .web import portable_source_scope
    portable = portable_source_scope(project.root)
    for address in plan.get("source_archives", ()):
        run, identity = parse_source_ref(address)
        local = project.root / "runs" / run / "sources"
        archive = project.root / "source-receipts" / run / "sources"
        source_dir, archive_dir = local / identity, archive / identity
        if _source_receipt_present(project.root, archive_dir):
            raise Denied("Source receipt moved after retention planning")
        if not _source_receipt_present(project.root, source_dir):
            raise Denied("Source receipt disappeared before archival")
        # One receipt is one step; its own limits bound it whatever the
        # archive holds in total.
        _source_record(project, Scan(project.root), local, identity, limit, portable=portable)
        _ensure_source_parent(project, archive)
        source_dir.rename(archive_dir)
        sync_dir(local)
        sync_dir(archive)


def remove_source_victims(project, plan):
    """Delete archived receipts after their final typed live reference ends."""
    from .source_refs import parse_source_ref

    for address in plan.get("source_victims", ()):
        run, identity = parse_source_ref(address)
        path = project.root / "source-receipts" / run / "sources" / identity
        # One receipt is one step, preflighted under its own budget.
        _remove_source_tree(project, path, Scan(project.root))
        sources, run_dir = path.parent, path.parent.parent
        for directory in (sources, run_dir, run_dir.parent):
            try:
                directory.rmdir()
            except OSError:
                break
            sync_dir(directory.parent)
    root = project.root / "source-receipts"
    for run in plan.get("source_empty_dirs", ()):
        run_dir = root / run
        if not _source_receipt_present(project.root, run_dir):
            continue
        sources = run_dir / "sources"
        if _source_receipt_present(project.root, sources):
            if any(True for _ in Scan(project.root).each(sources)):
                continue
            sources.rmdir()
            sync_dir(run_dir)
        try:
            run_dir.rmdir()
        except OSError:
            raise Denied("Source archive directory changed during cleanup") from None
        sync_dir(root)
    try:
        root.rmdir()
    except FileNotFoundError:
        pass
    except OSError:
        pass
    else:
        sync_dir(root.parent)


def quarantines(project):
    """Validate all leftovers before recovery or deletion; never valid runs."""
    scan = Scan(project.root)
    directory = project.root / "maintenance" / "run-quarantine"
    # safe_read checks parents; children must check the maintenance parent too.
    if directory.parent.exists() and not _directory(directory.parent):
        raise Denied("Unsafe maintenance directory")
    if directory.parent.is_symlink():
        raise Denied("Unsafe maintenance directory")
    result = []
    for path in scan.children(directory):
        if re.fullmatch(r"(?:staging|retired)-[0-9a-f]{32}", path.name) is None:
            raise Denied("Unknown run quarantine entry")
        if not _directory(path):
            raise Denied("Unsafe run quarantine")
        # Validate the entire remaining payload before any rollback/deletion,
        # including empty staging and partially removed committed components.
        scan.preflight(path, file_limit=None)
        manifest_path = path / "manifest.json"
        manifest = scan.optional(manifest_path)
        if manifest is None:
            completion = scan.optional(directory.parent / (path.name + ".json"))
            if path.name.startswith("retired-") and completion:
                manifest = completion.get("intent")
            elif path.name.startswith("staging-") and completion and completion.get("intent"):
                manifest = completion["intent"]
            elif path.name.startswith("staging-"):
                children = scan.children(path)
                if any(p.name != "runs" for p in children) or scan.children(path / "runs"):
                    raise Denied("Missing run quarantine manifest")
                result.append((path, []))
                continue
            else:
                raise Denied("Missing run quarantine manifest")
        if not isinstance(manifest, dict):
            raise Denied("Malformed run quarantine manifest")
        runs = manifest.get("runs")
        if (manifest.get("version") != 1 or not isinstance(runs, list) or not runs
                or any(not isinstance(r, str) for r in runs)
                or len(runs) != len(set(runs))):
            raise Denied("Malformed run quarantine manifest")
        if (type(manifest.get("days")) is not int or not 1 <= manifest["days"] <= 3650
                or type(manifest.get("scanned_at")) not in (int, float)
                or not 0 <= manifest["scanned_at"] <= time.time()
                or not isinstance(manifest.get("plan_sha256"), str)
                or not DIGEST.fullmatch(manifest["plan_sha256"])):
            raise Denied("Malformed run quarantine intent")
        for run in runs:
            _run(run)
        for child in scan.children(path):
            if child.name not in ("manifest.json", "runs"):
                raise Denied("Unknown run quarantine member")
        for child in scan.children(path / "runs"):
            if child.name not in runs or not _directory(child):
                raise Denied("Unsafe quarantined run")
        result.append((path, runs))
    return result


def recover_staging(project, leftovers):
    """Rollback uncommitted staging; never delete a possibly live run."""
    if any(p.name.startswith("staging-") and r for p, r in leftovers) and not _directory(project.root / "runs"):
        raise Denied("Unsafe run recovery destination")
    for path, runs in leftovers:
        if not path.name.startswith("staging-"):
            continue
        for run in runs:
            source = path / "runs" / run
            target = project.root / "runs" / run
            if source.exists() and (target.exists() or target.is_symlink()):
                raise Denied("Run quarantine recovery collision")
            if not source.exists() and not target.is_dir():
                raise Denied("Missing run during quarantine recovery")
        for run in runs:
            source = path / "runs" / run
            if source.exists():
                source.rename(project.root / "runs" / run)
                sync_dir(project.root / "runs")
                sync_dir(path / "runs")
        if (path / "manifest.json").exists():
            write_json(path.parent.parent / (path.name + ".json"),
                       {"restored_at": time.time(), "intent": Scan(project.root).record(path / "manifest.json")})
        # Leave even empty staging/intent in place until the new reference
        # scan succeeds. An incomplete scan must not delete anything.



def _spooled_components(path):
    """Read planned components one bounded record at a time from their spool."""
    with open(path, "rb") as stream:
        for line in stream:
            try:
                row = loads_finite(line)
            except ValueError as exc:
                raise Denied("Invalid run-retention plan record") from exc
            if not isinstance(row, dict) or row.get("kind") not in ("component", "plan"):
                raise Denied("Invalid run-retention plan record")
            if row["kind"] == "plan":
                continue
            runs = row.get("runs")
            if (not isinstance(runs, list) or not runs
                    or any(not isinstance(run, str) for run in runs)
                    or len(runs) != len(set(runs))):
                raise Denied("Invalid run-retention plan record")
            for run in runs:
                if (not run or run in (".", "..") or "/" in run or "\\" in run):
                    raise Denied("Invalid run-retention plan record")
            yield runs


def _complete_retired(root, base, path):
    """Finish one committed quarantine deletion, keeping its completion record."""
    payload = path / "runs"
    if payload.exists():
        shutil.rmtree(payload)  # never suppress a partial failure
    # Keep an independent permanent completion record before removing intent.
    manifest = Scan(root).optional(path / "manifest.json")
    if manifest is not None:
        write_json(base.parent / (path.name + ".json"),
                   {"completed_at": time.time(), "intent": manifest})
    (path / "manifest.json").unlink(missing_ok=True)
    path.rmdir()
    sync_dir(base)


def retire(project, plan, leftovers, journal=None):
    """Durable intent, staged renames, atomic component commit, then deletion.

    A crash before commit restores the entire staged component on next apply.
    A crash after commit resumes deletion, including partially removed payloads.
    I/O errors propagate; the intent and quarantine remain as failure evidence.
    Components are consumed from the plan's spool one at a time, so neither
    planning nor retiring holds the whole plan.
    """
    base = project.root / "maintenance" / "run-quarantine"
    base.mkdir(parents=True, exist_ok=True)
    sync_dir(base.parent)
    plan_digest = preview(plan)["plan_sha256"]
    spooled = _spooled_components(project.root / plan["spool"]) if plan.get("spool") else ()
    for component in spooled:
        key = uuid.uuid4().hex
        staging = base / ("staging-" + key)
        (staging / "runs").mkdir(parents=True)
        write_json(staging / "manifest.json", {"version": 1, "runs": component,
                   "days": plan["days"], "scanned_at": plan["scanned_at"],
                   "plan_sha256": plan_digest})
        sync_dir(staging)
        sync_dir(base)
        for run in component:
            (project.root / "runs" / run).rename(staging / "runs" / run)
            sync_dir(project.root / "runs")
            sync_dir(staging / "runs")
        retired = base / ("retired-" + key)
        staging.rename(retired)  # atomic per-component deletion commit
        sync_dir(base)
        if journal is not None:
            journal.forget(component)
    for path, _ in leftovers:
        if path.name.startswith("staging-"):
            if (path / "runs").exists():
                (path / "runs").rmdir()  # recovery must have restored everything
            (path / "manifest.json").unlink(missing_ok=True)
            path.rmdir()
            sync_dir(base)
    # Every commit above happened before any payload deletion, so an
    # interrupted apply resumes from the quarantine directory itself instead
    # of a retiring list held in memory.
    for path in Scan(project.root).each(base):
        if path.name.startswith("retired-"):
            _complete_retired(project.root, base, path)
