"""Bounded, typed live-run references and interruptible run retirement.

Internal to storage.prune; callers hold the project maintenance exclusions.
No prose, provider CI IDs, historical audit run fields or snapshot references
are roots. Unknown run envelopes are retained, never interpreted as completion.
"""
from __future__ import annotations

import datetime as dt
import os
import re
import shutil
import stat
import time
import uuid
from pathlib import Path

from .config import MAX_STORAGE_RUN_ENTRIES, is_outcome_name
from .errors import Denied, LimitExceeded
from .fs import DIGEST, canonical, digest, identifier, loads_finite, safe_read, sync_dir, write_json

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

    def raw(self, path, limit=RECORD_BYTES):
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or getattr(info, "st_file_attributes", 0) & 0x400):
            raise Denied("Unsafe run-reference record")
        raw = safe_read(self.root, path.relative_to(self.root).as_posix(), limit)
        self.bytes += len(raw)
        if self.bytes > MAX_BYTES:
            raise LimitExceeded("Run-reference byte bound exceeded")
        return raw

    def record(self, path, limit=RECORD_BYTES):
        value = loads_finite(self.raw(path, limit))
        if not isinstance(value, dict):
            raise Denied("Malformed run-reference record")
        return value

    def optional(self, path):
        try:
            path.lstat()
        except FileNotFoundError:
            return None
        return self.record(path)

    def preflight(self, directory, depth=0, *, file_limit=RECORD_BYTES):
        """lstat every member before ledger reads or recursive retirement.

        Opaque payloads (file_limit=None) need no parsing or byte budget;
        entries and depth still bound their traversal. Never descend through a link or
        Windows reparse point, including ones hidden under otherwise safe dirs.
        """
        if depth > MAX_DEPTH:
            raise LimitExceeded("Run-reference subtree depth bound exceeded")
        for path in self.children(directory):
            info = path.lstat()
            if getattr(info, "st_file_attributes", 0) & 0x400:
                raise Denied("Unsafe run-reference subtree entry")
            if stat.S_ISDIR(info.st_mode):
                self.preflight(path, depth + 1, file_limit=file_limit)
            elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                if file_limit is not None:
                    self.bytes += info.st_size
                    if self.bytes > MAX_BYTES or info.st_size > file_limit:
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
        envelopes = {name: record for name, record in records.items() if record is not None}
        if len(envelopes) > 1:
            # Runtime may record an error then rewrite its result by merging
            # that same error. No other pair of terminal envelopes is emitted
            # by a consistent successful or interrupted lifecycle.
            if set(envelopes) != {"result.json", "error.json"} or "parent_run" in started:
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
            status = record.get("status")
            if name == "error.json" or (name == "result.json" and status in ("interrupted", "bounded")):
                if status not in ("interrupted", "bounded") or not isinstance(record.get("error"), str):
                    return False
            elif name in ("consultation.json", "delegation.json"):
                if (status != "completed" or record.get("parent_run") != started.get("parent_run")
                        or not isinstance(record.get("answer"), str)
                        or not isinstance(record.get("snapshot"), str)
                        or not DIGEST.fullmatch(record["snapshot"])):
                    return False
                _run(record.get("parent_run"))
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
    refs = set()
    scanned = addresses = 0
    queue_entry_budget = iter(range(MAX_ENTRIES))

    def add(values):
        nonlocal addresses
        for value in values:
            addresses += 1
            if addresses > MAX_ENTRIES:
                raise LimitExceeded("Source reference address bound exceeded")
            refs.add(value)

    for declaration in project.config.queues.values():
        if not any(field.type == "source_ref" or
                   field.type == "list" and field.item is not None and field.item.type == "source_ref"
                   for field in declaration.fields.values()):
            continue
        for body in project.kernel_queues.current_bodies(declaration, names=queue_entry_budget):
            scanned += 1
            if scanned > MAX_ENTRIES:
                raise LimitExceeded("Source reference owner scan bound exceeded")
            add(declaration.source_references(body))
    for head in project.work_items.validated_live_heads(limit=MAX_ENTRIES):
        scanned += 1
        if scanned > MAX_ENTRIES:
            raise LimitExceeded("Source reference owner scan bound exceeded")
        add(head.get("source_refs", ()))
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
    root = project.root / "source-receipts"
    victims, empty_runs = [], []
    for run_dir in scan.children(root):
        if not RUN_ID.fullmatch(run_dir.name) or not _directory(run_dir):
            raise Denied("Unexpected source-receipt archive entry")
        members = scan.children(run_dir)
        if any(path.name != "sources" for path in members):
            raise Denied("Unexpected source-receipt archive member")
        if not members:
            empty_runs.append(run_dir.name)
            continue
        receipts = scan.children(run_dir / "sources")
        if not receipts:
            empty_runs.append(run_dir.name)
            continue
        for receipt_dir in receipts:
            if not DIGEST.fullmatch(receipt_dir.name) or not _directory(receipt_dir):
                raise Denied("Unexpected archived source receipt")
            address = f"{run_dir.name}:{receipt_dir.name}"
            if address not in live_refs:
                scan.preflight(receipt_dir, file_limit=None)
                victims.append(address)
                if len(victims) > MAX_ENTRIES:
                    raise LimitExceeded("Source archive scan bound exceeded")
    return sorted(victims), sorted(empty_runs)


def plan(project, *, settlement_pins=None, scan=None):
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
            settlement_pins, _, _ = delivery_settlement.inventory(root, scan)
        except (Denied, LimitExceeded, OSError, ValueError, TypeError) as exc:
            return {"complete": False, "days": days, "components": [],
                    "limited": isinstance(exc, LimitExceeded), "reason": str(exc)[:256]}
    try:
        from .source_refs import parse_source_ref
        from .web import portable_source_scope
        portable = portable_source_scope(root)
        source_refs = _live_source_refs(project)
        source_record_limit = min(6 * project.config.web["max_bytes"] + 4 * 1024 * 1024, MAX_BYTES)
        local_source_refs = {}
        for source_ref in sorted(source_refs):
            run, identity = parse_source_ref(source_ref)
            if not _validate_source_ref(project, scan, run, identity, source_record_limit,
                                        portable=portable):
                local_source_refs[source_ref] = (run, identity)
        source_archives = []
        source_victims, source_empty_dirs = _source_archive_inventory(project, scan, source_refs)
        if not days:
            facts = {"components": [], "source_archives": source_archives,
                     "source_victims": source_victims, "source_empty_dirs": source_empty_dirs}
            if len(canonical(facts)) > MAX_BYTES:
                raise LimitExceeded("Run-retention plan exceeds byte bound")
            return {"complete": True, "days": days, "scanned_at": clock,
                    "components": [], "pinned_runs": 0, "runs_seen": 0,
                    "source_archives": facts["source_archives"], "source_victims": source_victims,
                    "source_empty_dirs": source_empty_dirs,
                    "plan_sha256": digest(canonical(facts))}
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
            OverflowError, RecursionError) as exc:
        # ``limited`` separates a capacity bound (history larger than one pass)
        # from unsafe, malformed or unreadable state; only the former permits
        # cleanup that needs no reference graph.
        return {"complete": False, "days": days, "components": [],
                "limited": isinstance(exc, LimitExceeded), "reason": str(exc)[:256]}
    graph, eligible, pins = {}, set(), set()

    def existing(value):
        run = _run(value)
        if run not in graph:
            raise Denied("Missing referenced run member")
        return run

    def pin(value):
        pins.add(existing(value))
        if len(pins) > MAX_ENTRIES:
            raise LimitExceeded("Run-reference pin bound exceeded")

    def edge(a, b):
        b = existing(b)
        graph[a].add(b)
        graph[b].add(a)

    try:
        # Physical-run policy is independent of usage reports and the aggregate
        # entry/byte safety budgets for nested evidence and permanent ledgers.
        directories = scan.children(root / "runs", limit=project.config.limits.run_retention_scan_runs)
        for directory in directories:
            if not _directory(directory):
                raise Denied("Unsafe run directory")
            graph[directory.name] = set()
        for directory in directories:
            run = directory.name
            started = scan.optional(directory / "started.json")
            records = {name: scan.optional(directory / name) for name in
                       ("result.json", "error.json", "consultation.json", "delegation.json")}
            for record in (started, *records.values()):
                if record and "parent_run" in record:
                    edge(run, record["parent_run"])
            for name in ("consultations", "delegations"):
                for path in scan.children(directory / name):
                    record = scan.record(path)
                    if name == "delegations":
                        edge(run, record.get("run"))
                    else:
                        answers = record.get("answers")
                        if not isinstance(answers, list):
                            raise Denied("Malformed consultation links")
                        for answer in answers:
                            if not isinstance(answer, dict):
                                raise Denied("Malformed consultation link")
                            edge(run, answer.get("run"))
            if days and _terminal(run, started, records, clock):
                if clock - _stamp(started["started_at"]) > days * 86400:
                    eligible.add(run)

        # A current typed review owns its immutable run receipt. Replacing the
        # observer cursor releases it; historical snapshot.run is still audit
        # metadata rather than a general run-retention root.
        from .reviews import check as check_review
        for path in scan.children(root / "observed"):
            cursor = scan.record(path)
            if "review" in cursor:
                pin(check_review(cursor["review"])["run"])

        for run in settlement_pins:
            pin(run)

        # Pending scheduler continuations own both their source evidence and
        # any already-created successor. The reserved ID can precede its run
        # directory; source evidence, by contrast, must exist. Pointer metadata
        # is bounded and validated by its single owner.
        from .continuations import entries as continuation_entries, pointer_at
        for intent in continuation_entries(pointer_at(root)):
            pin(intent["source_run"])
            if intent["successor"] in graph:
                pin(intent["successor"])

        from . import safe_point
        fence = safe_point.read(project.snapshots)
        if fence is not None:
            pin(fence["source_run"])
            pin(fence["run"])

        for path in scan.children(root / "active"):
            pin(scan.record(path).get("run"))
        for path in scan.children(root / "selection"):
            # Other classification caches contain no live run pointer.
            if path.name.endswith("-wait.json"):
                record = scan.record(path)
                if (record.get("version") == 1 and isinstance(record.get("fingerprint"), str)
                        and DIGEST.fullmatch(record["fingerprint"])):
                    run = record.get("run")
                    if run == "":  # documented invalidation sentinel
                        continue
                    existing(run)
                    saved = scan.optional(root / "runs" / run / "result.json")
                    selection = scan.optional(root / "runs" / run / "selection.json")
                    if saved and saved.get("run") == run and saved.get("status") == "waiting" and selection is not None:
                        pin(run)
                else:
                    raise Denied("Malformed selection wait")



        components = []
        unseen = set(graph)
        for first in sorted(graph):
            if first not in unseen:
                continue
            component, pending = set(), [first]
            unseen.remove(first)
            while pending:
                run = pending.pop()
                component.add(run)
                for linked in graph[run] & unseen:
                    unseen.remove(linked)
                    pending.append(linked)
            if component <= eligible and not component & pins:
                components.append(sorted(component))
        components.sort()
        retiring = {run for component in components for run in component}
        source_archives = sorted(address for address, (run, identity) in local_source_refs.items()
                                 if run in retiring)
        # Validate raw bodies only when their run is actually leaving the
        # retained-run tree. Young, pinned and disabled-retention runs keep
        # the local receipt and need no relocation work.
        for address in source_archives:
            run, identity = parse_source_ref(address)
            _source_tree(project, scan, root / "runs" / run / "sources", identity,
                         source_record_limit, portable=portable)
        # Check the entire payload, not only the lifecycle/link JSON that made
        # it eligible. A bounded incomplete preflight refuses the whole apply.
        for component in components:
            for run in component:
                scan.preflight(root / "runs" / run, file_limit=None)
        if any(len(canonical(component)) + 1024 > RECORD_BYTES for component in components):
            raise LimitExceeded("Run component exceeds quarantine manifest bound")
        facts = {"components": components, "source_archives": sorted(source_archives),
                 "source_victims": source_victims, "source_empty_dirs": source_empty_dirs}
        if len(canonical(facts)) > MAX_BYTES:
            raise LimitExceeded("Run-retention plan exceeds byte bound")
        return {"complete": True, "days": days, "scanned_at": clock,
                "components": components, "pinned_runs": len(pins), "runs_seen": len(graph),
                "source_archives": facts["source_archives"], "source_victims": source_victims,
                "source_empty_dirs": source_empty_dirs,
                "plan_sha256": digest(canonical(facts))}
    except (Denied, LimitExceeded, ValueError, TypeError, KeyError, OverflowError, RecursionError) as exc:
        # ``limited`` separates a capacity bound (history larger than one pass)
        # from unsafe, malformed or unreadable state; only the former permits
        # cleanup that needs no reference graph.
        return {"complete": False, "days": days, "components": [],
                "limited": isinstance(exc, LimitExceeded), "reason": str(exc)[:256]}


def preview(plan):
    components = plan["components"]
    runs = [run for component in components for run in component]
    archives = plan.get("source_archives", [])
    victims = plan.get("source_victims", [])
    empty_dirs = plan.get("source_empty_dirs", [])
    visible = {k: v for k, v in plan.items()
               if k not in {"components", "source_archives", "source_victims", "source_empty_dirs"}}
    return {**visible, "component_count": len(components), "run_count": len(runs),
            "runs": runs[:PREVIEW_ROWS], "truncated": len(runs) > PREVIEW_ROWS,
            "source_archive_count": len(archives),
            "source_archive_sha256": digest(canonical(archives)),
            "source_victim_count": len(victims),
            "source_victim_sha256": digest(canonical(victims)),
            "source_empty_count": len(empty_dirs),
            "source_empty_sha256": digest(canonical(empty_dirs)),
            "plan_sha256": plan.get("plan_sha256", digest(canonical(components)))}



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


def archive_sources(project, plan, scan=None):
    """Move only live cited receipts out of runs that are being retired."""
    from .source_refs import parse_source_ref

    scan = scan if scan is not None else Scan(project.root)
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
        _source_record(project, scan, local, identity, limit, portable=portable)
        _ensure_source_parent(project, archive)
        source_dir.rename(archive_dir)
        sync_dir(local)
        sync_dir(archive)


def remove_source_victims(project, plan, scan=None):
    """Delete archived receipts after their final typed live reference ends."""
    from .source_refs import parse_source_ref

    scan = scan if scan is not None else Scan(project.root)
    for address in plan.get("source_victims", ()):
        run, identity = parse_source_ref(address)
        path = project.root / "source-receipts" / run / "sources" / identity
        _remove_source_tree(project, path, scan)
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
            if scan.children(sources):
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



def retire(project, plan, leftovers):
    """Durable intent, staged renames, atomic component commit, then deletion.

    A crash before commit restores the entire staged component on next apply.
    A crash after commit resumes deletion, including partially removed payloads.
    I/O errors propagate; the intent and quarantine remain as failure evidence.
    """
    base = project.root / "maintenance" / "run-quarantine"
    base.mkdir(parents=True, exist_ok=True)
    sync_dir(base.parent)
    plan_digest = preview(plan)["plan_sha256"]
    for component in plan["components"]:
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
        leftovers.append((retired, component))
    for path, _ in leftovers:
        if path.name.startswith("staging-"):
            if (path / "runs").exists():
                (path / "runs").rmdir()  # recovery must have restored everything
            (path / "manifest.json").unlink(missing_ok=True)
            path.rmdir()
            sync_dir(base)
            continue
        payload = path / "runs"
        if payload.exists():
            shutil.rmtree(payload)  # never suppress a partial failure
        # Keep an independent permanent completion record before removing intent.
        manifest = Scan(project.root).optional(path / "manifest.json")
        if manifest is not None:
            write_json(base.parent / (path.name + ".json"),
                       {"completed_at": time.time(), "intent": manifest})
        (path / "manifest.json").unlink(missing_ok=True)
        path.rmdir()
        sync_dir(base)
