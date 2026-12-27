"""Conservative storage maintenance with explicit policy and nonblocking locks.

Prune expires completed, unreferenced run components and disposable projections.
Permanent ledgers and sessions remain. Backup and manual snapshot/object reclamation
add a pause requirement; prune needs exclusions, not a paused project.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import gzip
import io
import json
import os
import shutil
import stat
import tarfile
import tempfile
import time
import tomllib
import uuid
import zlib
from pathlib import Path

from .delegation_jobs import DelegationJobs
from .admission import check_slot_exclusions, role_exclusions
from .config import DEFAULT_WEB_CACHE_SECONDS, MAX_PROJECT_GOAL_BYTES, MEBIBYTE_BYTES
from .run_records import RUN_RECORDS, isolated_child_start
from .errors import Busy, Denied, LimitExceeded
from .fs import (ATOMIC_WRITE_TEMP_PREFIX, DIGEST, atomic_write,
                 canonical, digest, identifier, lock, mkdir, now, path_present, read_json,
                 rename_exclusive, reuse_owned_locks, safe_read, sync_dir, write_json, relative_parts)
from . import acceptance, lock_diagnostics
from .project import Project, _project_stage, check_project_settings, read_goal, settings_bytes
from .snapshot import open_store

#: Fixed archive-member read chunk; restore(max_bytes, max_members) separately bound totals/work.
RESTORE_CHUNK_BYTES = 1048576
#: Default per-restore archive-work budget; --max-members explicitly overrides it.
DEFAULT_RESTORE_MEMBER_COUNT = 100000

#: Host roots; deployment records and backup.json are separate bounded files.
MEMBERS = (
    "source-scope.json", "project.toml", "PROJECT.md", "control.json", "current.json", "safe-point.json",
    "snapshots", "objects",
    "histories", "queues",
    "shared-records", "shared-record-receipts", "delivery-settlements", "runs", "source-receipts", "sessions",
    "evidence", "artifacts", "health", "role-state", "observed", "maintenance", "spool", "selection",
)


def _role_state_directory_identity(directory: Path):
    try:
        info = directory.lstat()
    except FileNotFoundError:
        return None
    if (not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode)
            or getattr(info, "st_file_attributes", 0) & 0x400):
        raise Denied("Unsafe role research state directory during backup")
    return info.st_dev, info.st_ino, info.st_mode, info.st_mtime_ns


def _role_state_backup_manifest(project_root: Path):
    """Validate current role-state records without retaining all record bytes.

    The bounded raw reads deliberately do not parse JSON: a corrupt record
    must remain unavailable after restore, not disappear as never-written.
    The manifest binds a second bounded read during archive writing.
    """
    directory = project_root / "role-state"
    identity = _role_state_directory_identity(directory)
    if identity is None:
        return False, [], None
    from .role_state import MAX_RECORD_BYTES
    try:
        with os.scandir(directory) as entries:
            names = sorted(entry.name for entry in entries)
    except OSError as exc:
        raise Denied("Cannot safely enumerate role research state during backup") from exc
    records = []
    for name in names:
        if name.endswith(".lock") or name.startswith(".new-"):
            continue
        if not name.endswith(".json"):
            raise Denied("Unexpected role research state entry during backup")
        identifier(name[:-5])
        relative = f"role-state/{name}"
        records.append((relative, digest(safe_read(project_root, relative, MAX_RECORD_BYTES))))
    if _role_state_directory_identity(directory) != identity:
        raise Denied("Role research state changed during backup")
    return True, records, identity


@contextlib.contextmanager
def quiescent(project: Project, *, require_pause: bool = True, snapshot_gc: bool = False,
              snapshot_refs: bool = False, source_refs: bool = False):
    if require_pause and not project.control().get("paused"):
        raise Denied("Pause the project before storage maintenance")
    with contextlib.ExitStack() as stack:
        stack.enter_context(lock(project.root / "locks" / "workspace.lock", blocking=False))
        DelegationJobs.guard(project.root)
        exclusions = role_exclusions(project.root, tuple(project.config.roles))
        if snapshot_gc:
            # Include never-used slots: a runner must not start a capture during GC.
            exclusions = sorted(set(exclusions + check_slot_exclusions(
                project.root, project.config.limits.parallel_checks)))
        for path in exclusions:
            stack.enter_context(lock(path, blocking=False))
        stack.enter_context(lock(project.root / "locks" / "editor-ingest.lock", blocking=False))
        if snapshot_gc or snapshot_refs:
            # Delivery binding takes publication before the record lock.
            stack.enter_context(lock(project.root / "locks" / "publication.lock", blocking=False))
        stack.enter_context(lock(project.root / "locks" / "records.lock", blocking=False))
        if ((snapshot_gc or snapshot_refs) and any(q.snapshot_refs for q in project.config.queues.values())
                or source_refs):
            # Read queue bodies and deployment pins under the same lock as their writers.
            queue_lock = project.root / "locks" / "queues.lock"
            stack.enter_context(lock(queue_lock, blocking=False))
            stack.enter_context(reuse_owned_locks((queue_lock,)))
        yield


def _backup_files(deployment):
    files = deployment.backup_files()
    for name in files:
        if len(relative_parts(name)) != 1 or name in MEMBERS or name == "backup.json":
            raise Denied("Invalid deployment backup file")
    return files


def _add_record(archive, name, contents):
    info = tarfile.TarInfo(name)
    info.size, info.mode = len(contents), 0o600
    archive.addfile(info, io.BytesIO(contents))


def backup(project: Project, destination: Path, *, verify: bool = False) -> dict:
    # Resolve the containing directory, never a dangling final symlink.
    destination = destination.parent.resolve() / destination.name
    root = project.root.resolve()
    if path_present(destination) or destination == root or root in destination.parents:
        raise Denied("Backup must be a new file outside the project tree")
    mkdir(destination.parent)
    if shutil.disk_usage(destination.parent).free < project.config.limits.free_disk_mb * MEBIBYTE_BYTES:
        raise Denied("Free disk space is below the configured reserve")
    # Deliberately exclude project .git/hooks, active sockets/locks, caches and the
    # mutable worktree. A separate sealed snapshot captures uncommitted work.
    with quiescent(project, source_refs=True):
        # Never silently omit pre-conversion records from a queue-only archive.
        project.config.deployment.backup_preflight(project)
        invalid = acceptance.recover_producers(project, include_runs=True)
        if invalid:
            raise Denied('Backup refused: unresolved invalid acceptance producers: ' +
                         json.dumps(acceptance.producer_diagnostics(invalid), sort_keys=True))
        acceptance.audit(project.root, deployment=project.config.deployment)
        role_state_present, role_state_manifest, role_state_identity = _role_state_backup_manifest(project.root)
        # The generic tar filter omits links. Never let that silently erase a
        # protected evidence root or a run named by a settlement record.
        from . import delivery_settlement, storage_runs
        from .web import portable_source_scope
        portable_source_scope(project.root)
        protected_roots = ("runs", "source-receipts", "shared-records", "shared-record-receipts",
                           delivery_settlement.DIRECTORY, "maintenance")
        for name in protected_roots:
            path = project.root / name
            try:
                info = path.lstat()
            except FileNotFoundError:
                continue
            if (not stat.S_ISDIR(info.st_mode)
                    or getattr(info, "st_file_attributes", 0) & 0x400):
                raise Denied("Backup refused: unsafe evidence directory")
        scan = storage_runs.Scan(project.root)
        delivery_settlement.backup_preflight(project.root, scan, deployment=project.config.deployment)
        captured = project.snapshots.capture_files(project.workspace)
        checkpoint = project.snapshots.create(captured, goal=project.goal, state=project.snapshots.get()["state"],
                                              run=None, outcome="wait", summary="Operator backup checkpoint; not published")
        files = _backup_files(project.config.deployment)
        fd, name = tempfile.mkstemp(prefix=".backup-", dir=destination.parent)
        temporary = Path(name)
        try:
            with os.fdopen(fd, "w+b") as raw:
                with lock(project.root / "locks/acceptance.lock"), \
                        tarfile.open(fileobj=raw, mode="w:gz", format=tarfile.PAX_FORMAT) as archive:
                    # Unsafe evidence links may not disappear while their settlement
                    # pins remain. Unrelated links and regenerable output stay omitted.
                    # Run inputs are reproducible; source trees may also contain input/
                    # or controller/ directories, so exclude only those under runs/.
                    def safe(info):
                        parts = Path(info.name).parts
                        if Path(info.name).name == "index.html":
                            return None
                        if len(parts) >= 3 and parts[0] == "runs" and parts[2] in ("input", "controller"):
                            return None
                        protected = (parts and parts[0] in {
                            "source-scope.json", "runs", "source-receipts", "shared-records",
                            "shared-record-receipts", "delivery-settlements", "maintenance"})
                        if protected:
                            source = project.root.joinpath(*parts)
                            try:
                                source_info = source.lstat()
                            except OSError as exc:
                                raise Denied("Backup refused: unsafe evidence member") from exc
                            mode = source_info.st_mode
                            reparse = getattr(source_info, "st_file_attributes", 0) & 0x400
                            if (reparse or not (stat.S_ISREG(mode) or stat.S_ISDIR(mode))
                                    or (stat.S_ISREG(mode) and source_info.st_nlink != 1)
                                    or not (info.isfile() or info.isdir())):
                                raise Denied("Backup refused: unsafe evidence member")
                        elif not (info.isfile() or info.isdir()):
                            return None
                        info.uid = info.gid = 0
                        info.uname = info.gname = ""
                        return info
                    for child in MEMBERS:
                        if child == "role-state":
                            continue
                        path = project.root / child
                        try:
                            path.lstat()
                        except FileNotFoundError:
                            continue
                        archive.add(path, arcname=child, recursive=True, filter=safe)
                    for name, limit in files.items():
                        if path_present(project.root / name):
                            _add_record(archive, name, safe_read(project.root, name, limit))
                    if role_state_present:
                        directory_info = tarfile.TarInfo("role-state/")
                        directory_info.type = tarfile.DIRTYPE
                        directory_info.mode = 0o700
                        directory_info.uid = directory_info.gid = 0
                        directory_info.uname = directory_info.gname = ""
                        archive.addfile(directory_info)
                        from .role_state import MAX_RECORD_BYTES
                        for member_name, expected_digest in role_state_manifest:
                            contents = safe_read(project.root, member_name, MAX_RECORD_BYTES)
                            if digest(contents) != expected_digest:
                                raise Denied("Role research state changed during backup")
                            _add_record(archive, member_name, contents)
                        if _role_state_directory_identity(project.root / "role-state") != role_state_identity:
                            raise Denied("Role research state changed during backup")
                    metadata = json.dumps({"checkpoint": checkpoint["id"],
                                           "project": project.name, "credentials_included": False}).encode()
                    _add_record(archive, "backup.json", metadata)
                raw.flush()
                os.fsync(raw.fileno())
                if verify:
                    member_count = len(archive.members)
                    size = sum(member.size for member in archive.members)
                    del archive  # release the writer's member list before re-reading
                    raw.seek(0)
                    if _read_backup(raw, files, project.config.deployment, size, member_count) != member_count:
                        raise Denied("Backup member count changed during verification")
            try:
                rename_exclusive(temporary, destination)
            except FileExistsError:
                raise Denied("Backup must be a new file outside the project tree") from None
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
        sync_dir(destination.parent)
    result = {"archive": str(destination), "checkpoint": checkpoint["id"],
              "note": "Contains private code and model conversations. Credentials/configuration excluded. Protect this archive."}
    if verify:
        result["members"] = member_count
        result["default_restore_member_limit"] = DEFAULT_RESTORE_MEMBER_COUNT
    return result


#: Default artifact retention for `prune --keep-artifacts` (operator-overridable
#: via CLI; explicit 0 keeps all). The live pointer target is never a candidate.
DEFAULT_KEEP_ARTIFACTS = 30


#: Day length for run-evidence retention age (file mtime vs now).
_DAY_SECONDS = 86400

#: Per-run diagnostics and bounded dispatch measurements eligible for
#: retention (raw names). Compressed ``.gz`` siblings are eligible for the
#: drop stage only. Other run records remain durable.
_EVENT_LOG_RAW = ("diagnostics.txt", "dispatch-attempts.json")


def _event_log_paths(run_dir: Path) -> tuple[list[Path], list[Path]]:
    """Raw and compressed bulky log paths directly under one run dir.

    The ``*-events-truncated.json`` marker rides with its event stream:
    it compresses and drops on the same clocks, so a capped stream never
    leaves an orphaned marker or an unmarked gap.
    """
    raw: list[Path] = []
    compressed: list[Path] = []
    for child in sorted(run_dir.glob("*-events.jsonl")):
        if child.is_file() and not child.is_symlink():
            raw.append(child)
    for child in sorted(run_dir.glob("*-events-truncated.json")):
        if child.is_file() and not child.is_symlink():
            raw.append(child)
    for name in _EVENT_LOG_RAW:
        candidate = run_dir / name
        try:
            if candidate.is_file() and not candidate.is_symlink():
                raw.append(candidate)
        except OSError:
            continue
    for child in sorted(run_dir.glob("*-events.jsonl.gz")):
        if child.is_file() and not child.is_symlink():
            compressed.append(child)
    for child in sorted(run_dir.glob("*-events-truncated.json.gz")):
        if child.is_file() and not child.is_symlink():
            compressed.append(child)
    for name in _EVENT_LOG_RAW:
        candidate = run_dir / f"{name}.gz"
        try:
            if candidate.is_file() and not candidate.is_symlink():
                compressed.append(candidate)
        except OSError:
            continue
    return raw, compressed


def _file_age_days(path: Path) -> float:
    try:
        return (time.time() - path.stat().st_mtime) / _DAY_SECONDS
    except OSError:
        return -1.0


def _gzip_matches_raw(raw: Path, compressed: Path) -> bool:
    """Stream-compare a gzip file with the raw log it claims to replace."""
    if compressed.is_symlink():
        return False
    try:
        info = compressed.stat()
    except OSError:
        return False
    if not stat.S_ISREG(info.st_mode):
        return False
    try:
        with raw.open("rb") as source, compressed.open("rb") as packed:
            with gzip.GzipFile(fileobj=packed, mode="rb") as decoded:
                while True:
                    expected = source.read(RESTORE_CHUNK_BYTES)
                    if not expected:
                        return decoded.read(1) == b""
                    if decoded.read(len(expected)) != expected:
                        return False
    except (EOFError, OSError, zlib.error):
        return False


def _compress_event_log(raw: Path) -> Path:
    """Gzip one raw log without losing evidence to a conflicting sibling.

    The compressed copy is verified against the raw bytes and fsynced before
    the raw file is removed. An existing ``.gz`` is accepted only for the
    exact interrupted state left after publication: remove the raw duplicate;
    any different or corrupt sibling is preserved and refuses the transition.
    """
    target = raw.with_name(raw.name + ".gz")
    if target.is_symlink():
        raise Denied("Refusing a symlink during prune")
    if raw.is_symlink() or not raw.is_file():
        raise Denied("Refusing a non-regular event log during prune")
    if path_present(target):
        if not _gzip_matches_raw(raw, target):
            raise Denied("Compressed event log already exists")
        raw.unlink()
        sync_dir(raw.parent)
        return target
    try:
        mtime = raw.stat().st_mtime
    except OSError as exc:
        raise Denied(f"Cannot read event log: {exc}") from exc
    stale = False
    prefix = raw.name + ".tmp-"
    with os.scandir(raw.parent) as entries:
        for entry in entries:
            if not entry.name.startswith(prefix) or not entry.name.endswith(".gz"):
                continue
            temporary = Path(entry.path)
            if temporary.is_symlink() or not temporary.is_file():
                raise Denied("Refusing a symlink during prune")
            temporary.unlink()
            stale = True
    if stale:
        sync_dir(raw.parent)
    fd, temporary_name = tempfile.mkstemp(prefix=prefix, suffix=".gz", dir=raw.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as destination:
            with gzip.GzipFile(filename="", mode="wb", fileobj=destination,
                               mtime=int(mtime)) as output:
                with raw.open("rb") as source:
                    shutil.copyfileobj(source, output, length=RESTORE_CHUNK_BYTES)
            destination.flush()
            os.fsync(destination.fileno())
        if not _gzip_matches_raw(raw, temporary):
            raise Denied("Compressed event log does not match its raw log")
        os.utime(temporary, (mtime, mtime))
        sync_dir(raw.parent)
        try:
            rename_exclusive(temporary, target)
        except FileExistsError as exc:
            raise Denied("Compressed event log already exists") from exc
        sync_dir(raw.parent)
        raw.unlink()
        sync_dir(raw.parent)
    finally:
        with contextlib.suppress(OSError):
            temporary.unlink(missing_ok=True)
    return target

def _web_cache_seconds(project: Project) -> int:
    """Operator-selected web-cache reuse TTL ([web] cache_seconds)."""
    web = getattr(project.config, "web", None)
    seconds = (web.get("cache_seconds", DEFAULT_WEB_CACHE_SECONDS)
               if isinstance(web, dict) else DEFAULT_WEB_CACHE_SECONDS)
    try:
        seconds = int(seconds)
    except (TypeError, ValueError) as exc:
        raise Denied(f"Invalid web-cache retention: {exc}") from exc
    if seconds < 1:
        raise Denied("Web-cache retention must be positive")
    return seconds


def _web_cache_candidates(project: Project) -> tuple[list[Path], dict]:
    """Expired global web-cache entries under the invoking config TTL.

    Expiry is ``retrieved_epoch`` age versus ``[web] cache_seconds``; entries
    without a usable epoch (corrupt, unreadable, or valid JSON without one)
    fall back to file mtime so poison entries still converge.
    Symlinks are skipped, never candidates. The cache is
    shared across projects under ``data_dir``; the invoking project's TTL
    decides expiry and removal is best-effort (a concurrent fetch recreates
    the entry, so apply is safe to retry).
    """
    seconds = _web_cache_seconds(project)
    base = project.config.data
    cache_dir = base / "web-cache"
    candidates: list[Path] = []
    entries = 0
    total_bytes = 0
    skipped = 0
    expired_bytes = 0
    try:
        children = sorted(cache_dir.glob("*.json")) if cache_dir.is_dir() else []
    except OSError:
        children = []
    for child in children:
        try:
            if child.is_symlink() or not child.is_file() or not DIGEST.fullmatch(child.stem):
                skipped += 1
                continue
            try:
                size = child.stat().st_size
            except OSError:
                skipped += 1
                continue
            entries += 1
            total_bytes += size
            record = _audit_json(child)
            epoch = None
            if isinstance(record, dict):
                raw = record.get("retrieved_epoch")
                if type(raw) in (int, float) and raw == raw and raw not in (float("inf"), float("-inf")) and raw >= 0:
                    epoch = float(raw)
            if epoch is None:
                try:
                    mtime = float(child.stat().st_mtime)
                except (OSError, ValueError):
                    skipped += 1
                    continue
                if (time.time() - mtime) >= seconds:
                    candidates.append(child)
                    expired_bytes += size
                continue
            if (time.time() - epoch) >= seconds:
                candidates.append(child)
                expired_bytes += size
        except OSError:
            skipped += 1
    candidates.sort()
    accounting = {
        "entries": entries,
        "bytes": total_bytes,
        "expired": len(candidates),
        "expired_bytes": expired_bytes,
        "expired_sample": sorted(f"web-cache/{p.name}" for p in candidates)[:_AUDIT_SAMPLE],
        "expired_truncated": len(candidates) > _AUDIT_SAMPLE,
        "skipped": skipped,
        "cache_seconds": seconds,
    }
    return candidates, accounting


def _session_accounting(project: Project) -> dict:
    """Capacity accounting for durable persistent-session evidence.

    Sessions are never reclamation candidates: content-bound session keys
    (``sessions/<role>/<key>/``) stay for audit after rotation or policy
    changes. Only exact counts/bytes are reported; symlinks are never
    followed. The depth-first walk retains one open ``os.scandir`` iterator
    per ancestor (O(tree depth) state, no visit limit or truncation): every
    accessible regular file and its size is counted, ``session.json`` files also count
    as records, per-entry faults and symlinks count as skipped, and a
    missing sessions root reports all zeros.
    """
    root = project.root / "sessions"
    records = 0
    files = 0
    total_bytes = 0
    skipped = 0
    try:
        if root.is_symlink():
            return {"records": 0, "files": 0, "bytes": 0, "skipped": 1}
    except OSError:
        return {"records": 0, "files": 0, "bytes": 0, "skipped": 1}
    try:
        if not root.is_dir():
            return {"records": 0, "files": 0, "bytes": 0, "skipped": 0}
    except OSError:
        return {"records": 0, "files": 0, "bytes": 0, "skipped": 1}
    iterators = []
    try:
        try:
            iterators.append(os.scandir(root))
        except OSError:
            skipped += 1
        while iterators:
            try:
                entry = next(iterators[-1])
            except StopIteration:
                iterators.pop().close()
                continue
            except OSError:
                skipped += 1
                iterators.pop().close()
                continue
            try:
                if entry.is_symlink():
                    skipped += 1
                    continue
                if entry.is_dir(follow_symlinks=False):
                    # Descend before advancing the parent: never retain siblings.
                    iterators.append(os.scandir(entry.path))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    continue
                total_bytes += entry.stat(follow_symlinks=False).st_size
            except OSError:
                skipped += 1
                continue
            files += 1
            if entry.name == "session.json":
                records += 1
    finally:
        # Also release ancestors on unexpected exceptions. ExitStack attempts
        # every close even if another close fails; callbacks exist only here.
        with contextlib.ExitStack() as cleanup:
            for iterator in iterators:
                cleanup.callback(iterator.close)
    return {"records": records, "files": files, "bytes": total_bytes, "skipped": skipped}


def prune(project: Project, *, apply: bool = False, keep_artifacts: int = DEFAULT_KEEP_ARTIFACTS) -> dict:
    """Preview/apply run retention and existing projection cleanup.

    ``run_retention_days`` (default 31; 0 disables; 0–3650) expires only
    complete, terminal, unreferenced connected components. Lifecycle age is
    validated started_at versus now, never mtime. Typed references, bounds and
    interruption recovery live in storage_runs and docs/configuration.md.
    Existing log clocks use mtime (gzip preserves it); artifact count and web
    TTL policies are unchanged. Snapshots, objects, permanent ledgers and
    sessions are not candidates.

    Every invocation recomputes under workspace, sorted role, editor-ingest,
    record exclusions, nonblocking and without pause. Apply refuses run removal on an
    incomplete reference scan while still performing cleanup that needs no
    reference graph (event logs, web cache); dry-run changes no evidence.
    Apply records full bounded intent and completion audits; response lists
    are previews (100 names, 256 serialized bytes each, counts/digests). I/O errors
    propagate, leaving recoverable quarantine intent, never false success.
    """
    if keep_artifacts < 0:
        raise Denied("Artifact retention must not be negative")
    limits = getattr(project.config, "limits", None)
    compress_days = getattr(limits, "event_log_compress_days", 7)
    retention_days = getattr(limits, "event_log_retention_days", 31)
    try:
        compress_days = int(compress_days)
        retention_days = int(retention_days)
    except (TypeError, ValueError) as exc:
        raise Denied(f"Invalid event-log retention: {exc}") from exc
    if compress_days < 0 or retention_days < 0:
        raise Denied("Event-log retention must not be negative")
    candidates = []
    victims: list[Path] = []
    to_compress: list[Path] = []
    to_drop: list[Path] = []
    cache_seconds = _web_cache_seconds(project)
    from . import storage_runs
    with quiescent(project, require_pause=False, source_refs=True):
        from . import delivery_settlement
        run_scan = storage_runs.Scan(project.root)
        settlement_pins, settled_deliveries, settlement_temps = delivery_settlement.inventory(
            project.root, storage_runs.Scan(project.root), deployment=project.config.deployment)
        leftovers = storage_runs.quarantines(project)
        if any(set(runs) & settlement_pins for path, runs in leftovers
               if path.name.startswith("retired-")):
            raise Denied("Unresolved delivery settlement references committed run quarantine")
        if apply:
            storage_runs.recover_staging(project, leftovers)
            leftovers = storage_runs.quarantines(project)
        run_journal = storage_runs.Journal(project) if apply else None
        run_plan = storage_runs.plan(project, settlement_pins=settlement_pins, scan=run_scan,
                                    journal=run_journal)
        run_preview = storage_runs.preview(run_plan)
        run_preview["quarantine_count"] = len(leftovers)
        run_preview["quarantines"] = [p.name for p, _ in leftovers[:storage_runs.PREVIEW_ROWS]]
        run_preview["quarantines_truncated"] = len(leftovers) > storage_runs.PREVIEW_ROWS
        run_preview["restored_component_count"] = sum(p.name.startswith("staging-") for p, _ in leftovers) if apply else 0
        if not apply and any(p.name.startswith("staging-") for p, _ in leftovers):
            run_preview["complete"] = False
            run_preview["reason"] = "Uncommitted quarantine; next apply restores it before rescanning"
        # A capacity-bound scan (history larger than one pass) refuses run
        # removal but not cleanup that needs no reference graph: event logs are
        # disposable projections, so the scan's own bounds must never freeze
        # their retention permanently. Unsafe, malformed or unreadable state
        # still refuses the whole apply.
        limited = apply and not run_plan["complete"] and bool(run_plan.get("limited"))
        if apply and not run_plan["complete"] and not limited:
            raise Denied("Incomplete run-reference scan; prune refused: " + run_plan.get("reason", ""))
        # Retire first: completed components leave the run tree, so the
        # projection cleanup below walks only what remains and never needs the
        # whole retiring set in memory.
        if apply:
            delivery_settlement.recover(project, settled_deliveries, settlement_temps)
            try:
                if run_plan["complete"]:
                    storage_runs.archive_sources(project, run_plan)
                    storage_runs.retire(project, run_plan, leftovers, journal=run_journal)
                    storage_runs.remove_source_victims(project, run_plan)
            finally:
                # One apply consumes its spool; the per-component quarantine
                # manifests are the durable intent, so nothing keeps it. An
                # incomplete pass retires nothing, so its spool is unreferenced
                # too.
                if run_plan.get("spool"):
                    (project.root / run_plan["spool"]).unlink(missing_ok=True)
        for run_dir in sorted((project.root / "runs").glob("*")):
            if not run_dir.is_dir() or run_dir.is_symlink():
                continue
            if run_dir.name in settlement_pins:
                continue
            if (not limited and (run_dir / "input").is_dir()
                    and (any((run_dir / name).exists() for name in RUN_RECORDS)
                         or isolated_child_start(run_dir))):
                candidates.append(run_dir / "input")
            raw, compressed = _event_log_paths(run_dir)
            for path in raw:
                if path.is_symlink():
                    raise Denied("Refusing a symlink during prune")
                age = _file_age_days(path)
                if age < 0:
                    continue
                if retention_days and age >= retention_days:
                    to_drop.append(path)
                elif compress_days and age >= compress_days:
                    to_compress.append(path)
            for path in compressed:
                if path.is_symlink():
                    raise Denied("Refusing a symlink during prune")
                age = _file_age_days(path)
                if age < 0:
                    continue
                if retention_days and age >= retention_days:
                    to_drop.append(path)
        # A path selected for the drop stage is never also compressed.
        drop_set = {str(path) for path in to_drop}
        to_compress = [path for path in to_compress if str(path) not in drop_set]
        to_compress.sort()
        to_drop.sort()
        if keep_artifacts:
            victims = artifact_candidates(project, keep_artifacts)
        web_victims, _web_accounting = _web_cache_candidates(project)
        data_base = project.config.data
        removed = {"reproducible_inputs": [p.relative_to(project.root).as_posix() for p in candidates],
                   "artifacts": [p.relative_to(project.root).as_posix() for p in victims],
                   "event_logs_compressed": [p.relative_to(project.root).as_posix() for p in to_compress],
                   "event_logs_removed": [p.relative_to(project.root).as_posix() for p in to_drop],
                   "web_cache": [p.relative_to(data_base).as_posix() for p in web_victims]}
        if apply:
            for candidate in candidates:
                if candidate.is_symlink():
                    raise Denied("Refusing a symlink during prune")
                shutil.rmtree(candidate)
            for candidate in victims:
                if candidate.is_symlink():
                    raise Denied("Refusing a symlink during prune")
                shutil.rmtree(candidate)
            compressed_names: list[str] = []
            for candidate in to_compress:
                if candidate.is_symlink():
                    raise Denied("Refusing a symlink during prune")
                target = _compress_event_log(candidate)
                compressed_names.append(target.relative_to(project.root).as_posix())
            dropped_names: list[str] = []
            for candidate in to_drop:
                if candidate.is_symlink():
                    raise Denied("Refusing a symlink during prune")
                candidate.unlink()
                dropped_names.append(candidate.relative_to(project.root).as_posix())
            for candidate in web_victims:
                if candidate.is_symlink():
                    raise Denied("Refusing a symlink during prune")
                candidate.unlink()
            for parent in {c.parent for c in (*candidates, *victims, *to_compress, *to_drop, *web_victims)}:
                sync_dir(parent)
            removed["event_logs_compressed"] = compressed_names
            removed["event_logs_removed"] = dropped_names
            audit = project.root / "maintenance" / f"prune-{int(time.time())}-{uuid.uuid4().hex[:8]}.json"
            write_json(audit, {"applied_at": now(), "keep_artifacts": keep_artifacts,
                               "event_log_compress_days": compress_days,
                               "event_log_retention_days": retention_days,
                               "cache_seconds": cache_seconds, "run_retention": run_preview, **removed})
            sync_dir(audit.parent)
            removed["audit"] = audit.relative_to(project.root).as_posix()
    def path_preview(path):
        short = path[:256]
        while len(canonical(short)) > 256:
            short = short[:-1]
        return short

    path_previews = {}
    for key, paths in list(removed.items()):
        if isinstance(paths, list):
            names = [path_preview(p) for p in paths[:storage_runs.PREVIEW_ROWS]]
            path_previews[key] = {"count": len(paths), "sha256": digest(canonical(paths)),
                                  "truncated": len(paths) > len(names) or names != paths}
            removed[key] = names
    return {"applied": apply, "run_retention": run_preview, "path_previews": path_previews, **removed,
            "retained": "Run evidence outside expired, unreferenced complete components; snapshots, "
                        "content objects, sessions, queue messages and deployment records. "
                        "Artifact documents beyond the kept count, "
                        "bulky engine logs beyond operator retention, and "
                        "web-cache entries expired past cache_seconds are disposable projections; "
                        "their evidence remains in snapshots and retained run records where available. "
                        "Sessions are durable audit evidence and are accounted, never reclaimed."}


#: Default automatic run/snapshot-retention cadence (seconds) when configuration
#: omits the policy; the validated `[limits]` value normally applies.
AUTOMATIC_PRUNE_INTERVAL_DEFAULT = 86400
#: Maximum automatic run/snapshot-retention cadence (31 days).
AUTOMATIC_PRUNE_INTERVAL_MAX = 2678400
#: Bound on the automatic-prune due-state file; larger state is unavailable.
_AUTOMATIC_PRUNE_STATE_BYTES = 4096


def _automatic_prune_due(path: Path, instant: int, interval: int) -> bool:
    """True when automatic prune is due; malformed state refuses the check."""
    missing: object = object()
    record = read_json(path, missing, max_bytes=_AUTOMATIC_PRUNE_STATE_BYTES)
    if record is missing:
        return True
    if (not isinstance(record, dict) or type(record.get("checked_at")) is not int
            or not 0 <= record["checked_at"] <= instant):
        raise Denied("Invalid automatic prune maintenance record")
    return instant - record["checked_at"] >= interval


def maintain_automatic_prune(project: Project) -> dict:
    """Attempt one due automatic run/snapshot-retention sweep, or skip. Never fail the caller.

    Storage-owned counterpart to manual ``prune``: on due, applies the existing
    validated ``prune(project, apply=True, keep_artifacts=0)`` under its
    nonblocking no-pause exclusions, so count-based artifact deletion is never
    enabled implicitly. Snapshot GC then uses its separate retention policy;
    probe output is not managed.
    The latest bounded result is retained in
    ``maintenance/automatic-prune.json``. Busy acquisition does not consume the
    cadence. Incomplete scans, malformed references and I/O failures are
    recorded as ``refused``/``unavailable`` without deleting uncertain state
    and without failing the requested run. Call only before the caller acquires
    its own admission/execution locks.
    """
    try:
        limits = getattr(project.config, "limits", None)
        interval = getattr(limits, "automatic_prune_interval_seconds",
                           AUTOMATIC_PRUNE_INTERVAL_DEFAULT)
    except Exception:
        return {"status": "unavailable"}
    if type(interval) is not int or not 0 <= interval <= AUTOMATIC_PRUNE_INTERVAL_MAX:
        return {"status": "unavailable"}
    if interval == 0:
        return {"status": "disabled"}
    state = project.root / "maintenance/automatic-prune.json"
    instant = int(time.time())
    try:
        if not _automatic_prune_due(state, instant, interval):
            return {"status": "not-due"}
        with lock(project.root / "locks/automatic-prune.lock", blocking=False):
            if not _automatic_prune_due(state, instant, interval):
                return {"status": "not-due"}
            result: dict = {"checked_at": instant, "status": "refused"}
            try:
                with lock_diagnostics.operation("write"):
                    pruned = prune(project, apply=True, keep_artifacts=0)
                    if pruned["run_retention"]["complete"]:
                        result["status"] = "pruned"
                        result["snapshots"] = _automatic_snapshot_gc(project, instant)
                    else:
                        result["status"] = "refused"
                        result["reason"] = str(pruned["run_retention"].get("reason") or "")[:256]
            except Busy:
                return {"status": "busy"}
            except (Denied, LimitExceeded, OSError, ValueError) as exc:
                result["status"] = "refused"
                result["error"] = type(exc).__name__
                result["reason"] = str(exc)[:256]
            write_json(state, result)
            return result
    except Busy:
        return {"status": "busy"}
    except (Denied, LimitExceeded, OSError, ValueError):
        return {"status": "unavailable"}


#: Statuses one recorded automatic run/snapshot-retention result may carry.
_AUTOMATIC_PRUNE_STATUSES = ("pruned", "refused", "unavailable", "busy", "not-due", "disabled")


def automatic_prune_status(project: Project) -> dict:
    """Report the latest automatic run/snapshot-retention result for health views.

    Read-only and never failing: ``{"status": "none"}`` without a recorded
    result, the recorded bounded fields (``status``, ``checked_at``,
    ``reason``, ``error``, ``snapshots``) otherwise, and
    ``{"status": "unavailable"}`` for malformed or unreadable state. Unmet
    configured retention stays visible with the reason the scan recorded.
    """
    missing: object = object()
    try:
        record = read_json(project.root / "maintenance/automatic-prune.json", missing,
                           max_bytes=_AUTOMATIC_PRUNE_STATE_BYTES)
    except (Denied, LimitExceeded, OSError, ValueError):
        return {"status": "unavailable"}
    if record is missing:
        return {"status": "none"}
    if (not isinstance(record, dict) or record.get("status") not in _AUTOMATIC_PRUNE_STATUSES
            or type(record.get("checked_at")) is not int):
        return {"status": "unavailable"}
    result = {"status": record["status"], "checked_at": record["checked_at"]}
    for name in ("reason", "error"):
        if isinstance(record.get(name), str):
            result[name] = record[name][:256]
    snapshots = record.get("snapshots")
    if isinstance(snapshots, dict) and isinstance(snapshots.get("status"), str):
        result["snapshots"] = snapshots["status"]
    return result


#: Generic reference JSON files larger than this are skipped and counted,
#: never loaded fully, so one huge run record cannot exhaust the audit.
_AUDIT_JSON_BYTES = 1048576
#: canonical() escapes one-byte C0 controls as six ASCII bytes (\u00XX),
#: the largest JSON expansion per UTF-8 goal byte.
MAX_SNAPSHOT_GOAL_JSON_EXPANSION = 6
#: Snapshot histories can outlive the current goal setting. Use the stable
#: supported maximum, not today's smaller project_goal_bytes, and allow its
#: worst-case canonical-JSON expansion. This is a file-size ceiling only:
#: audit_manifest streams goals with the supported maximum and file members
#: with platform-derived per-member bounds (POSIX PATH_MAX via pathconf,
#: Windows extended limit; see snapshot_manifest); other fields share 1 MiB.
#: The store adds max_files times that per-member bound to the file ceiling,
#: never max_files times the generic 1 MiB cap.
_SNAPSHOT_AUDIT_BYTES = (_AUDIT_JSON_BYTES
                         + MAX_PROJECT_GOAL_BYTES * MAX_SNAPSHOT_GOAL_JSON_EXPANSION)
#: Sample lists stay small; full counts/bytes are always exact.
_AUDIT_SAMPLE = 100


def _audit_digest(value) -> str | None:
    if isinstance(value, str) and DIGEST.fullmatch(value):
        return value
    return None


def _audit_json(path: Path):
    """Bounded JSON read for audit references; None when skipped/unreadable."""
    try:
        if path.is_symlink() or not path.is_file():
            return None
        try:
            if path.stat().st_size > _AUDIT_JSON_BYTES:
                return None
        except OSError:
            return None
        record = read_json(path, None)
        return record if isinstance(record, dict) else None
    except (OSError, ValueError):
        return None


def _audit_ref_json(root: Path, path: Path, shape: type, *,
                    max_bytes: int = _AUDIT_JSON_BYTES) -> tuple[dict | list | None, bool]:
    """Bounded, no-follow read; absent optional files are not skipped.

    JSON null is a present wrong-shape record, not an absent file. Pin path
    components through safe_read so a parent swap cannot bypass no-follow.
    """
    try:
        try:
            path.lstat()
        except FileNotFoundError:
            return None, False
        record = json.loads(
            safe_read(root, path.relative_to(root).as_posix(), max_bytes),
            parse_constant=lambda v: (_ for _ in ()).throw(ValueError("Non-finite JSON value")))
        if not isinstance(record, shape):
            return None, True
        return record, False
    except Denied as exc:
        # safe_read wraps OS errors; a raced deletion is still absence.
        if isinstance(exc.__cause__, FileNotFoundError):
            return None, False
        return None, True
    except (OSError, ValueError, RecursionError, LimitExceeded):
        return None, True


def _audit_ref_dict(root: Path, path: Path, *,
                    max_bytes: int = _AUDIT_JSON_BYTES) -> tuple[dict | None, bool]:
    """Read an optional reference dictionary, counting invalid records."""
    return _audit_ref_json(root, path, dict, max_bytes=max_bytes)


def _audit_ref_list(root: Path, path: Path) -> tuple[list | None, bool]:
    """Read a history generation with the same absent/skipped rule."""
    return _audit_ref_json(root, path, list)


def _audit_list_dir(directory: Path, *, required: bool = False) -> tuple[list[Path], bool]:
    """List immediate children without following a symlinked directory.

    Returns ``(paths, scan_skipped)``. A missing optional directory is normal;
    a missing required directory, symlink, non-directory, or failed listing
    hides possible references and reports ``scan_skipped=True``.
    """
    try:
        try:
            info = directory.lstat()
        except FileNotFoundError:
            return [], required
        if (stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode)
                or getattr(info, "st_file_attributes", 0) & 0x400):
            return [], True
        try:
            # glob can suppress listing errors and falsely look like no refs.
            with os.scandir(directory) as entries:
                return sorted(Path(entry.path) for entry in entries), False
        except OSError:
            return [], True
    except OSError:
        return [], True


def _snapshot_ancestry(manifests: dict[str, dict], roots: set[str],
                       history_index: int) -> tuple[set[str], set[str]]:
    """Protect merge dependencies up to history_index parent edges per root.

    Multi-source breadth-first traversal visits each available manifest once,
    without recursion or extending the bound from dependency-only manifests.
    Cycles terminate; absent/invalid parents mark their child incomplete, never
    count as protected. Callers must refuse deletion on any incomplete child.
    """
    protected = roots & manifests.keys()
    frontier = protected.copy()
    incomplete: set[str] = set()
    for _ in range(history_index):
        if not frontier:
            break
        following = set()
        for sid in frontier:
            parent = manifests[sid].get("parent")
            if parent is None:
                continue
            if _audit_digest(parent) is None or parent not in manifests:
                incomplete.add(sid)
            elif parent not in protected:
                following.add(parent)
        protected.update(following)
        frontier = following
    return protected, incomplete


def _audit_collect(project: Project, *, history_cutoff: float | None = None) -> dict:
    """Full reference-aware collection; internal helper for audit/reclaim.

    Returns exact full sorted ID lists (no truncation) plus sizes; callers
    truncate for display. Same roots, bounds, and symlink/corrupt skipping
    as audit(); see audit() for the contract. With history_cutoff, validate all
    generations but omit expired non-current generations from roots and return
    their paths; use a nonblocking acceptance audit. Manual calls omit it.
    """
    root = project.root
    acceptance_receipts = acceptance.audit(root, blocking=history_cutoff is None,
                                             deployment=project.config.deployment)
    manifests: dict[str, dict] = {}
    manifest_bytes = 0
    manifest_skipped_paths: set[Path] = set()
    manifest_objects: dict[str, set[str]] = {}
    snapshots_dir = root / "snapshots"
    snapshot_paths, snapshots_scan_skipped = _audit_list_dir(snapshots_dir, required=True)
    if snapshots_scan_skipped:
        manifest_skipped_paths.add(snapshots_dir)
        snapshot_paths = []
    else:
        snapshot_paths = [child for child in snapshot_paths if child.suffix == ".json"]
    for child in snapshot_paths:
        try:
            if child.is_symlink():
                manifest_skipped_paths.add(child)
                continue
            sid = child.stem
            if not DIGEST.fullmatch(sid):
                manifest_skipped_paths.add(child)
                continue
            try:
                manifest_bytes += child.stat().st_size
            except OSError:
                manifest_skipped_paths.add(child)
                continue
            record = project.snapshots.audit_manifest(
                sid, metadata_bytes=_AUDIT_JSON_BYTES, maximum=_SNAPSHOT_AUDIT_BYTES)
            # Keep only the binding facts needed across the scan.
            manifests[sid] = {"id": sid, "parent": record.get("parent"),
                              "created_at": record.get("created_at"),
                              "code_digest": record["code_digest"]}
            if "ancestry" in record:
                manifests[sid]["ancestry"] = record["ancestry"]
            manifest_objects[sid] = set(record["file_shas"])
            del record
        except (OSError, Denied, LimitExceeded, ValueError, TypeError, RecursionError):
            manifest_skipped_paths.add(child)
    # Count unique record/scan paths, including a generation checked both as
    # a durable reference source and as the active publication history.
    skipped_references: set[Path] = set()

    def reference_field(path: Path, record: dict, field: str, ids: set[str], *, required=False):
        value = record.get(field)
        sid = _audit_digest(value)
        if sid is not None:
            ids.add(sid)
        elif value is not None or required:
            skipped_references.add(path)

    def reference_dict(path: Path, field: str, ids: set[str], *, required=False,
                       must_exist=False):
        record, skipped = _audit_ref_dict(root, path)
        if skipped or (must_exist and record is None):
            skipped_references.add(path)
        if record is not None:
            reference_field(path, record, field, ids, required=required)
        return record

    def reference_children(directory: Path):
        paths, skipped = _audit_list_dir(directory)
        if skipped:
            skipped_references.add(directory)
        return paths

    live_ids: set[str] = set()
    current_path = root / "current.json"
    pointer = reference_dict(current_path, "snapshot", live_ids, required=True)
    generation = _audit_digest(pointer.get("history")) if pointer is not None else None
    pointer_snapshot = _audit_digest(pointer.get("snapshot")) if pointer is not None else None
    if pointer is not None and (generation is None or pointer_snapshot is None):
        skipped_references.add(current_path)

    # Continuation seals remain live even after leaving the history window.
    from .pending_units import PendingUnits
    if pointer is not None:
        try:
            live_ids.update(row["snapshot"] for row in PendingUnits(pointer).sources.values())
        except Denied:
            skipped_references.add(current_path)

    from . import safe_point
    try:
        fence = safe_point.read(project.snapshots)
        if fence is not None:
            live_ids.add(fence["base"])
            if fence["snapshot"] is not None:
                live_ids.add(fence["snapshot"])
    except (Denied, LimitExceeded, OSError, ValueError):
        skipped_references.add(root / safe_point.NAME)

    history_ids: set[str] = set()
    active_history: list | None = None
    generations = 0
    histories_bytes = 0
    expired_histories: list[Path] = []
    histories_dir = root / "histories"
    for child in reference_children(histories_dir):
        if child.suffix != ".json":
            continue
        try:
            info = child.lstat()
            histories_bytes += info.st_size
        except FileNotFoundError:
            if history_cutoff is not None:
                skipped_references.add(child)
            continue
        except OSError:
            skipped_references.add(child)
            continue
        valid_name = _audit_digest(child.stem) is not None
        if valid_name:
            generations += 1
        else:
            skipped_references.add(child)
        record, skipped = _audit_ref_list(root, child)
        if child.stem == generation:
            active_history = record
        if skipped:
            skipped_references.add(child)
        if record is None:
            if history_cutoff is not None:
                skipped_references.add(child)
            continue
        expired = (history_cutoff is not None and child.stem != generation
                   and info.st_mtime < history_cutoff)
        for sid in record:
            digest_id = _audit_digest(sid)
            if digest_id is None:
                skipped_references.add(child)
            elif not expired:
                history_ids.add(digest_id)
        if child not in skipped_references and (not record or digest(canonical(record)) != child.stem):
            skipped_references.add(child)
        if expired and child not in skipped_references:
            expired_histories.append(child)

    if history_cutoff is not None and (pointer is None or generation is None):
        skipped_references.add(current_path)
    if generation is not None and histories_dir not in skipped_references:
        history_path = histories_dir / (generation + ".json")
        # Missing required generations are incomplete, unlike missing optional
        # run/artifact records. Reuse the bounded read, never _history_ids().
        if active_history is None:
            skipped_references.add(history_path)
        elif pointer_snapshot is not None:
            if not active_history or active_history[-1] != pointer_snapshot:
                skipped_references.add(history_path)
            elif history_path not in skipped_references:
                live_ids |= set(active_history)
    for path in reference_children(root / "observed"):
        cursor, skipped = _audit_ref_dict(root, path)
        if skipped:
            skipped_references.add(path)
        if cursor is not None:
            try:
                evidence = project.config.cursor_evidence(cursor, path.stem)
                if evidence:
                    live_ids.update(evidence.snapshots)
            except Denied:
                skipped_references.add(path)
    history_ids |= live_ids
    run_ids: set[str] = set()
    for run_dir in reference_children(root / "runs"):
        try:
            info = run_dir.lstat()
            if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
                skipped_references.add(run_dir)
                continue
            if not stat.S_ISDIR(info.st_mode):
                continue
        except FileNotFoundError:
            if history_cutoff is not None:
                skipped_references.add(run_dir)
            continue
        except OSError:
            skipped_references.add(run_dir)
            continue
        for name in ("started.json", *RUN_RECORDS, "prompt_projection.json"):
            reference_dict(run_dir / name, "snapshot", run_ids)
        # Parent-held records remain citations even if a child directory is absent.
        for child in reference_children(run_dir / "children"):
            if child.suffix == ".json":
                reference_dict(child, "snapshot", run_ids, required=True, must_exist=True)
    artifact_ids: set[str] = set()
    artifacts_dir = root / "artifacts"
    artifact_children = reference_children(artifacts_dir)
    # Validate the root before even attempting latest.json: an unsafe parent
    # is one skipped scan, never an opportunity to read outside the project.
    if artifacts_dir not in skipped_references:
        reference_dict(artifacts_dir / "latest.json", "snapshot", artifact_ids, required=True)
    for child in artifact_children:
        try:
            info = child.lstat()
            if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
                skipped_references.add(child)
                continue
            if not stat.S_ISDIR(info.st_mode):
                continue
        except FileNotFoundError:
            if history_cutoff is not None:
                skipped_references.add(child)
            continue
        except OSError:
            skipped_references.add(child)
            continue
        reference_dict(child / "evidence.json", "snapshot", artifact_ids,
                       required=True, must_exist=True)
    groups, direct_pins, incomplete_scans = project.config.deployment.retention_roots(
        project, manifests, skipped_references)
    if "reference_records" in incomplete_scans or "manifest" in incomplete_scans:
        raise Denied("Duplicate retention scan category")
    queue_ids: set[str] = set()
    for declaration in project.config.queues.values():
        if not declaration.snapshot_refs:
            continue
        try:
            for body in project.kernel_queues.retained_bodies(declaration):
                queue_ids.update(declaration.reference_ids(body))
        except (Denied, LimitExceeded, OSError, ValueError, RecursionError):
            skipped_references.add(root / "queues" / declaration.name)
    skipped_references.update(snapshots_dir / f"{sid}.json" for sid in queue_ids - manifests.keys())
    reference_roots = queue_ids.union(history_ids, run_ids, artifact_ids, *groups.values())
    ancestors, incomplete = _snapshot_ancestry(
        manifests, reference_roots, project.snapshots.history_index)
    referenced_ids = reference_roots.union(ancestors, direct_pins)
    skipped_references.update(snapshots_dir / f"{sid}.json" for sid in incomplete)
    unreferenced = sorted(sid for sid in manifests if sid not in referenced_ids)
    unreferenced_bytes = 0
    for sid in unreferenced:
        try:
            unreferenced_bytes += (snapshots_dir / f"{sid}.json").stat().st_size
        except OSError:
            continue
    # Objects referenced by any manifest on disk (including unreferenced
    # manifests). Apply removes exactly this preview set, so a second
    # audit/reclaim converges on objects orphaned by manifest removal.
    live_objects: set[str] = set()
    for shapes in manifest_objects.values():
        live_objects |= shapes
    objects_dir = root / "objects"
    object_paths, objects_scan_skipped = _audit_list_dir(objects_dir)
    object_sizes: dict[str, int] = {}
    objects_skipped = int(objects_scan_skipped)
    for child in object_paths:
        try:
            if (child.name.startswith(ATOMIC_WRITE_TEMP_PREFIX)
                    and not child.is_symlink() and child.is_file()
                    and child.stat().st_nlink == 1):
                # A crash between staging and rename leaves a product-owned
                # regular single-link file. It can never be referenced (the
                # name is not a digest) and neither audit nor reclamation
                # deletes it, so it must not make an otherwise complete scan
                # look incomplete and silently disable reference-aware
                # retention. Any other entry with that prefix is not product
                # staging and still counts as an unrecognized entry.
                continue
            if child.is_symlink() or not child.is_file() or not DIGEST.fullmatch(child.name):
                objects_skipped += 1
                continue
            try:
                object_sizes[child.name] = child.stat().st_size
            except OSError:
                objects_skipped += 1
        except OSError:
            objects_skipped += 1
    orphan = sorted(name for name in object_sizes if name not in live_objects)
    return {
        "manifests": manifests,
        "manifest_bytes": manifest_bytes,
        "manifest_objects": manifest_objects,
        "live_ids": live_ids,
        "referenced_ids": referenced_ids,
        "reference_roots": reference_roots,
        "direct_pins": direct_pins,
        "acceptance_receipts": acceptance_receipts,
        "references": {
            "history_snapshots": len(history_ids), "run_snapshots": len(run_ids),
            "artifact_snapshots": len(artifact_ids), "queue_snapshots": len(queue_ids),
            **{f"{name}_snapshots": len(ids) for name, ids in groups.items()},
        },
        "scans": {"manifest": manifest_skipped_paths, "reference_records": skipped_references,
                  **incomplete_scans},
        "generations": generations,
        "histories_bytes": histories_bytes,
        "expired_histories": expired_histories,
        "unreferenced": unreferenced,
        "unreferenced_bytes": unreferenced_bytes,
        "live_objects": live_objects,
        "object_sizes": object_sizes,
        "objects_skipped": objects_skipped,
        "orphan": orphan,
    }


def _skipped_paths(project: Project, skipped: set[Path]) -> list[str]:
    """Sorted root-relative display paths for skipped audit sources."""
    paths = []
    for path in skipped:
        try:
            paths.append(path.relative_to(project.root).as_posix())
        except ValueError:
            paths.append(str(path))
    return sorted(paths)


def _skip_report(project, scans):
    report = {}
    for name, skipped in scans.items():
        key = f"{name}_skipped" if name else "skipped"
        paths = _skipped_paths(project, skipped)
        report[key] = len(paths)
        report[key + "_sample"] = paths[:_AUDIT_SAMPLE]
        report[key + "_truncated"] = len(paths) > _AUDIT_SAMPLE
    return report


def audit(project: Project) -> dict:
    """Report snapshot/object retention accounting; read-only preview only.

    Schema: ``{sessions: {records, files, bytes, skipped},
    web_cache: {entries, bytes, expired, expired_bytes, expired_sample,
    expired_truncated, skipped, cache_seconds},
    snapshots: {manifests, bytes, live, referenced,
    unreferenced, unreferenced_bytes, unreferenced_sample,
    unreferenced_truncated, skipped, skipped_sample, skipped_truncated},
    histories: {generations, bytes},
    objects: {count, bytes, referenced_count, referenced_bytes,
    orphan_count, orphan_bytes, orphan_sample, orphan_truncated, skipped},
    references: {history_snapshots, run_snapshots, artifact_snapshots,
    queue_snapshots, deployment counts}, deployment skip counts and samples,
    reference_records_skipped, reference_records_skipped_sample,
    reference_records_skipped_truncated, preview_only: True}``. Counts and byte totals
    are exact; sample lists hold at most ``_AUDIT_SAMPLE`` sorted IDs with a
    truncation flag.
    Bounds: queue bodies use the queue message bound; other reference JSON files above ``_AUDIT_JSON_BYTES`` are skipped
    and counted in ``reference_records_skipped``; symlinks are never
    followed; corrupt entries are skipped, never raised. Missing optional
    run/artifact files are normal and not counted; present-but-unreadable,
    malformed, over-bound, wrong-shape, or failed directory scans are counted
    as skipped. Missing optional run records and an absent latest-artifact
    pointer are normal; an artifact directory without its evidence record is
    incomplete. The count is unique record/scan paths, not failed checks;
    null records, invalid non-null reference IDs, and invalid history names,
    entries, digests, or active endpoints are incomplete. Usable valid IDs
    are still reported, but an incomplete scan
    is never proof that references are absent. Manifest ``files`` entries
    with invalid digests are skipped. Trust: local recorded state only (data,
    not proof).
    Retry/cancellation: read-only, lock-free, idempotent; safe to retry
    while writers run, with no quiescence requirement because nothing is
    removed.
    Evidence: exact counts/bytes plus bounded samples; full evidence stays
    on disk under ``snapshots/``, ``histories/`` and ``objects/``.
    Failure: raises only when the project or its store is unreadable;
    per-file faults are counted as skipped.
    Nothing is deleted, moved, or rewritten by this preview.
    """
    collected = _audit_collect(project)
    scans = collected["scans"].copy()
    skipped_manifests = scans.pop("manifest")
    manifests = collected["manifests"]
    live_ids = collected["live_ids"]
    referenced_ids = collected["referenced_ids"]
    unreferenced = collected["unreferenced"]
    live_objects = collected["live_objects"]
    object_sizes = collected["object_sizes"]
    orphan = collected["orphan"]
    try:
        sessions = _session_accounting(project)
    except (OSError, ValueError):
        sessions = {"records": 0, "files": 0, "bytes": 0, "skipped": 0}
    try:
        _web_victims, web_cache = _web_cache_candidates(project)
    except (OSError, ValueError):
        web_cache = {"entries": 0, "bytes": 0, "expired": 0, "expired_bytes": 0,
                     "expired_sample": [], "expired_truncated": False, "skipped": 0,
                     "cache_seconds": _web_cache_seconds(project)}
    return {
        "acceptance_receipts": collected["acceptance_receipts"],
        "sessions": sessions,
        "web_cache": web_cache,
        "snapshots": {
            "manifests": len(manifests),
            "bytes": collected["manifest_bytes"],
            "live": len([sid for sid in manifests if sid in live_ids]),
            "referenced": len([sid for sid in manifests if sid in referenced_ids]),
            "unreferenced": len(unreferenced),
            "unreferenced_bytes": collected["unreferenced_bytes"],
            "unreferenced_sample": unreferenced[:_AUDIT_SAMPLE],
            "unreferenced_truncated": len(unreferenced) > _AUDIT_SAMPLE,
            **_skip_report(project, {"": skipped_manifests}),
        },
        "histories": {"generations": collected["generations"], "bytes": collected["histories_bytes"]},
        "objects": {
            "count": len(object_sizes),
            "bytes": sum(object_sizes.values()),
            "referenced_count": len([name for name in object_sizes if name in live_objects]),
            "referenced_bytes": sum(size for name, size in object_sizes.items() if name in live_objects),
            "orphan_count": len(orphan),
            "orphan_bytes": sum(object_sizes[name] for name in orphan),
            "orphan_sample": orphan[:_AUDIT_SAMPLE],
            "orphan_truncated": len(orphan) > _AUDIT_SAMPLE,
            "skipped": collected["objects_skipped"],
        },
        "references": collected["references"],
        **_skip_report(project, scans),
        "preview_only": True,
        "retained": "All manifests, history generations, objects, runs, artifacts, sessions, queue messages, shared records, and deployment records are retained; this preview removes nothing. "
                    "Web-cache entries expired past cache_seconds are disposable (see sessions/web_cache); "
                    "sessions are durable audit evidence and are accounted, never reclaimed.",
    }


def reclaim(project: Project, *, apply: bool = False) -> dict:
    """List (or apply) removal of unreferenced manifests and orphan objects.

    Schema: ``{applied, snapshots: [relative manifest paths], objects:
    [relative object paths], unreferenced_bytes, orphan_bytes,
    manifest_skipped, deployment skip counts, reference_records_skipped,
    reference_records_skipped_sample, reference_records_skipped_truncated,
    audit?}``.
    The candidate sets are exactly what ``audit()`` reports in full: manifests
    outside every durable reference (live/history/run/artifact/queue/deployment)
    and its bounded merge ancestry (up to history_index parent edges), and
    objects referenced by no manifest on disk. Full ID lists are returned
    (sorted); use ``audit()`` for the bounded display samples.
    Bounds: same bounded reads, digest checks, and symlink skipping as
    ``audit()``; dry-run lists known candidates and reports skipped manifests
    and skipped reference records. Apply refuses if any manifest or any
    reference record scan was skipped because manifest or object reachability
    is unknown. Missing optional run/artifact files are normal and not
    counted; present-but-unreadable, malformed, over-bound, wrong-shape, or
    failed directory scans set ``reference_records_skipped`` and refuse
    apply. History generations are never candidates, nor are runs, artifacts,
    sessions, queue messages, or deployment records.
    Trust: operator-invoked maintenance; the explicit ``--apply`` invocation
    behind quiescence (paused + locks) is the grant. Candidates are
    recomputed inside the quiescent section, so a stale preview can never
    authorize a removal.
    Retry/cancellation: dry-run (default) is read-only, lock-free, and
    idempotent. Apply writes a ``maintenance/storage-*.json`` audit record;
    a second reclaim converges on objects orphaned by manifest removal.
    Evidence: returns removed/retained paths plus the maintenance audit path.
    Failure: Denied for skipped snapshot manifests, skipped reference
    records, unsafe storage roots, symlinks at removal time, or a
    non-quiescent project when applying.
    """
    retained = ("All referenced manifests, history generations, runs, artifacts, sessions, "
                "queue messages, shared records, and deployment records. "
                "Repeat audit/reclaim converges on newly orphaned objects.")
    if not apply:
        collected = _audit_collect(project)
        return {
            "applied": False,
            "snapshots": [f"snapshots/{sid}.json" for sid in collected["unreferenced"]],
            "objects": [f"objects/{name}" for name in collected["orphan"]],
            "unreferenced_bytes": collected["unreferenced_bytes"],
            "orphan_bytes": sum(collected["object_sizes"][name] for name in collected["orphan"]),
            "retained": retained,
            **_skip_report(project, collected["scans"]),
        }
    with quiescent(project, snapshot_refs=True):
        collected = _audit_collect(project)
        scans = collected["scans"]
        for name, paths in scans.items():
            if paths:
                label = "snapshot manifests" if name == "manifest" else name.replace("_", " ")
                sample = ", ".join(_skipped_paths(project, paths)[:3])
                raise Denied(f"Skipped {label} ({sample}); cannot safely reclaim snapshot references")
        counts = {f"{name}_skipped": 0 for name in scans}
        for directory in (project.root / "snapshots", project.root / "objects"):
            try:
                info = directory.lstat()
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise Denied("Cannot safely inspect storage directory before reclamation") from exc
            if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
                raise Denied("Refusing a symlink or non-directory storage root during reclamation")
        manifest_paths = [project.root / "snapshots" / f"{sid}.json" for sid in collected["unreferenced"]]
        object_paths = [project.root / "objects" / name for name in collected["orphan"]]
        for path in (*manifest_paths, *object_paths):
            if path.is_symlink():
                raise Denied("Refusing a symlink during storage reclamation")
        removed = {"snapshots": [p.relative_to(project.root).as_posix() for p in manifest_paths],
                   "objects": [p.relative_to(project.root).as_posix() for p in object_paths]}
        for path in manifest_paths:
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        for path in object_paths:
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        for parent in {p.parent for p in (*manifest_paths, *object_paths)}:
            try:
                sync_dir(parent)
            except OSError:
                pass
        record = project.root / "maintenance" / f"storage-{int(time.time())}-{uuid.uuid4().hex[:8]}.json"
        write_json(record, {"applied_at": now(), **removed,
                            "unreferenced_bytes": collected["unreferenced_bytes"],
                            "orphan_bytes": sum(collected["object_sizes"][name] for name in collected["orphan"]),
                            **collected["references"], **counts})
        sync_dir(record.parent)
        removed["audit"] = record.relative_to(project.root).as_posix()
    return {"applied": True, **removed, "retained": retained, **counts}


def _automatic_snapshot_gc(project: Project, instant: int) -> dict:
    """Expire unreferenced snapshots at the existing automatic-prune boundary.

    No pause and no waiting for locks. Every scan must be complete before any
    unlink. History generations have no embedded time: their immutable file
    mtime is their age; manifests use timezone-aware created_at. Strictly older
    than the cutoff only. Current history/continuations and durable citations
    remain roots, as do recent manifests. Preserve up to history_index parent
    edges from each root for merge; dependency-only ancestors do not restart
    that bound. Missing/invalid dependencies refuse deletion. Delete histories,
    then manifests, then objects used by no retained manifest, so interruption
    leaves only extra unreachable data. Counts/digests keep due-state bounded.
    Busy propagates so the shared cadence is not consumed; other failures are
    reported without failing requested work or changing run-retention behavior.
    """
    days = getattr(project.config.limits, "snapshot_retention_days", 31)
    if type(days) is not int or not 0 <= days <= 3650:
        return {"status": "unavailable"}
    if not days:
        return {"status": "disabled"}
    cutoff = instant - days * _DAY_SECONDS
    try:
        with quiescent(project, require_pause=False, snapshot_gc=True):
            collected = _audit_collect(project, history_cutoff=cutoff)
            if collected["objects_skipped"] or any(collected["scans"].values()):
                raise Denied("Incomplete snapshot retention scan")
            expired = set()
            for sid, manifest in collected["manifests"].items():
                value = manifest.get("created_at")
                if not isinstance(value, str) or len(value) > 64:
                    raise Denied("Invalid snapshot creation time")
                stamp = dt.datetime.fromisoformat(value)
                if stamp.tzinfo is None:
                    raise Denied("Snapshot creation time requires a timezone")
                if stamp.timestamp() < cutoff and sid not in collected["reference_roots"]:
                    expired.add(sid)
            # Recent unreferenced branches are roots too. Dependency-only
            # ancestors do not restart the bound; the walk remains bounded.
            roots = set(collected["manifests"]) - expired
            protected, incomplete = _snapshot_ancestry(
                collected["manifests"], roots, project.snapshots.history_index)
            if incomplete:
                raise Denied("Incomplete snapshot parent ancestry")
            expired.difference_update(protected | collected["direct_pins"])
            retained_objects = set()
            for sid, objects in collected["manifest_objects"].items():
                if sid not in expired:
                    retained_objects.update(objects)
            objects = sorted(set(collected["object_sizes"]) - retained_objects)
            paths = (collected["expired_histories"]
                     + [project.root / "snapshots" / f"{sid}.json" for sid in sorted(expired)]
                     + [project.root / "objects" / name for name in objects])
            # All checks precede deletion; cooperating writers hold exclusions.
            for path in paths:
                info = path.lstat()
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                        or getattr(info, "st_file_attributes", 0) & 0x400):
                    raise Denied("Unsafe snapshot retention candidate")
            for path in paths:
                path.unlink()
            for directory in {path.parent for path in paths}:
                sync_dir(directory)
            return {"status": "collected", "retention_days": days,
                    "histories": len(collected["expired_histories"]),
                    "snapshots": len(expired), "objects": len(objects),
                    "paths_sha256": digest(canonical([p.relative_to(project.root).as_posix() for p in paths]))}
    except Busy:
        raise
    except Exception as exc:
        # Maintenance must not fail the requested execution, including malformed
        # archive records and unexpected local I/O failures. No success claim.
        return {"status": "refused", "error": type(exc).__name__[:64]}


def artifact_candidates(project: Project, keep: int) -> list[Path]:
    """Oldest published artifacts beyond the kept count. The live pointer target is never a candidate."""
    root = project.root / "artifacts"
    latest = read_json(root / "latest.json", {})
    live = latest.get("artifact") if isinstance(latest, dict) else None
    dated = []
    for child in sorted(root.glob("*")):
        if not child.is_dir() or child.is_symlink() or child.name == live:
            continue
        evidence = read_json(child / "evidence.json", {})
        published = evidence.get("published_at") if isinstance(evidence, dict) else None
        if not published:
            continue
        dated.append((published, child))
    dated.sort(key=lambda item: item[0])
    # The keep-count includes the live target; reserve its slot only when the
    # pointer aims at an existing entry (a missing pointer reserves nothing).
    live_entry = root / live if isinstance(live, str) else None
    reserve = 1 if live_entry is not None and live_entry.is_dir() and not live_entry.is_symlink() else 0
    drop = max(0, len(dated) - keep + reserve)
    return [child for _, child in dated[:drop]]


_HOST_ARCHIVE_ROOTS = frozenset(MEMBERS) | {"backup.json"}


def _validated_backup_member(member, seen, files, deployment):
    """Apply the restore reader's member contract to one archive member.

    Restore and backup preflights share this owner so an archive accepted as
    verified can never contain a member restore would refuse.
    """
    relative = Path(member.name)
    parts = relative_parts(member.name.rstrip("/") if member.isdir() else member.name)
    if parts[0] not in _HOST_ARCHIVE_ROOTS and parts[0] not in files:
        deployment.check_archive_root(parts[0])
        raise Denied("Unsafe or duplicate backup member")
    if parts[0] in files and (len(parts) != 1 or not member.isfile() or member.size > files[parts[0]]):
        raise Denied("Invalid deployment backup record")
    if (relative.is_absolute() or not parts or any(p in ("", ".", "..") for p in parts)
            or "\\" in member.name
            or not (member.isfile() or member.isdir()) or member.name in seen):
        raise Denied("Unsafe or duplicate backup member")
    if parts[0] == "role-state":
        if len(parts) == 1 and member.isdir():
            pass
        elif (len(parts) == 2 and member.isfile()
              and parts[1].endswith(".json")):
            from .role_state import MAX_RECORD_BYTES
            if member.size > MAX_RECORD_BYTES:
                raise Denied("Role research state backup member exceeds its supported byte bound")
            try:
                identifier(parts[1][:-5])
            except Denied:
                raise Denied("Unsafe role research state backup member") from None
        else:
            raise Denied("Unsafe role research state backup member")
    seen.add(member.name)
    return relative, parts


class _BackupStream:
    """Give tarfile only the current payload and one member's framing ahead.

    PAX and GNU extension data are read before tarfile yields a member.
    Allow a UTF-8 path, fixed metadata and block padding per header, not
    the entire remaining payload budget for a single metadata allocation.
    """
    def __init__(self, decoded, root):
        from .snapshot_manifest import decoded_path_limit
        self.decoded = decoded
        self.framing = 4 * decoded_path_limit(root) + 4 * tarfile.BLOCKSIZE
        self.limit = self.framing
        self.end_marker = False

    def tell(self):
        return self.decoded.tell()

    def seek(self, offset):
        if not self.tell() <= offset <= self.limit:
            raise Denied("Invalid backup offset")
        if self.decoded.seek(offset) != offset:
            raise Denied("Truncated backup member")
        return offset

    def read(self, size):
        if size < 0 or self.tell() + size > self.limit:
            raise Denied("Backup header exceeds its framing bound")
        data = self.decoded.read(size)
        self.end_marker = len(data) == tarfile.BLOCKSIZE and not any(data)
        return data


def _read_backup(raw, files, deployment, max_bytes, max_members, *, stage=None):
    """Verify once, optionally extracting each accepted member to a private stage."""
    seen = set()
    total = 0
    try:
        with gzip.GzipFile(fileobj=raw, mode="rb") as decoded:
            stream = _BackupStream(decoded, stage)
            with tarfile.open(fileobj=stream, mode="r:") as archive:
                while (member := archive.next()) is not None:
                    archive.members.clear()  # no name lookups or links; do not cache PAX metadata
                    relative, parts = _validated_backup_member(member, seen, files, deployment)
                    total += member.size
                    if len(seen) > max_members or member.size < 0 or total > max_bytes:
                        raise Denied("Backup exceeds restore limits")
                    end = member.offset_data + member.size
                    if (member.issparse() or (member.isdir() and member.size)
                            or archive.offset != end + (-end % tarfile.BLOCKSIZE)):
                        raise Denied("Unsupported backup member layout")
                    stream.limit = archive.offset + stream.framing
                    if stage is not None:
                        _extract_member(archive, member, stage / relative, parts)
            # Tarfile also stops on invalid headers. Require both zero end
            # blocks and at most one record of padding, reading to gzip EOF
            # for CRC validation without draining an arbitrary suffix.
            bound = tarfile.BLOCKSIZE + tarfile.RECORDSIZE
            tail = decoded.read(bound)
            if (not stream.end_marker or not tarfile.BLOCKSIZE <= len(tail) < bound
                    or len(tail) % tarfile.BLOCKSIZE or any(tail)):
                raise Denied("Invalid backup end marker or padding")
    except (tarfile.TarError, gzip.BadGzipFile, zlib.error, EOFError, RecursionError) as exc:
        raise Denied("Backup verification failed") from exc
    return len(seen)


def _extract_member(archive, member, target, parts):
    # Queue SQLite indexes (including recovery sidecars) are derived.
    # Never open archive-supplied databases, even during preflight.
    if (len(parts) >= 3 and parts[0] == "queues"
            and parts[2].casefold().startswith(("query-index.sqlite3",
                                               "author-index.sqlite3", "citations.sqlite3"))):
        return
    if member.isdir():
        mkdir(target)
        return
    mkdir(target.parent)
    stream = archive.extractfile(member)
    if stream is None:
        raise Denied("Backup file has no content")
    with stream, target.open("xb") as output:
        remaining = member.size
        while remaining:
            block = stream.read(min(RESTORE_CHUNK_BYTES, remaining))
            if not block:
                raise Denied("Truncated backup member")
            output.write(block)
            remaining -= len(block)
        output.flush()
        os.fsync(output.fileno())
    with contextlib.suppress(OSError, AttributeError, NotImplementedError):
        target.chmod(0o600)


def _restore_stage(config, name: str, archive_path: Path, *, max_bytes: int,
                   max_members: int, preflight: bool = False) -> str:
    """Validate the entire staged project before publication or preflight disposal."""
    identifier(name)
    if max_bytes < 1:
        raise Denied("Restore byte limit must be positive")
    if max_members < 1:
        raise Denied("Restore member limit must be positive")
    files = _backup_files(config.deployment)
    with _project_stage(config.data / "projects" / name, prefix=".restore-", preflight=preflight) as stage:
        with archive_path.open("rb") as raw:
            _read_backup(raw, files, config.deployment, max_bytes, max_members, stage=stage)
        acceptance.audit(stage, deployment=config.deployment)
        from .web import SOURCE_SCOPE_MARKER, portable_source_scope
        portable_source_scope(stage)
        atomic_write(stage / "source-scope.json", canonical(SOURCE_SCOPE_MARKER), mode=0o600)
        metadata = read_json(stage / "backup.json")
        if not isinstance(metadata, dict):
            raise Denied("Invalid backup metadata")
        store = open_store(stage, config)
        checkpoint = store.get(metadata["checkpoint"])
        # get() verifies the manifest; materialize() verifies every code object.
        store.materialize(checkpoint, stage / "workspace")
        if checkpoint.get("skipped"):
            raise Denied("Checkpoint omitted unsupported filesystem objects")
        # Parse operator-owned fields before publishing a usable project.
        settings = tomllib.loads(settings_bytes(stage).decode("utf-8"))
        roles, _, _ = check_project_settings(config.deployment, settings)
        if not roles or any(r not in config.roles for r in roles):
            raise Denied("Backup roles are not configured on this installation")
        read_goal(
            stage / "PROJECT.md",
            "Restored goal must be nonempty and at most {max_bytes} bytes",
            config.limits.project_goal_bytes)
        # Validate every published history reference before exposing the project.
        for sid in store._history_ids():
            historical = store.get(sid)
            for path in historical["files"]:
                store.read(historical, path)
        write_json(stage / "control.json", {"armed": False, "paused": True,
                   "draining": False,
                   "wake_generation": uuid.uuid4().hex, "reason": "Restored checkpoint; operator review required"})
        atomic_write(stage / "spool/editor/.mizu-outbox", b"Mizu Editor outbox\n")
        store.publish(checkpoint)
        config.deployment.validate_restored_history(stage, store, config, max_members)
        return checkpoint["id"]


def restore(config, name: str, archive_path: Path, *, max_bytes: int = 1073741824,
            max_members: int = DEFAULT_RESTORE_MEMBER_COUNT) -> dict:
    """Restore a checkpoint into a NEW, unarmed project without extracting links.

    Backups carry code and evidence, not Git history, credentials, global policy,
    or the shared budget. Resource limits also apply to malicious archives.
    """
    checkpoint = _restore_stage(config, name, archive_path, max_bytes=max_bytes, max_members=max_members)
    return {"project": name, "checkpoint": checkpoint, "armed": False, "paused": True,
            "note": "Review restored goals, acceptance commands, policies and evidence before arming. Git history is not included."}


def preflight_restore_archive(config, archive_path: Path, *, max_bytes: int = 1073741824,
                              max_members: int = DEFAULT_RESTORE_MEMBER_COUNT) -> dict:
    """Validate an untrusted archive on restore's full path without publishing.

    Uses a fresh temporary project name per call, the same max_bytes/max_members
    bounds, and the same extraction, metadata, snapshot/object, identity and
    admission checks as restore(). The stage is discarded on success and on
    failure; no project is published and no lock remains held. Returns
    ``{"project": name, "checkpoint": id, "archive": path}`` only after all
    validation passes. Rejection raises the same errors as restore(), so a
    caller may retry independently after the archive is repaired.
    """
    name = "preflight-" + uuid.uuid4().hex
    checkpoint = _restore_stage(config, name, archive_path, max_bytes=max_bytes,
                                max_members=max_members, preflight=True)
    return {"project": name, "checkpoint": checkpoint, "archive": str(archive_path)}
