"""Data-dir-owned shared smoke bundles: bounded preview, retirement and recovery.

No model work or workspace locks here. Expiry runs serialize on a separate
nonblocking apply lock; the shared gate protects policy, pair publication,
restore, candidate admission and commit, not project-record scans. Reference
writers use their project lock and retention scans projects under lifecycle
then record locks. Publication validates the isolated scratch layout; the
scratch project is single-owner, written only by the calling smoke run before
publication, so no in-tree lock handle is held across the rename (an open handle
inside a renamed directory is refused on Windows). Native preview is read-only,
including quarantine recovery. Unknown or incomplete metadata refuses expiry.
"""
from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import json
import os
import re
import shutil
import stat
import time
from pathlib import Path

from .config import (DEFAULT_SMOKE_RETENTION_ENTRIES, DEFAULT_SMOKE_RETENTION_METADATA_BYTES,
                     DEFAULT_SMOKE_RETENTION_PAIRS, DEFAULT_SMOKE_RETENTION_PROJECTS,
                     DEFAULT_SMOKE_RETENTION_REFS, DEFAULT_SMOKE_RETENTION_REPORT_BYTES,
                     TOML_INTEGER_MAX)
from .errors import Busy, Denied, LimitExceeded
from . import lock_diagnostics
from .fs import (canonical, digest, identifier, loads_finite, lock, now, safe_read, safe_read_stream,
                 safe_write, sync_dir, write_json)
from .smoke_refs import SMOKE_ID, project_record_lock, shared_lock, validate_refs

MAX_RECORD = 128 * 1024
MAX_DAYS = 36500
AUDIT_LIMIT = 128
_BUDGET_SETTINGS = (("projects", "smoke_retention_projects", DEFAULT_SMOKE_RETENTION_PROJECTS),
                    ("pairs", "smoke_retention_pairs", DEFAULT_SMOKE_RETENTION_PAIRS),
                    ("refs", "smoke_retention_refs", DEFAULT_SMOKE_RETENTION_REFS),
                    ("entries", "smoke_retention_entries", DEFAULT_SMOKE_RETENTION_ENTRIES),
                    ("metadata_bytes", "smoke_retention_metadata_bytes",
                     DEFAULT_SMOKE_RETENTION_METADATA_BYTES),
                    ("report_bytes", "smoke_retention_report_bytes",
                     DEFAULT_SMOKE_RETENTION_REPORT_BYTES))


@dataclasses.dataclass(frozen=True)
class Budgets:
    """Machine-wide scan budgets; the ``[limits]`` owner supplies operator values."""
    projects: int = DEFAULT_SMOKE_RETENTION_PROJECTS
    pairs: int = DEFAULT_SMOKE_RETENTION_PAIRS
    refs: int = DEFAULT_SMOKE_RETENTION_REFS
    entries: int = DEFAULT_SMOKE_RETENTION_ENTRIES
    metadata_bytes: int = DEFAULT_SMOKE_RETENTION_METADATA_BYTES
    report_bytes: int = DEFAULT_SMOKE_RETENTION_REPORT_BYTES

    @classmethod
    def from_limits(cls, limits) -> "Budgets":
        values = {}
        for field, setting, default in _BUDGET_SETTINGS:
            value = getattr(limits, setting, default)
            if type(value) is not int or value < 1:
                raise ValueError(f"limits.{setting} must be a positive integer")
            values[field] = value
        return cls(**values)


#: In-progress atomic writes (mkstemp prefix `.new-` plus eight name chars).
ATOMIC_TEMPORARY = re.compile(r"\.new-[A-Za-z0-9_]{8}\Z")


def directory(path: Path, *, optional=False) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        if optional:
            return False
        raise Denied("Missing smoke retention directory") from None
    if not stat.S_ISDIR(info.st_mode) or path.is_symlink() or getattr(info, 'st_reparse_tag', 0):
        raise Denied("Unsafe smoke retention directory")
    return True


def scratch_root(data: Path, smoke_id: str, project: Path) -> Path:
    """Validate the isolated smoke layout and its existing scratch ancestors."""
    scratch = project.parent.parent
    if (not SMOKE_ID.fullmatch(smoke_id)
            or not re.fullmatch(smoke_id + r"(?:-[a-z0-9_]+)?", scratch.name)
            or scratch.parent != data / "validation" / "smoke-runs"
            or project != scratch / "projects" / ("smoke-" + smoke_id)):
        raise Denied("Smoke project must match the isolated smoke scratch layout")
    identifier(scratch.name)
    for path in (data, data / "validation", scratch.parent, scratch):
        directory(path)
    return scratch


def entries(path: Path, maximum: int, *, optional=False):
    if not directory(path, optional=optional):
        return []
    result = []
    with os.scandir(path) as stream:
        for entry in stream:
            if len(result) >= maximum:
                raise LimitExceeded("Smoke retention entry bound exceeded")
            result.append(Path(entry.path))
    return sorted(result)


class Metadata:
    def __init__(self, data: Path, *, budgets: Budgets | None = None):
        self.data = data
        self.budgets = budgets if budgets is not None else Budgets()
        self.bytes = 0
        self.report_bytes = 0
        self.report_files = set()
        self.count = 0
        self.entries = 0
        self.cache = {}
        self.has_refs = False

    def check_record_budget(self, size):
        if self.bytes + size > self.budgets.metadata_bytes or self.count >= self.budgets.entries:
            raise LimitExceeded("Smoke retention metadata bound exceeded")

    def read(self, path: Path, maximum=MAX_RECORD, *, fresh=False):
        name = path.relative_to(self.data).as_posix()
        if name in self.cache and not fresh:
            return self.cache[name]
        raw = safe_read(self.data, name, maximum)
        self.check_record_budget(len(raw))
        self.bytes += len(raw)
        self.count += 1
        try:
            loads_finite(raw)  # Depth and finite-number guard before the hook.
            def unique(pairs):
                result = {}
                for key, value in pairs:
                    if key in result:
                        raise ValueError("Duplicate metadata key")
                    result[key] = value
                return result
            record = json.loads(raw, object_pairs_hook=unique)
        except (ValueError, UnicodeError) as exc:
            raise Denied("Malformed smoke retention metadata") from exc
        if not isinstance(record, dict):
            raise Denied("Smoke retention metadata must be an object")
        def check_refs(value):
            if isinstance(value, dict):
                if "smoke_refs" in value:
                    validate_refs(value["smoke_refs"])
                    self.has_refs = self.has_refs or bool(value["smoke_refs"])
                for child in value.values():
                    check_refs(child)
            elif isinstance(value, list):
                for child in value:
                    check_refs(child)
        check_refs(record)
        self.cache[name] = record
        return record


def policy(data: Path, metadata: Metadata | None = None, *, fresh=False) -> int:
    metadata = metadata or Metadata(data)
    path = data / "validation" / "retention-policy.json"
    directory(data)
    if not directory(path.parent, optional=True):
        return 31
    try:
        path.lstat()
    except FileNotFoundError:
        return 31
    record = metadata.read(path, 1024, fresh=fresh)
    if (set(record) != {"version", "days"} or type(record["version"]) is not int
            or record["version"] != 1 or type(record["days"]) is not int
            or not 0 <= record["days"] <= MAX_DAYS):
        raise Denied("Invalid shared smoke retention policy")
    return record["days"]


def set_days(data: Path, days: int) -> dict:
    if type(days) is not int or not 0 <= days <= MAX_DAYS:
        raise Denied(f"Smoke retention days must be 0-{MAX_DAYS}")
    with shared_lock(data):
        policy(data)  # Never silently repair unsafe policy state.
        (data / "validation").mkdir(exist_ok=True, mode=0o700)
        write_json(data / "validation" / "retention-policy.json", {"version": 1, "days": days})
    return {"days": days}


def timestamp(value):
    try:
        parsed = dt.datetime.fromisoformat(value) if isinstance(value, str) and len(value) <= 64 else None
    except ValueError:
        parsed = None
    if parsed is None or parsed.utcoffset() is None:
        raise Denied("Smoke completion must be a timezone-aware timestamp")
    return parsed


@contextlib.contextmanager
def retention_apply_lock(data: Path):
    """Serialize expiry operations without holding the shared writer gate."""
    data = Path(data)
    path = data / "locks" / "smoke-retention-apply.lock"
    with contextlib.ExitStack() as stack:
        with shared_lock(data, blocking=False):
            try:
                info = path.lstat()
            except FileNotFoundError:
                pass
            else:
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or path.is_symlink()
                        or getattr(info, "st_reparse_tag", 0)):
                    raise Denied("Unsafe smoke retention apply lock file")
            # Open the persistent operation lock while shared path validation is
            # held; release the global gate before the long scan begins.
            stack.enter_context(lock(path, blocking=False))
        yield


def project_identity(path: Path):
    directory(path)
    info = path.lstat()
    return {"device": info.st_dev, "inode": info.st_ino}


@contextlib.contextmanager
def project_lifecycle_lock(data: Path, root: Path, expected_identity: dict):
    """Hold a managed root's lifecycle lock before its movable record lock.

    ``expected_identity`` is captured while enumerating ``data/projects``.
    Initialization and restore use the same per-name lock. Verify the root
    before opening its in-root lock so a missing/replaced path is not recreated;
    recheck after acquisition to fail closed on an unsupported replacement.
    Callers must not hold the machine-wide smoke lock while scanning.
    """
    data, root = Path(data), Path(root)
    if (root.parent != data / "projects" or not identifier(root.name)
            or not isinstance(expected_identity, dict)
            or set(expected_identity) != {"device", "inode"}
            or any(type(value) is not int or value < 0 for value in expected_identity.values())):
        raise Denied("Invalid managed project scan identity")
    directory(data)
    lock_directory = data / "locks"
    if not directory(lock_directory, optional=True):
        lock_directory.mkdir(exist_ok=True, mode=0o700)
        directory(lock_directory)
    with lock(lock_directory / f"init-{root.name}.lock", blocking=False):
        if project_identity(root) != expected_identity:
            raise Denied("Managed project changed during retention scan")
        directory(root / "locks", optional=True)
        yield


@contextlib.contextmanager
def project_scan_lock(data: Path, root: Path, expected_identity: dict):
    with project_lifecycle_lock(data, root, expected_identity):
        with project_record_lock(root, blocking=False):
            directory(root / "locks")
            if project_identity(root) != expected_identity:
                raise Denied("Managed project changed during retention scan")
            yield


def admit_retirement_candidates(data: Path, expected_identities: dict[str, dict], *,
                                budgets: Budgets | None = None,
                                expected_days: int | None = None,
                                metadata: Metadata | None = None) -> list[Path]:
    """Move age-qualified pairs to pending under the restore admission gate.

    Candidates come from a complete bounded plan that already validated their
    pair contents and existing quarantine state. Under the shared lock this
    rechecks identities, requires an empty quarantine (recovery must finish
    first), and performs only the admission renames. Restore takes the same lock
    around staged-reference validation and root publication. After admission,
    the caller scans every committed project under ``project_scan_lock``
    before any pending-to-committed deletion.
    """
    if metadata is not None:
        if Path(metadata.data) != Path(data):
            raise ValueError("Metadata belongs to a different smoke data directory")
        if budgets is not None and budgets != metadata.budgets:
            raise ValueError("Conflicting smoke retention budgets")
        budgets = metadata.budgets
    budgets = Budgets() if budgets is None else budgets
    metadata = metadata or Metadata(data, budgets=budgets)
    if (not isinstance(budgets, Budgets) or type(budgets.pairs) is not int
            or budgets.pairs < 1):
        raise ValueError("Smoke pair budget must be positive")
    if not isinstance(expected_identities, dict) or not 1 <= len(expected_identities) <= budgets.pairs:
        raise Denied("Smoke retirement admission requires a bounded nonempty candidate map")
    for smoke_id, identity in expected_identities.items():
        if not isinstance(smoke_id, str) or not SMOKE_ID.fullmatch(smoke_id):
            raise Denied("Invalid smoke pair ID")
        if (not isinstance(identity, dict) or set(identity) != {"device", "inode"}
                or any(type(value) is not int or value < 0 for value in identity.values())):
            raise Denied("Invalid smoke pair identity")
    directory(data)
    validation = data / "validation"
    directory(validation)
    pairs = validation / "pairs"
    directory(pairs)
    moved = []
    with shared_lock(data, blocking=False):
        if expected_days is not None and policy(data, metadata, fresh=True) != expected_days:
            raise Busy("Smoke retention policy changed before retirement admission")
        published_paths = entries(pairs, budgets.pairs)
        if any(not SMOKE_ID.fullmatch(path.name) for path in published_paths):
            raise Denied("Unknown published smoke pair")
        if entries(validation / "quarantine", budgets.pairs, optional=True):
            raise Busy("Smoke quarantine changed before retirement admission")
        published = {path.name: path for path in published_paths}
        for smoke_id in sorted(expected_identities):
            source = published.get(smoke_id)
            if source is None:
                raise Denied("Smoke retirement candidate is no longer published")
            if project_identity(source) != expected_identities[smoke_id]:
                raise Denied("Smoke pair changed before retirement admission")
        quarantine_root = validation / "quarantine"
        if not directory(quarantine_root, optional=True):
            quarantine_root.mkdir(mode=0o700)
            directory(quarantine_root)
            sync_dir(validation)
        for smoke_id in sorted(expected_identities):
            source = published[smoke_id]
            pending = quarantine_root / f"{smoke_id}.pending"
            os.rename(source, pending)
            moved.append(pending)
            if project_identity(pending) != expected_identities[smoke_id]:
                raise Denied("Smoke pair changed during retirement admission")
            sync_dir(pairs)
            sync_dir(quarantine_root)
    return moved


def _manifest(metadata: Metadata, smoke_id: str, pair: Path) -> dict:
    if not SMOKE_ID.fullmatch(smoke_id):
        raise Denied("Invalid smoke pair ID")
    manifest = metadata.read(pair / "manifest.json", 4096)
    if (set(manifest) != {"version", "smoke_id", "status", "completed_at", "report", "project"}
            or type(manifest["version"]) is not int or manifest["version"] != 1
            or manifest["smoke_id"] != smoke_id or manifest["status"] not in ("pass", "fail")):
        raise Denied("Unknown or incomplete smoke manifest")
    timestamp(manifest["completed_at"])
    binding = manifest["report"]
    if (not isinstance(binding, dict) or set(binding) != {"sha256", "bytes"}
            or type(binding["sha256"]) is not str or not re.fullmatch(r"[0-9a-f]{64}", binding["sha256"])
            or type(binding["bytes"]) is not int or not 1 <= binding["bytes"] <= 16 * 1024 * 1024):
        raise Denied("Invalid smoke report identity")
    project = manifest["project"]
    if project is not None and (not isinstance(project, dict) or set(project) != {"device", "inode"}
                                or any(type(v) is not int or v < 0 for v in project.values())):
        raise Denied("Invalid smoke project identity")
    return manifest


def _report(metadata: Metadata, smoke_id: str, pair: Path, manifest: dict) -> dict:
    binding = manifest["report"]
    report_path = (pair / "report.json").relative_to(metadata.data).as_posix()
    raw = safe_read(metadata.data, report_path, binding["bytes"])
    if report_path not in metadata.report_files:
        if metadata.report_bytes + len(raw) > metadata.budgets.report_bytes:
            raise LimitExceeded("Smoke retention report byte bound exceeded")
        metadata.report_bytes += len(raw)
        metadata.report_files.add(report_path)
    if len(raw) != binding["bytes"] or digest(raw) != binding["sha256"]:
        raise Denied("Smoke report identity mismatch")
    try:
        loads_finite(raw)  # Depth and finite-number guard before duplicate-key validation.
        def unique_report_keys(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("Duplicate report key")
                result[key] = value
            return result
        report = json.loads(raw, object_pairs_hook=unique_report_keys)
    except (ValueError, UnicodeError) as exc:
        raise Denied("Malformed smoke report") from exc
    if (not isinstance(report, dict) or report.get("status") != manifest["status"]
            or report.get("time") != manifest["completed_at"]
            or report.get("smoke_id") != smoke_id):
        raise Denied("Contradictory smoke pair")
    return report


def _pair_structure(metadata: Metadata, smoke_id: str, *, path: Path | None = None):
    if not isinstance(smoke_id, str) or not SMOKE_ID.fullmatch(smoke_id):
        raise Denied("Invalid smoke pair ID")
    pair = path or metadata.data / "validation" / "pairs" / smoke_id
    if not directory(pair, optional=True):
        raise Denied(f"Smoke pair {smoke_id} is not retained")
    names = {p.name for p in entries(pair, 4)}
    manifest = _manifest(metadata, smoke_id, pair)
    expected = {"manifest.json", "report.json"} | ({"project"} if manifest["project"] is not None else set())
    if names != expected:
        raise Denied("Smoke pair members do not match manifest")
    if manifest["project"] is not None and manifest["project"] != project_identity(pair / "project"):
        raise Denied("Smoke project identity mismatch")
    return pair, manifest


def read_pair(metadata: Metadata, smoke_id: str, *, path: Path | None = None):
    pair, manifest = _pair_structure(metadata, smoke_id, path=path)
    _report(metadata, smoke_id, pair, manifest)
    return manifest


def read_committed(metadata: Metadata, smoke_id: str, path: Path) -> dict | None:
    """Validate a committed deletion while its manifest marker remains last."""
    names = {p.name for p in entries(path, 3)}
    if not names:
        return None  # Crash after deleting the final member but before rmdir.
    if "manifest.json" not in names:
        raise Denied("Committed smoke quarantine lacks its commit marker")
    manifest = _manifest(metadata, smoke_id, path)
    allowed = {"manifest.json"}
    if manifest["project"] is not None:
        allowed.add("project")
    if "report.json" in names:
        allowed.add("report.json")
        _report(metadata, smoke_id, path, manifest)
    if not names.issubset(allowed):
        raise Denied("Unknown committed smoke quarantine member")
    if "project" in names and manifest["project"] != project_identity(path / "project"):
        raise Denied("Smoke project identity mismatch")
    return manifest


def _delete_committed(data: Path, path: Path, smoke_id: str, budgets: Budgets | None = None) -> None:
    """Resume only a validated commit; retain manifest.json until last."""
    read_committed(Metadata(data, budgets=budgets), smoke_id, path)
    names = {p.name for p in entries(path, 3)}
    if "project" in names:
        shutil.rmtree(path / "project")
        sync_dir(path)
    if "report.json" in names:
        (path / "report.json").unlink()
        sync_dir(path)
    if "manifest.json" in names:
        (path / "manifest.json").unlink()
        sync_dir(path)
    path.rmdir()
    sync_dir(path.parent)


def _remove_unpublished_stage(data: Path, stage: Path, staging: Path, project: Path | None,
                             project_identity_before: dict | None, project_moved: bool,
                             expected_files: dict[str, bytes]) -> None:
    """Restore this call's moved project and remove only its known stage files."""
    try:
        stage.lstat()
    except FileNotFoundError:
        if project_moved:
            raise Denied("Smoke staging disappeared before project restore") from None
        return
    directory(stage)
    names = {path.name for path in entries(stage, 4)}
    if project_moved:
        member = stage / "project"
        if (project is None or project_identity_before is None or "project" not in names
                or project_identity(member) != project_identity_before):
            raise Denied("Moved smoke project identity changed before restore")
        try:
            project.lstat()
        except FileNotFoundError:
            pass
        else:
            raise Denied("Smoke project restore destination already exists")
        os.rename(member, project)
        sync_dir(stage)
        sync_dir(project.parent)
        names.remove("project")
    elif "project" in names:
        raise Denied("Unexpected smoke project in staging")
    if not names.issubset(expected_files):
        raise Denied("Unknown smoke staging member")
    for name in sorted(names):
        path = stage / name
        expected = expected_files[name]
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or path.is_symlink()
                or getattr(info, "st_reparse_tag", 0) or info.st_size != len(expected)):
            raise Denied("Unsafe smoke staging member")
        raw = safe_read(data, path.relative_to(data).as_posix(), len(expected))
        if raw != expected:
            raise Denied("Smoke staging member changed before cleanup")
        path.unlink()
        sync_dir(stage)
    stage.rmdir()
    sync_dir(staging)


def publish(data: Path, smoke_id: str, report: dict, project: Path | None) -> dict:
    """Stage complete evidence, then publish with exactly one directory rename.

    Provider execution is complete before this call. Only the isolated source
    <data>/validation/smoke-runs/<id>[-<random>]/projects/smoke-<id> is accepted, never a
    managed project. Staging and pair publication share the retention lock; no
    in-tree lock handle is held across the rename because the scratch project is
    single-owner, written only by the calling smoke run before publication.
    """
    if not SMOKE_ID.fullmatch(smoke_id):
        raise Denied("Invalid smoke pair ID")
    if (not isinstance(report, dict) or report.get("status") not in ("pass", "fail")):
        raise Denied("Smoke report needs a terminal pass/fail status")
    timestamp(report.get("time"))
    directory(data)
    if project is not None:
        project = Path(project)
    destination = data / "validation" / "pairs" / smoke_id
    result = {**report, "smoke_id": smoke_id, "pair": str(destination),
              "evidence": str(destination / "project") if project else None,
              "report": str(destination / "report.json")}
    report_bytes = canonical(result)
    if len(report_bytes) > 16 * 1024 * 1024:
        raise LimitExceeded("Smoke report size bound exceeded")
    with shared_lock(data):
        validation = data / "validation"
        validation.mkdir(exist_ok=True, mode=0o700)
        directory(validation)
        staging = validation / "staging"
        staging.mkdir(exist_ok=True, mode=0o700)
        directory(staging)
        pairs = validation / "pairs"
        pairs.mkdir(exist_ok=True, mode=0o700)
        directory(pairs)
        sync_dir(validation)
        destination = pairs / smoke_id
        if destination.exists() or destination.is_symlink():
            raise Denied("Smoke pair already exists")
        quarantine = validation / "quarantine"
        if directory(quarantine, optional=True):
            for state in ("pending", "committed"):
                try:
                    (quarantine / f"{smoke_id}.{state}").lstat()
                except FileNotFoundError:
                    continue
                raise Denied("Smoke pair ID is reserved by quarantine recovery")
        stage = staging / smoke_id
        try:
            stage.lstat()
        except FileNotFoundError:
            pass
        else:
            raise Denied("Smoke staging ID already exists")
        project_identity_before = None
        if project is not None:
            scratch_root(data, smoke_id, project)
            directory(project.parent)
            directory(project)
            project_identity_before = project_identity(project)
        expected_files = {"report.json": report_bytes}
        stage_created = False
        project_moved = False
        published = False
        try:
            try:
                stage.mkdir(mode=0o700)
            except FileExistsError as exc:
                raise Denied("Smoke staging ID already exists") from exc
            stage_created = True
            write_json(stage / "report.json", result)
            raw_report = safe_read(data, (stage / "report.json").relative_to(data).as_posix(),
                                   16 * 1024 * 1024)
            manifest = {"version": 1, "smoke_id": smoke_id, "status": result["status"],
                        "completed_at": result["time"],
                        "report": {"sha256": digest(raw_report), "bytes": len(raw_report)},
                        "project": project_identity_before}
            manifest_bytes = canonical(manifest)
            expected_files["manifest.json"] = manifest_bytes
            write_json(stage / "manifest.json", manifest)
            sync_dir(stage)
            if project is not None:
                os.rename(project, stage / "project")
                project_moved = True
                sync_dir(project.parent)
            read_pair(Metadata(data), smoke_id, path=stage)
            os.rename(stage, destination)
            published = True
            sync_dir(staging)
            sync_dir(pairs)
        finally:
            if stage_created and not published:
                _remove_unpublished_stage(data, stage, staging, project, project_identity_before,
                                          project_moved, expected_files)
    return result


def _preflight(metadata, root, names, *, require_clean=False):
    """Bound enumeration before store replay (including permanent seed history)."""
    for name in names:
        if name in ("work-items", "queues/work_history"):
            # Queue authority: no runtime old history. A legacy directory
            # fails closed; the durable work_history queue is the only source.
            if (root / "work-items").exists():
                raise Denied("Legacy work-items/ directory requires stopped migration")
            from .work_items import HISTORY_QUEUE, _HISTORY_DECL, history_inventory
            if require_clean and (root / "queues" / "intent.json").exists():
                raise Denied("Unrecovered queue operation")
            inventory = history_inventory(root, {HISTORY_QUEUE: _HISTORY_DECL},
                                          name_limit=metadata.budgets.entries)
            metadata.entries += sum(len(ordinals) for ordinals in inventory.values())
            if inventory:
                # Queue bodies carry smoke references inside an encoded record
                # string, so the generic metadata reader cannot see them.
                # Any history forces full validation instead of the
                # no-reference fast path; empty history keeps legacy semantics.
                metadata.has_refs = True
            if metadata.entries + metadata.count > metadata.budgets.entries:
                raise LimitExceeded("Smoke reference store entry bound exceeded")
            continue
        base = root / name
        for path in entries(base, metadata.budgets.entries, optional=True):
            metadata.entries += 1
            if ATOMIC_TEMPORARY.fullmatch(path.name):
                # A writer's unpublished atomic file is not a store record.
                continue
            directory(path)
            for child in entries(path, 260):
                if ATOMIC_TEMPORARY.fullmatch(child.name):
                    if require_clean:
                        raise Denied("Unrecovered work-item temporary")
                    continue
                metadata.read(child)
            if metadata.entries + metadata.count > metadata.budgets.entries:
                raise LimitExceeded("Smoke reference store entry bound exceeded")


def _store_entries(base: Path, metadata: Metadata):
    """Yield committed record names, never a writer's atomic temporary."""
    return (path for path in entries(base, metadata.budgets.entries, optional=True)
            if not ATOMIC_TEMPORARY.fullmatch(path.name))


def native_owners(metadata: Metadata, root: Path, *, require_clean=False):
    """Yield live (owner, refs, wait_refs) from one bounded store replay."""
    from .ledger import Ledger
    from .snapshot import Snapshots
    from .work_item_retirement import project as retire_project
    from .work_items import WorkItems

    class ReferenceItems(WorkItems):
        def _retained_verification(self, verification, code_digest, scope_digest, snapshot_id):
            if isinstance(verification, dict) and isinstance(verification.get("receipt_id"), str):
                from .acceptance import object_name
                metadata.read(self.root / object_name(self.root, verification["receipt_id"]))
            return super()._retained_verification(verification, code_digest, scope_digest, snapshot_id)

    class ReferenceSnapshots(Snapshots):
        def get(self, snapshot_id):
            return self.validate_manifest(snapshot_id, metadata.read(self.root / "snapshots" / f"{snapshot_id}.json"))

    _preflight(metadata, root, ("queues/work_history",), require_clean=require_clean)
    snapshots = ReferenceSnapshots(root, excludes=(), max_file=2**63-1,
                                   max_bytes=2**63-1, max_files=metadata.budgets.entries,
                                   create_dirs=False)
    from .work_items import HISTORY_QUEUE, _HISTORY_DECL
    store = ReferenceItems(root, snapshots, Ledger(root),
                           queues={HISTORY_QUEUE: _HISTORY_DECL})
    for item_id, _, revisions in store._iter_items(recover=False):
        item = None
        retirement = {}
        for item in store._iter_chain(item_id, history_revisions=revisions,
                                      retirement=retirement):
            pass
        if item is None:
            raise Denied("Missing work-item chain")
        item = retire_project(item, retirement.get("record"))
        refs = validate_refs(item.get("smoke_refs", []))
        wait_refs = validate_refs((item.get("wait") or {}).get("smoke_refs", []))
        if item["status"] not in ("done", "dropped"):
            yield item_id, refs, wait_refs


def configured_providers(config):
    """Bind operator commands lazily: only a matching marker crosses the boundary."""
    from functools import partial
    return {name: partial(_command_owners, config, driver)
            for name, driver in getattr(config, "smoke_ownership", {}).items()}


def _command_owners(config, driver, metadata, root, *, restore_project=None):
    from .driver_tools import command_environment
    from .kernel import invoke
    projects = config.data / "projects"
    staging = config.data / "staging/projects"
    if restore_project is not None:
        if root.parent != staging or not root.name.startswith(".restore-"):
            raise Denied("Invalid smoke ownership restore stage")
        project = projects / identifier(restore_project)
    else:
        project = root
    if metadata.data != config.data or project.parent != projects:
        raise Denied("Smoke ownership outside configured projects")
    context = {"config_file": str(config.file), "project": identifier(project.name),
               "project_root": str(project), "provider": driver.name}
    if restore_project is not None:
        context["restore_stage"] = str(root)
    cwd = config.file.parent
    try:
        response = invoke(driver, {"context": context}, cwd=cwd,
                          env=command_environment(driver, cwd, projects, staging))
    except (ValueError, RuntimeError, OverflowError) as exc:
        raise Denied("Smoke ownership invocation failed") from exc
    if (response.keys() != {"context", "complete", "owners"}
            or response["context"] != context or response["complete"] is not True
            or not isinstance(response["owners"], list)):
        raise Denied("Invalid or incomplete smoke ownership response")
    seen = set()
    for row in response["owners"]:
        if not isinstance(row, dict) or row.keys() != {"item", "refs", "wait_refs"}:
            raise Denied("Invalid smoke owner")
        item = identifier(row["item"])
        if item in seen:
            raise Denied("Duplicate smoke owner")
        seen.add(item)
        yield item, row["refs"], row["wait_refs"]  # collect_refs validates and charges both.


def _marker_name(metadata: Metadata, root: Path, *, fresh=False):
    marker = root / "smoke-ownership.json"
    try:
        marker.lstat()
    except FileNotFoundError:
        return None
    record = metadata.read(marker, fresh=fresh)
    if (record.keys() != {"version", "provider"} or type(record["version"]) is not int
            or record["version"] != 1):
        raise Denied("Invalid smoke ownership marker")
    return identifier(record["provider"])


def _owner_provider(metadata: Metadata, root: Path, providers=None):
    name = _marker_name(metadata, root)
    if name is None:
        return native_owners
    provider = providers.get(name) if providers is not None else None
    if not callable(provider):
        raise Denied("Unavailable smoke ownership provider")
    return provider


def collect_refs(metadata: Metadata, pairs: dict, *, roots=None,
                 ref_count: list[int] | None = None, on_live=None, providers=None) -> set:
    """Collect live pins, charging occurrences to an optional shared ``[count]``.

    Omission starts a fresh count. Share the accumulator across per-root calls
    with the same budgets; charges remain consumed if a scan fails.
    Optional on_live(root, item_id, refs, wait_refs) observes validated owners,
    including items without pins. Discard observations on failure.
    """
    explicit_roots = roots is not None
    roots = (entries(metadata.data / "projects", metadata.budgets.projects, optional=True)
             if roots is None else roots)
    pinned = set()
    ref_count = [0] if ref_count is None else ref_count

    for root in roots:
        if not explicit_roots:
            identifier(root.name)
        directory(root)
        provider = _owner_provider(metadata, root, providers)
        pinned.update(_owner_refs(metadata, root, provider(metadata, root), ref_count, pairs, on_live))
    return pinned


def _owner_refs(metadata, root, owners, ref_count, pairs=None, on_live=None):
    pinned = set()

    def add(refs):
        validate_refs(refs)
        ref_count[0] += len(refs)
        if ref_count[0] > metadata.budgets.refs:
            raise LimitExceeded("Smoke live reference bound exceeded")
        if pairs is not None and any(ref not in pairs for ref in refs):
            raise Denied("Live smoke reference has no complete pair")
        pinned.update(refs)

    for item_id, refs, wait_refs in owners:
        add(refs)
        add(wait_refs)
        if on_live is not None:
            on_live(root, item_id, refs, wait_refs)
    return pinned


def plan(data: Path, days: int, moment: dt.datetime, pending=(), metadata: Metadata | None = None,
         *, providers=None):
    metadata = metadata or Metadata(data)
    pairs = {}
    for path in entries(data / "validation" / "pairs", metadata.budgets.pairs, optional=True):
        if not SMOKE_ID.fullmatch(path.name):
            raise Denied("Unknown smoke pair entry")
        pairs[path.name] = read_pair(metadata, path.name)
    published = set(pairs)
    pairs.update(pending)
    if len(pairs) > metadata.budgets.pairs:
        raise LimitExceeded("Smoke pair bound exceeded including pending recovery")
    pinned = collect_refs(metadata, pairs, providers=providers)
    cutoff = moment - dt.timedelta(days=days)
    candidates = [key for key, manifest in pairs.items()
                  if key in published and key not in pinned and timestamp(manifest["completed_at"]) < cutoff]
    return {"candidates": candidates, "pinned": sorted(pinned),
            "metadata_bytes": metadata.bytes, "report_bytes": metadata.report_bytes}


def quarantine(data: Path, metadata: Metadata | None = None):
    metadata = metadata or Metadata(data)
    directory(data / "validation" / "pairs", optional=True)
    result = []
    seen = set()
    pending = {}
    for path in entries(data / "validation" / "quarantine", metadata.budgets.pairs, optional=True):
        parts = path.name.split(".")
        if len(parts) != 2 or not SMOKE_ID.fullmatch(parts[0]) or parts[1] not in ("pending", "committed"):
            raise Denied("Unknown smoke quarantine state")
        if parts[0] in seen:
            raise Denied("Contradictory smoke quarantine states")
        seen.add(parts[0])
        directory(path)
        # Pending is whole; committed keeps a validated manifest marker until
        # its final member is removed, so unknown leftovers fail closed.
        if parts[1] == "pending":
            pending[parts[0]] = read_pair(metadata, parts[0], path=path)
        else:
            read_committed(metadata, parts[0], path)
        target = data / "validation" / "pairs" / parts[0]
        if target.exists() or target.is_symlink():
            raise Denied("Quarantine conflicts with published pair")
        result.append((path, parts[0], parts[1]))
    return result, pending


def audit_rows(data: Path, metadata: Metadata | None = None):
    metadata = metadata or Metadata(data)
    path = data / "validation" / "retention-audit.json"
    try:
        path.lstat()
    except FileNotFoundError:
        rows = []
    else:
        record = metadata.read(path, 65536)
        rows = record.get("events")
        if set(record) != {"version", "events"} or type(record["version"]) is not int or record["version"] != 1 or not isinstance(rows, list) or len(rows) > AUDIT_LIMIT:
            raise Denied("Malformed smoke maintenance audit")
    for row in rows:
        if (not isinstance(row, dict) or set(row) != {"smoke_id", "action", "at"}
                or not isinstance(row["smoke_id"], str) or not SMOKE_ID.fullmatch(row["smoke_id"])
                or row["action"] not in ("rollback", "recovered-deletion", "deleted")):
            raise Denied("Malformed smoke maintenance audit entry")
        timestamp(row["at"])
    return rows


def audit(data: Path, smoke_id: str, action: str):
    rows = audit_rows(data)
    path = data / "validation" / "retention-audit.json"
    write_json(path, {"version": 1, "events": (rows + [{"smoke_id": smoke_id, "action": action, "at": now()}])[-AUDIT_LIMIT:]})


def run(data: Path, *, apply=False, moment=None, budgets: Budgets | None = None,
        providers=None) -> dict:
    """Only marked roots use the trusted providers mapping, keyed by identifier.

    Each provider(metadata, root) must exhaust all live owners or refuse.

    Apply holds lifecycle and record locks during enumeration; preview is
    advisory. Providers must bound their reads and raise Denied on bad data
    or Busy on contention so admission can be rolled back.
    """
    moment = moment or dt.datetime.now(dt.timezone.utc)
    timestamp(moment.isoformat())
    if not apply:
        return _run_locked(data, apply=False, moment=moment, budgets=budgets, providers=providers)
    with retention_apply_lock(data):
        return _run_locked(data, apply=True, moment=moment, budgets=budgets, providers=providers)


def _rollback_pending(data: Path, smoke_ids: list[str], identities: dict[str, dict]) -> None:
    """Restore an admitted but uncommitted batch; failure leaves normal recovery state."""
    if not smoke_ids:
        return
    validation = data / "validation"
    pairs = validation / "pairs"
    quarantine_root = validation / "quarantine"
    with shared_lock(data, blocking=False):
        moved = []
        failures = []
        for smoke_id in smoke_ids:
            pending = quarantine_root / f"{smoke_id}.pending"
            target = pairs / smoke_id
            committed = quarantine_root / f"{smoke_id}.committed"
            try:
                pending.lstat()
                pending_exists = True
            except FileNotFoundError:
                pending_exists = False
            try:
                target.lstat()
                target_exists = True
            except FileNotFoundError:
                target_exists = False
            try:
                committed.lstat()
                committed_exists = True
            except FileNotFoundError:
                committed_exists = False
            try:
                if pending_exists and project_identity(pending) != identities[smoke_id]:
                    raise Denied("Pending smoke pair changed before rollback")
                if target_exists and project_identity(target) != identities[smoke_id]:
                    raise Denied("Published smoke pair changed before rollback")
                if committed_exists and project_identity(committed) != identities[smoke_id]:
                    raise Denied("Committed smoke pair changed before rollback")
                if pending_exists:
                    if target_exists or committed_exists:
                        raise Denied("Smoke pair rollback state is ambiguous")
                    moved.append(smoke_id)
                elif target_exists and committed_exists:
                    raise Denied("Smoke pair rollback state is ambiguous")
                elif not target_exists and not committed_exists:
                    raise Denied("Smoke pair disappeared before rollback")
                # A published pair was not admitted or was already restored; a
                # committed pair crossed the irreversible boundary and stays so.
            except (OSError, Denied) as exc:
                failures.append(exc)
        for smoke_id in moved:
            try:
                os.rename(quarantine_root / f"{smoke_id}.pending", pairs / smoke_id)
                sync_dir(quarantine_root)
                sync_dir(pairs)
            except (OSError, Denied) as exc:
                failures.append(exc)
        if failures:
            raise failures[0]


def _recover_locked(data: Path, recovery, metadata: Metadata, result: dict) -> None:
    """Finish prior quarantine state while the caller holds shared_lock."""
    for path, smoke_id, state in recovery:
        if state == "pending":
            os.rename(path, data / "validation" / "pairs" / smoke_id)
            sync_dir(path.parent)
            sync_dir(data / "validation" / "pairs")
            action = "rollback"
        else:
            _delete_committed(data, path, smoke_id, metadata.budgets)
            action = "recovered-deletion"
        result["recovered"].append(smoke_id)
        audit(data, smoke_id, action)


def _scan_refs_by_project(data: Path, metadata: Metadata, pairs: dict, *, providers=None) -> set:
    """Scan one root at a time; a busy project's record lock refuses the pass."""
    roots = entries(data / "projects", metadata.budgets.projects, optional=True)
    pinned = set()
    ref_count = [0]
    for root in roots:
        identity = project_identity(root)
        with project_scan_lock(data, root, identity):
            pinned.update(collect_refs(metadata, pairs, roots=[root], ref_count=ref_count,
                                       providers=providers))
    return pinned


def _run_apply(data: Path, *, moment: dt.datetime, budgets: Budgets | None = None,
               providers=None, automatic: bool = False) -> dict:
    metadata = Metadata(data, budgets=budgets)
    result = {"days": 31, "apply": True, "candidates": [], "pinned": [],
              "recovery": [], "retired": [], "recovered": []}
    # Read policy/recovery and snapshot pair identities under the gate. Expensive
    # project metadata is scanned later under each project's own lifecycle and
    # record locks, with no shared lock held.
    with shared_lock(data, blocking=False):
        days = policy(data, metadata)
        recovery, pairs = quarantine(data, metadata)
        result.update(days=days, recovery=[path.name for path, _, _ in recovery])
        audit_rows(data, metadata)
        if recovery:
            try:
                _recover_locked(data, recovery, metadata, result)
            except (OSError, Denied, LimitExceeded) as exc:
                result.update(complete=False, error=type(exc).__name__)
                return bounded_result(result)
        if not days:
            result.update(metadata_bytes=metadata.bytes, report_bytes=metadata.report_bytes,
                          complete=True)
            return bounded_result(result)
        pairs_dir = data / "validation" / "pairs"
        pair_paths = entries(pairs_dir, metadata.budgets.pairs, optional=True)
        pair_identities = {}
        for path in pair_paths:
            if not SMOKE_ID.fullmatch(path.name):
                raise Denied("Unknown smoke pair entry")
            pair_identities[path.name] = project_identity(path)

    # Existing pending items were rolled back by recovery and are deliberately
    # not newly expired in this invocation, matching the previous apply pass.
    cutoff = moment - dt.timedelta(days=days)
    age_candidates = []
    try:
        for path in pair_paths:
            if path.name in pairs:
                continue
            _, manifest = _pair_structure(metadata, path.name, path=path)
            pairs[path.name] = manifest
            eligible = timestamp(manifest["completed_at"]) < cutoff
            if eligible or not automatic:
                _report(metadata, path.name, path, manifest)
            else:
                # Pin a regular, single-link file without consuming payload bytes.
                name = (path / "report.json").relative_to(data).as_posix()
                size = manifest["report"]["bytes"]
                actual = safe_read_stream(data, name, size, lambda stream: os.fstat(stream.fileno()).st_size)
                if actual != size:
                    raise Denied("Smoke report size mismatch")
            if eligible:
                age_candidates.append(path.name)
        if age_candidates:
            identities = {smoke_id: pair_identities[smoke_id] for smoke_id in age_candidates}
            admit_retirement_candidates(data, identities, budgets=metadata.budgets,
                                        expected_days=days, metadata=metadata)
        # Only manual callers need the pin inventory when nothing can retire.
        pinned = (set() if automatic and not age_candidates else
                  _scan_refs_by_project(data, metadata, pairs, providers=providers))
    except (OSError, Busy, Denied, LimitExceeded):
        try:
            _rollback_pending(data, age_candidates, pair_identities)
        except Busy:
            raise
        except (OSError, Denied, LimitExceeded):
            pass  # A later apply replays and rolls back recognized pending entries.
        raise

    retiring = [smoke_id for smoke_id in age_candidates if smoke_id not in pinned]
    pinned_candidates = [smoke_id for smoke_id in age_candidates if smoke_id in pinned]
    try:
        _rollback_pending(data, pinned_candidates, pair_identities)
    except Busy:
        raise
    except (OSError, Denied, LimitExceeded) as exc:
        result.update(candidates=retiring, pinned=sorted(pinned), metadata_bytes=metadata.bytes,
                      report_bytes=metadata.report_bytes, complete=False,
                      error=type(exc).__name__, failed_id=pinned_candidates[0])
        return bounded_result(result)

    result.update(candidates=retiring, pinned=sorted(pinned), metadata_bytes=metadata.bytes,
                  report_bytes=metadata.report_bytes)
    qroot = data / "validation" / "quarantine"
    try:
        for smoke_id in retiring:
            with shared_lock(data, blocking=False):
                if policy(data, metadata, fresh=True) != days:
                    raise Busy("Smoke retention policy changed during apply")
                pending = qroot / f"{smoke_id}.pending"
                committed = qroot / f"{smoke_id}.committed"
                if project_identity(pending) != pair_identities[smoke_id]:
                    raise Denied("Pending smoke pair changed before commit")
                os.rename(pending, committed)
                sync_dir(qroot)
                _delete_committed(data, committed, smoke_id, metadata.budgets)
                result["retired"].append(smoke_id)
                audit(data, smoke_id, "deleted")
    except (OSError, Busy, Denied, LimitExceeded) as exc:
        remaining = [smoke_id for smoke_id in retiring if smoke_id not in result["retired"]]
        try:
            _rollback_pending(data, remaining, pair_identities)
        except Busy:
            raise
        except (OSError, Denied, LimitExceeded):
            pass
        if isinstance(exc, Busy):
            raise
        result.update(complete=False, error=type(exc).__name__, failed_id=smoke_id,
                      metadata_bytes=metadata.bytes, report_bytes=metadata.report_bytes)
        return bounded_result(result)
    result.update(complete=True, metadata_bytes=metadata.bytes, report_bytes=metadata.report_bytes)
    return bounded_result(result)


def _run_locked(data: Path, *, apply: bool, moment: dt.datetime,
                budgets: Budgets | None = None, providers=None,
                automatic: bool = False) -> dict:
    """Apply the two-phase admission protocol or produce an advisory preview."""
    if apply:
        return _run_apply(data, moment=moment, budgets=budgets, providers=providers,
                           automatic=automatic)
    metadata = Metadata(data, budgets=budgets)
    days = policy(data, metadata)
    recovery, pending = quarantine(data, metadata)
    result = {"days": days, "apply": False, "candidates": [], "pinned": [],
              "recovery": [p.name for p, _, _ in recovery], "retired": [], "recovered": []}
    if days:
        result.update(plan(data, days, moment, pending, metadata, providers=providers))
    audit_rows(data, metadata)
    return bounded_result(result)

def bounded_result(result):
    """Plans remain complete internally; CLI samples never exceed 100 IDs/list."""
    for field in ("candidates", "pinned", "recovery", "retired", "recovered"):
        values = result[field]
        result[field + "_total"] = len(values)
        result[field + "_digest"] = digest(canonical(values))
        result[field] = values[:100]
    return result


#: Default automatic shared-smoke cadence (seconds) when configuration
#: omits the policy; the validated ``[limits]`` value normally applies.
AUTOMATIC_SMOKE_RETENTION_INTERVAL_DEFAULT = 86400
#: Maximum automatic shared-smoke cadence (31 days, mirroring run retention).
AUTOMATIC_SMOKE_RETENTION_INTERVAL_MAX = 2678400
#: Bound on the automatic shared-smoke due-state file; larger state is unavailable.
_AUTOMATIC_SMOKE_RETENTION_STATE_BYTES = 4096


def _automatic_smoke_due(data: Path, instant: int, interval: int) -> bool:
    """Bounded, no-follow due-state read; malformed state refuses the sweep."""
    parent = data / "maintenance"
    if not directory(parent, optional=True):
        return True
    path = parent / "automatic-smoke-retention.json"
    try:
        path.lstat()
    except FileNotFoundError:
        return True
    record = Metadata(data).read(path, _AUTOMATIC_SMOKE_RETENTION_STATE_BYTES)
    valid = (type(record.get("checked_at")) is int
             and 0 <= record["checked_at"] <= instant)
    if record.get("status") == "completed":
        valid = (valid and set(record) == {"checked_at", "status", "days", "retired_total", "recovered_total"}
                 and type(record.get("days")) is int and 0 <= record["days"] <= MAX_DAYS
                 and all(type(record.get(k)) is int and 0 <= record[k] <= TOML_INTEGER_MAX
                         for k in ("retired_total", "recovered_total")))
    elif record.get("status") == "refused":
        valid = (valid and set(record) == {"checked_at", "status", "error"}
                 and isinstance(record.get("error"), str)
                 and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", record["error"]) is not None)
    else:
        valid = False
    if not valid:
        raise Denied("Invalid automatic smoke retention record")
    return instant - record["checked_at"] >= interval


def maintain_automatic_smoke_retention(project) -> dict:
    """Best-effort global cadence; call before any project execution locks.

    With expiry enabled, automatic sweeps check structure and report size
    for fresh published pairs. Age candidates, quarantine recovery and
    manual scans retain full payload checks. With no candidates we skip the
    per-project reference scan after recovery/validation; manual apply still
    reports pins when expiry is enabled. The nonblocking apply
    lock serializes cadence and manual sweeps. Short
    shared gates protect pair admission/commit; project record scans are
    nonblocking. Busy does not consume the cadence. Only a due attempt writes a bounded
    result; refused plans consume the interval to avoid repeated costly scans.
    Unsafe state refuses before expiry. Unexpected failures also stay local to
    maintenance, never swallowing process cancellation (BaseException).
    """
    try:
        interval = getattr(project.config.limits, "automatic_smoke_retention_interval_seconds",
                           AUTOMATIC_SMOKE_RETENTION_INTERVAL_DEFAULT)
        if type(interval) is not int or not 0 <= interval <= AUTOMATIC_SMOKE_RETENTION_INTERVAL_MAX:
            return {"status": "unavailable"}
        if interval == 0:
            return {"status": "disabled"}
        budgets = Budgets.from_limits(project.config.limits)
        data = Path(project.config.data)
        directory(data)  # Validate before any path-following lock/directory creation.
        instant = int(time.time())
        if not _automatic_smoke_due(data, instant, interval):
            return {"status": "not-due"}
        with lock_diagnostics.operation("write"), retention_apply_lock(data):
            # Another project may have run since the fast check.
            instant = int(time.time())
            if not _automatic_smoke_due(data, instant, interval):
                return {"status": "not-due"}
            parent = data / "maintenance"
            parent.mkdir(exist_ok=True, mode=0o700)
            directory(parent)
            result = {"checked_at": instant, "status": "refused"}
            try:
                outcome = _run_locked(data, apply=True,
                                      moment=dt.datetime.now(dt.timezone.utc), budgets=budgets,
                                      providers=configured_providers(project.config),
                                      automatic=True)
                if outcome.get("complete") is True:
                    result.update(status="completed", days=outcome["days"],
                                  retired_total=outcome["retired_total"],
                                  recovered_total=outcome["recovered_total"])
                else:
                    result["error"] = outcome["error"]
            except Busy:
                return {"status": "busy"}
            except Exception as exc:
                result["error"] = type(exc).__name__[:64]
            # Never follow linked parents/targets, including swaps after the due read.
            safe_write(data, "maintenance/automatic-smoke-retention.json", canonical(result))
            return result
    except Busy:
        return {"status": "busy"}
    except Exception:
        return {"status": "unavailable"}


@contextlib.contextmanager
def restore_admission(config, root, project, provider):
    """Scan private staged ownership before locking pairs through publication."""
    budgets = Budgets.from_limits(config.limits)
    if provider is None:
        with shared_lock(config.data, blocking=False):
            validate_restored_refs(config.data, root, budgets=budgets)
            yield
        return
    driver = config.smoke_ownership.get(identifier(provider))
    if driver is None:
        raise Denied("Unavailable smoke ownership provider")
    metadata = Metadata(config.data, budgets=budgets)
    if _marker_name(metadata, root) != provider:
        raise Denied("Missing or mismatched smoke ownership marker")
    owners = _command_owners(config, driver, metadata, root, restore_project=project)
    pins = _owner_refs(metadata, root, owners, [0])
    if _marker_name(metadata, root, fresh=True) != provider:
        raise Denied("Smoke ownership marker changed during restore")
    with shared_lock(config.data, blocking=False):
        if len(pins) > budgets.pairs:
            raise LimitExceeded("Smoke pair bound exceeded")
        for pin in sorted(pins):
            read_pair(metadata, pin)
        yield


def validate_restored_refs(data: Path, root: Path, *, budgets: Budgets | None = None):
    """Caller holds the global lock through publication of the restored root."""
    metadata = Metadata(data, budgets=budgets)
    _owner_provider(metadata, root)  # Native restore accepts only unmarked roots.
    _preflight(metadata, root, ("queues/work_history",))
    # Importing no smoke references must not change legacy restore semantics
    # (notably identity-only tombstones whose bodies predate archival). Such
    # incomplete state still refuses any later global expiry scan.
    if not metadata.has_refs:
        return
    pairs = {path.name: read_pair(metadata, path.name)
             for path in entries(data / "validation/pairs", metadata.budgets.pairs, optional=True)}
    collect_refs(metadata, pairs, roots=[root])
