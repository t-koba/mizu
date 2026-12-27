"""Content-addressed, coherent views; never expose a moving worktree to readers."""
from __future__ import annotations

from collections import OrderedDict
from copy import deepcopy
import difflib
import fnmatch
from functools import lru_cache
import itertools
import os
import re
import stat
import threading
from pathlib import Path


from . import platform as _platform
from .config import outcome_effects, recorded_finish_effects
from .errors import CaptureLimitExceeded, Denied, LimitExceeded, SnapshotConflict
from .fs import DIGEST, ID, PREVIEW_BYTES, PRIVATE_EVIDENCE_TREES, atomic_write, canonical, digest, lock, mkdir, now, publish_pointer, read_json, safe_read, safe_read_info, safe_read_stream, sync_dir, write_json, relative_parts
from .distribution import is_private_name
from .startup import HOST_STATE_FILES
from .snapshot_manifest import decoded_path_limit, file_member_limit, read_manifest


POINTER_BYTES = 64 * 1024


def pointer_at(root, *, optional=False):
    """One bounded publication generation. Only initialization permits absence."""
    missing = object()
    pointer = read_json(root / "current.json", missing, max_bytes=POINTER_BYTES)
    if pointer is missing:
        if optional:
            return None
        raise Denied("No published snapshot")
    if (not isinstance(pointer, dict) or not isinstance(pointer.get("history"), str)
            or not DIGEST.fullmatch(pointer["history"])):
        raise Denied("Publication pointer requires a history generation")
    snapshot_id = pointer.get("snapshot")
    if not isinstance(snapshot_id, str) or not DIGEST.fullmatch(snapshot_id):
        raise Denied("Invalid snapshot ID")
    return pointer


def _validate_record_fields(record: dict, codec) -> None:
    if "parent" not in record:
        raise Denied("Missing parent snapshot ID")
    parent = record["parent"]
    if parent is not None and (not isinstance(parent, str) or not DIGEST.fullmatch(parent)):
        raise Denied("Invalid parent snapshot ID")
    fact = record.get("ancestry")
    if (not isinstance(fact, dict) or set(fact) != {"depth", "up"}
            or type(fact["depth"]) is not int or fact["depth"] < 0
            or not isinstance(fact["up"], list)):
        raise Denied("Invalid snapshot ancestry")
    depth, up = fact["depth"], fact["up"]
    # Retained tables can predate a change to the configured write/read budget.
    if ((depth == 0) != (parent is None) or len(up) > depth.bit_length()
            or (parent is not None and (not up or up[0] != parent))
            or any(not isinstance(sid, str) or not DIGEST.fullmatch(sid) for sid in up)):
        raise Denied("Invalid snapshot ancestry")
    if "next_step" in record or "progress" in record:
        if codec is None:
            raise Denied("Snapshot validation requires a deployment codec")
    if "next_step" in record:
        codec.validate_next_step(record["next_step"])
    if "progress" in record:
        codec.validate_progress(record["progress"], writer=True)
    recorded_finish_effects(record)


class SnapshotNotDescendant(Denied):
    """Validated strict-negative ancestry, not missing or uncertain evidence."""


class SnapshotProofWindow(Denied):
    """A lift proof exceeds the bit or hop budget of one window."""


_CURRENT_PARENT = object()
_PATH_VALIDATION_CACHE_LIMIT = 256


@lru_cache(maxsize=16)
def _exclude_matcher(excludes):
    # Combine the exact fnmatchcase translations once per policy, not once per
    # path component and pattern. The bounded cache holds no workspace names.
    return re.compile("|".join(fnmatch.translate(p) for p in excludes)).match if excludes else lambda _: False


#: Bounds for the persisted consecutive-missing-finish streak (fail-closed read).
MAX_MISSING_FINISH_STREAK = 1073741824


def missing_finish_streak(health: dict | None) -> int:
    """Validated consecutive-missing-finish streak, or 0 for absent/invalid."""
    try:
        if not isinstance(health, dict):
            return 0
        streak = health.get("consecutive_missing_finish", 0)
        if type(streak) is not int or not 0 <= streak <= MAX_MISSING_FINISH_STREAK:
            return 0
        return streak
    except Exception:
        return 0


def open_store(root: Path, config, *, create_dirs: bool = True) -> "Snapshots":
    """Build a Snapshots view with the operator's limits. Single construction site."""
    limits = config.limits
    return Snapshots(root, excludes=config.exclude, max_file=limits.file_bytes,
                     max_bytes=limits.snapshot_bytes, max_files=limits.snapshot_files,
                     history_index=limits.history_index, create_dirs=create_dirs, config=config,
                     projection=config.workspace_projection, codec=config.deployment)


class SnapshotSelection:
    """Compact immutable facts for discovery, never evidence of current retention.

    A scan carries forward only facts it still uses. A content ID cannot
    acquire different ancestry or a different digest. Readers acting on a
    selected result still validate its manifests through the store.
    """
    def __init__(self, snapshots, previous):
        self.snapshots = snapshots
        self.root = snapshots.root
        self.previous = previous
        self.used = {}
        self.walks = {}

    def binding(self, sid):
        if sid not in self.used:
            fact = self.previous.get(sid)
            if fact is None:
                record = self.snapshots.get(sid)
                fact = {key: record[key] for key in ('id', 'code_digest', 'ancestry')}
            self.used[sid] = fact
        return self.used[sid]

    def distance(self, anchor, sid):
        if anchor not in self.walks:
            self.walks[anchor] = self.snapshots._descendant_distance_from(
                anchor, load_record=self.binding)
        return self.walks[anchor](sid)


class Snapshots:
    def __init__(self, root: Path, *, excludes: tuple[str, ...], max_file: int,
                 max_bytes: int, max_files: int, history_index: int = 128,
                 create_dirs: bool = True, config=None, projection=None, codec=None):
        self.projection = projection
        self.config = config
        self.codec = codec
        self.root = root
        self.excludes = excludes
        self.max_file, self.max_bytes, self.max_files = max_file, max_bytes, max_files
        self.history_index = history_index
        # Snapshot IDs bind the exact immutable path list. The path-policy walk
        # and the validated immutable record are each reused only while the
        # manifest's stat identity is unchanged; a replaced or modified file is
        # read and verified again before either result can be reused.
        self._path_validation_cache = OrderedDict()
        self._path_validation_lock = threading.Lock()
        # Binding facts (id + code digest) and full get() records are witnessed
        # by the manifest file's stat identity and bounded like the path cache.
        self._binding_cache = OrderedDict()
        self._record_cache = OrderedDict()
        if create_dirs:
            mkdir(root / "objects")
            mkdir(root / "snapshots")

    @staticmethod
    def _private_evidence(name: str) -> bool:
        """Whether a directory path is a tree reserved for private evidence.

        The product reserves these names for regenerable, never-committed
        receipts. A capture leaves the whole tree out, so a regenerated
        receipt neither enters a published snapshot nor moves the tree's
        identity. The rule belongs to the product, not to the operator's
        exclusion list, so it holds whatever the operator configured.
        """
        return name.split("/")[-1] in PRIVATE_EVIDENCE_TREES

    @staticmethod
    def _host_state(name: str) -> bool:
        """Whether a workspace path is the product's own host state.

        The per-engine start-up record and its lock hold one host's
        measurements, not the product's source. A capture leaves them
        out, so a published tree never carries a per-host record and a
        regenerated measurement never moves the tree's identity. The rule
        belongs to the product, so it holds whatever the operator
        configured.
        """
        return name.rsplit("/", 1)[-1] in HOST_STATE_FILES

    @staticmethod
    def _private(name: str) -> bool:
        """Whether a workspace path names a product-private file or directory.

        The product treats these names as secrets or per-installation state
        (see ``mizu.distribution.is_private_name``). A capture leaves them
        out whatever the operator configured, so a published tree never
        carries them and a regenerated value never moves the tree's identity.
        """
        return is_private_name(name.rsplit("/", 1)[-1])

    def reserved_path(self, name: str) -> bool:
        return self.projection is not None and self.projection.reserved_path(name)

    def excluded(self, name: str) -> bool:
        return self.reserved_path(name) or self._excluded_by_pattern(name)

    def _excluded_by_pattern(self, name: str) -> bool:
        match = _exclude_matcher(tuple(self.excludes))
        return any(match(part) for part in name.split("/"))

    def check_bounds(self, workspace: Path) -> None:
        """Fail with the offending paths when the workspace cannot be captured.

        This is the cheap precondition the finish path uses: it walks the
        same paths as a capture and applies the same limits, but reads no
        file content, so the writer learns which file is too large while it
        can still remove or ignore it. The capture stays authoritative.

        Failure: ``LimitExceeded`` naming the path and the size, or the
        count, that tripped the bound.
        """
        files: dict[str, dict] = {}
        skipped: list[str] = []
        reserved: list[str] = []
        if _platform.HAS_OPENAT and _platform.HAS_DIR_FD:
            self._capture_openat(workspace, files, skipped, reserved, 0, bounds_only=True)
        else:
            self._capture_portable(workspace, files, skipped, reserved, 0, bounds_only=True)

    def capture_files(self, workspace: Path, *, persist: bool = True,
                      exclude_dirs: tuple[str, ...] = ()) -> dict:
        """Capture the manifest; persist=False only inspects, without storing objects.

        exclude_dirs prunes exact workspace-relative directory paths, not
        matching basenames elsewhere in the source tree.
        """
        files: dict[str, dict] = {}
        skipped: list[str] = []
        reserved: list[str] = []
        total = 0
        if _platform.HAS_OPENAT and _platform.HAS_DIR_FD:
            result = self._capture_openat(workspace, files, skipped, reserved, total, persist=persist,
                                          exclude_dirs=exclude_dirs)
        else:
            result = self._capture_portable(workspace, files, skipped, reserved, total, persist=persist,
                                           exclude_dirs=exclude_dirs)
        if persist and (self.root / "objects").is_dir():
            # Every object kept its data durable on write; one sync of the
            # objects directory makes all their entries durable before any
            # record refers to them, and commits the metadata updates of the
            # reads that found them already stored.
            sync_dir(self.root / "objects")
        return result

    def _capture_openat(self, workspace: Path, files: dict, skipped: list, reserved: list,
                        total: int, *, bounds_only: bool = False, persist: bool = True,
                        exclude_dirs: tuple[str, ...] = ()) -> dict:
        # fwalk does not traverse symlink directories; safe_read pins each component.
        for directory, dirs, names, directory_fd in os.fwalk(workspace, follow_symlinks=False):
            relative = Path(directory).relative_to(workspace)
            visible_dirs = []
            for d in sorted(dirs):
                rel = (relative / d).as_posix()
                if self.reserved_path(rel):
                    if stat.S_ISLNK(os.stat(d, dir_fd=directory_fd, follow_symlinks=False).st_mode):
                        reserved.append(rel)
                    else:
                        visible_dirs.append(d)
                    continue
                if rel in exclude_dirs or self._excluded_by_pattern(rel) or self._private_evidence(rel) or self._private(rel):
                    continue
                if stat.S_ISLNK(os.stat(d, dir_fd=directory_fd, follow_symlinks=False).st_mode):
                    skipped.append(rel)
                else:
                    visible_dirs.append(d)
            dirs[:] = visible_dirs
            for name in sorted(names):
                path = (relative / name).as_posix()
                if self.reserved_path(path):
                    reserved.append(path)
                    continue
                if self._excluded_by_pattern(path) or self._host_state(path) or self._private(path):
                    continue
                info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    skipped.append(path)
                    continue
                total = self._capture_file(workspace, path, files, total, info.st_size,
                                           bounds_only=bounds_only, persist=persist)
        return {"files": files, "code_digest": digest(canonical(files)), "skipped": skipped,
                "reserved": reserved, "bytes": total}

    def _capture_portable(self, workspace: Path, files: dict, skipped: list, reserved: list,
                          total: int, *, bounds_only: bool = False, persist: bool = True,
                          exclude_dirs: tuple[str, ...] = ()) -> dict:
        # Fallback where openat/dir_fd is unavailable: walk without following
        # links, refuse any symlink, and read through the same safe_read path.
        for directory, dirs, names in os.walk(workspace, followlinks=False):
            relative = Path(directory).relative_to(workspace)
            visible_dirs = []
            for d in sorted(dirs):
                rel = (relative / d).as_posix()
                full = Path(directory) / d
                if self.reserved_path(rel):
                    if full.is_symlink() or bool(getattr(full.lstat(), "st_file_attributes", 0) & 0x400):
                        reserved.append(rel)
                    else:
                        visible_dirs.append(d)
                    continue
                if rel in exclude_dirs or self._excluded_by_pattern(rel) or self._private_evidence(rel) or self._private(rel):
                    continue
                if full.is_symlink() or bool(getattr(full.lstat(), "st_file_attributes", 0) & 0x400):
                    skipped.append(rel)
                else:
                    visible_dirs.append(d)
            dirs[:] = visible_dirs
            for name in sorted(names):
                rel = (relative / name).as_posix()
                if self.reserved_path(rel):
                    reserved.append(rel)
                    continue
                if self._excluded_by_pattern(rel) or self._host_state(rel) or self._private(rel):
                    continue
                full = Path(directory) / name
                try:
                    if full.is_symlink() or bool(getattr(full.lstat(), "st_file_attributes", 0) & 0x400):
                        skipped.append(rel)
                        continue
                    info = full.stat()
                except OSError:
                    skipped.append(rel)
                    continue
                if not stat.S_ISREG(info.st_mode) or getattr(info, "st_nlink", 1) != 1:
                    skipped.append(rel)
                    continue
                total = self._capture_file(workspace, rel, files, total, info.st_size,
                                           bounds_only=bounds_only, persist=persist)
        return {"files": files, "code_digest": digest(canonical(files)), "skipped": skipped,
                "reserved": reserved, "bytes": total}

    def _capture_file(self, workspace: Path, name: str, files: dict, total: int,
                      size: int, *, bounds_only: bool = False, persist: bool = True) -> int:
        # Every bound names what tripped it, so the writer that owns the
        # workspace can act on the cause instead of repeating the failure.
        if len(files) >= self.max_files:
            raise CaptureLimitExceeded(
                f"Snapshot file count exceeded: {len(files) + 1} files > {self.max_files}")
        if size > self.max_file:
            raise CaptureLimitExceeded(
                f"Snapshot file exceeds the byte limit: {name} ({size} > {self.max_file} bytes)")
        if bounds_only:
            total += size
            if total > self.max_bytes:
                raise CaptureLimitExceeded(
                    f"Snapshot byte limit exceeded: {total} > {self.max_bytes} bytes at {name}")
            files[name] = {"bytes": size}
            return total
        try:
            data, info = safe_read_info(workspace, name, self.max_file)
        except LimitExceeded as exc:
            raise CaptureLimitExceeded(
                f"Snapshot file exceeds the byte limit: {name} (over {self.max_file} bytes)") from exc
        total += len(data)
        if total > self.max_bytes:
            raise CaptureLimitExceeded(
                f"Snapshot byte limit exceeded: {total} > {self.max_bytes} bytes at {name}")
        sha = digest(data)
        if persist:
            # One directory sync after the whole capture makes every stored
            # entry durable; see capture_files.
            atomic_write(self.root / "objects" / sha, data, exclusive=True,
                         sync_directory=False)
        files[name] = {"sha256": sha, "bytes": len(data), "executable": bool(info.st_mode & 0o111)}
        return total

    def _history_ids(self) -> list[str]:
        return self._history_at(pointer_at(self.root, optional=True))

    def _history_at(self, pointer) -> list[str]:
        if pointer is None:
            return []
        generation = pointer["history"]
        history = read_json(self.root / "histories" / (generation + ".json"))
        if digest(canonical(history)) != generation:
            raise Denied("History integrity failure")
        if not isinstance(history, list) or any(not isinstance(sid, str) or not DIGEST.fullmatch(sid) for sid in history):
            raise Denied("Invalid history entries")
        if not history or history[-1] != pointer.get("snapshot"):
            raise Denied("History generation does not end at the published snapshot")
        return history

    def history_head(self) -> str:
        """Digest of retained publication history; invalid history fails closed."""
        return digest(canonical(self._history_ids()))

    def _child_ancestry(self, parent: dict) -> dict:
        fact = parent["ancestry"]
        depth = fact["depth"] + 1
        up = [parent["id"]]
        for bit in range(1, min(self.history_index, depth.bit_length())):
            # Compose two equal jumps. The previous entry is the midpoint,
            # which is the parent only for the first doubling.
            if bit > 1:
                try:
                    fact = self.get(up[-1])["ancestry"]
                except Denied:
                    # A pruned or invalid midpoint cannot prove longer jumps.
                    break
            if bit > len(fact["up"]):
                break
            up.append(fact["up"][bit - 1])
        return {"depth": depth, "up": up}

    def create(self, captured: dict, *, goal: str, state: str, run: str | None,
               outcome: str, summary: str, verification: dict | None = None,
               wake_at: float | None = None, wake_generation: str = "",
               progress: dict | None = None, next_step: str | None = None,
               author: str | None = None, finish_effects: dict | None = None,
               parent: str | None | object = _CURRENT_PARENT) -> dict:
        """Persist an immutable capture; publication is a separate CAS operation.

        Omitted parent captures the current published ID. Derived callers must
        pass the exact snapshot they started from. None is an initial root only
        (no current pointer); explicit IDs must already exist in this store.
        No pointer moves on creation or failure.
        """
        if parent is _CURRENT_PARENT or parent is None:
            history = self._history_ids()
            if parent is None and history:
                raise Denied("A root snapshot requires an empty publication store")
            parent = history[-1] if history else None
        if parent is not None:
            if not isinstance(parent, str) or not DIGEST.fullmatch(parent):
                raise Denied("Invalid parent snapshot ID")
            parent_record = self.get(parent)
            ancestry = self._child_ancestry(parent_record)
        else:
            ancestry = {"depth": 0, "up": []}
        if progress is not None:
            if self.codec is None:
                raise Denied("Snapshot progress requires a deployment codec")
            self.codec.validate_progress(progress, writer=True)
        if author is not None and (not isinstance(author, str) or ID.fullmatch(author) is None):
            raise Denied("Invalid snapshot author")
        record = {**captured, "created_at": now(), "goal": goal,
                  "goal_digest": digest(goal.encode()), "state": state, "run": run,
                  "outcome": outcome, "summary": summary, "verification": verification,
                  "wake_at": wake_at, "wake_generation": wake_generation,
                  "parent": parent, "ancestry": ancestry}
        if author is not None:
            record["author"] = author
        if finish_effects is None:
            # Non-finish captures (including the bootstrap root) have no unit seal.
            role = self.config.roles.get(author) if self.config is not None and author else None
            finish_effects = outcome_effects(self.config, role).pin(outcome)
        record["finish_effects"] = finish_effects
        recorded_finish_effects(record)
        if progress is not None:
            record["progress"] = progress
        if next_step is not None:
            if self.codec is None:
                raise Denied("Snapshot next_step requires a deployment codec")
            record["next_step"] = self.codec.validate_next_step(next_step)
        record["id"] = digest(canonical(record))
        write_json(self.root / "snapshots" / f"{record['id']}.json", record, exclusive=True)
        return record

    def publish(self, snapshot: dict, *, yielded_by: tuple[str, str] | None = None) -> None:
        """Publish under one store-scoped fs.lock, after validating stored data.

        Every record carries an exact parent (including an initial None) that
        must equal the current ID. SnapshotConflict leaves history/current
        untouched; retrying the already-current ID is a no-op.
        Caller-supplied fields never override a stored record's CAS. Immutable
        history precedes the durable pointer commit; I/O failure can leave an
        unreferenced generation, as before. No external I/O or admission
        changes; fs.lock releases on exit/process death. Never acquire
        records.lock here: delivery binding takes this publication lock
        first, then records.lock through its immutable work-item append.
        """
        with lock(self.root / "locks" / "publication.lock"):
            from .pending_units import PendingUnits
            pointer = pointer_at(self.root, optional=True)
            pending = PendingUnits(pointer or {})
            record = self.get(snapshot["id"])
            history = self._history_at(pointer)
            current = history[-1] if history else None
            if current == record["id"]:
                return
            if record["parent"] != current:
                raise SnapshotConflict("Snapshot parent is no longer current")
            if record["parent"] is not None:
                self.get(record["parent"])
            if yielded_by is not None:
                pending, finish = pending.extend(self, record, yielded_by)
                if self.codec is None:
                    raise Denied("Snapshot handoff requires a deployment codec")
                self.codec.authorize_handoff(self.config.roles.get(record["author"]), record, finish)
            metadata = pending.metadata()
            # This pointer is the commit point. The manifest and history exist
            # before they can be visible; keep the existing durability order.
            if record["id"] not in history:
                history = [*history, record["id"]][-self.history_index:]
            generation = digest(canonical(history))
            write_json(self.root / "histories" / (generation + ".json"), history, exclusive=True)
            publish_pointer(self.root, {"snapshot": record["id"], "history": generation, **metadata}, name="current.json")

    def merge(self, base: str, head: str, target: str) -> tuple[dict | None, list[str]]:
        """Three-way path merge of exact stored IDs, without reading object bytes.

        head must directly name base as parent; target must descend from base
        within history_index. Inputs are untrusted and checked by get, paths
        and aggregate bounds.
        Complete entries (digest/size/mode) merge atomically, never as text.
        Return (capture, []) on success, suitable for create(parent=target), or
        (None, sorted conflict paths) for divergent edits or host/path-prefix
        collisions. No partial capture is publishable. Invalid inputs raise
        Denied; input/output count or byte overflow raises LimitExceeded.
        This is read-only, deterministic and safe to retry/cancel between calls;
        returned code_digest binds the merged manifest, not publication authority.
        """
        records = []
        for sid in (base, head, target):
            # None must not invoke get's moving-current convenience interface.
            if not isinstance(sid, str) or not DIGEST.fullmatch(sid):
                raise Denied("Merge requires exact snapshot IDs")
            record = self.get(sid)
            self._manifest_bounds(record["files"])
            records.append(record)
        before, ours, theirs = records
        if ours["parent"] != base:
            raise Denied("Merge head must be directly based on base")
        ancestor = theirs
        for _ in range(self.history_index):
            if ancestor["id"] == base:
                break
            parent = ancestor["parent"]
            if parent is None:
                raise Denied("Merge target must descend from base")
            ancestor = self.get(parent)
        else:
            raise Denied("Merge target ancestry exceeds retained history bound")
        files, conflicts = {}, set()
        for name in sorted(set(before["files"]) | set(ours["files"]) | set(theirs["files"])):
            old, left, right = (r["files"].get(name) for r in records)
            if left == right or right == old:
                entry = left
            elif left == old:
                entry = right
            else:
                conflicts.add(name)
                continue
            if entry is not None:
                files[name] = dict(entry)
        # Each input's paths are valid, but their union may not be. Report both
        # sides of a collision rather than selecting an arbitrary survivor.
        normalized = {}
        for name in files:
            key = name.casefold() if _platform.IS_WINDOWS else name
            normalized.setdefault(key, []).append(name)
        for key, names in normalized.items():
            if len(names) > 1:
                conflicts.update(names)
            parts = key.split("/")
            for i in range(1, len(parts)):
                prefix = "/".join(parts[:i])
                if prefix in normalized:
                    conflicts.update(names)
                    conflicts.update(normalized[prefix])
        if conflicts:
            return None, sorted(conflicts)
        self.validate_paths(files)
        total = self._manifest_bounds(files)
        return {"files": files, "code_digest": digest(canonical(files)),
                "skipped": [], "reserved": [], "bytes": total}, []

    def _manifest_bounds(self, files: dict) -> int:
        if len(files) > self.max_files:
            raise LimitExceeded(
                f"Snapshot file count exceeded: {len(files)} files > {self.max_files}")
        total = sum(entry["bytes"] for entry in files.values())
        if total > self.max_bytes:
            raise LimitExceeded(
                f"Snapshot byte limit exceeded: {total} > {self.max_bytes} bytes")
        return total

    def _walk_ancestry(self, fact, steps, ancestor_id, load_fact):
        """Follow low bits first, using shorter jumps (down to parents) as needed."""
        incomplete = "Ancestry fact incomplete within history budget"
        if steps.bit_length() > self.history_index:
            raise SnapshotProofWindow(incomplete)
        if steps > fact["depth"]:
            raise Denied("Strict ancestry proof exceeds snapshot depth")
        for hop in range(self.history_index):
            low_bit = (steps & -steps).bit_length() - 1
            bit = min(low_bit, len(fact["up"]) - 1)
            target = fact["up"][bit]
            edges = 1 << bit
            steps -= edges
            if not steps:
                return target
            if hop + 1 == self.history_index:
                break
            if target == ancestor_id:
                raise Denied("Strict ancestry proof reaches its ancestor early")
            expected = fact["depth"] - edges
            fact = load_fact(target)
            if fact["depth"] != expected:
                raise Denied("Snapshot ancestry lift depth mismatch")
        raise SnapshotProofWindow(incomplete)

    def _descendant_distance_from(self, ancestor_id: str, *, load_record=None):
        """Cache lifting facts from get() or a validated manifest inventory."""
        if not isinstance(ancestor_id, str) or not DIGEST.fullmatch(ancestor_id):
            raise Denied("Ancestry requires exact snapshot IDs")
        load = load_record or self.get
        ancestor_depth = load(ancestor_id)["ancestry"]["depth"]
        facts = {}

        def load_fact(sid):
            if sid not in facts:
                facts[sid] = load(sid)["ancestry"]
            return facts[sid]

        def distance(descendant_id, *, return_manifest=False):
            if not isinstance(descendant_id, str) or not DIGEST.fullmatch(descendant_id):
                raise Denied("Ancestry requires exact snapshot IDs")
            if ancestor_id == descendant_id:
                raise SnapshotNotDescendant("Replacement must be a newer snapshot")
            descendant = load(descendant_id) if return_manifest else None
            fact = descendant["ancestry"] if return_manifest else load_fact(descendant_id)
            steps = fact["depth"] - ancestor_depth
            if steps <= 0 or self._walk_ancestry(fact, steps, ancestor_id, load_fact) != ancestor_id:
                raise SnapshotNotDescendant("Replacement is not a newer descendant")
            return (descendant, steps) if return_manifest else steps

        return distance

    def require_descendant(self, ancestor_id: str, descendant_id: str) -> dict:
        """Validate strict ancestry with bounded lifts or a bounded parent walk.

        History order is not ancestry. Missing proof refuses the claim even
        if the endpoint is retained or current.
        Return the validated descendant manifest, independent of moving history.
        """
        return self.require_descendant_proof(ancestor_id, descendant_id)[0]

    def require_descendant_proof(self, ancestor_id: str, descendant_id: str) -> tuple[dict, int]:
        """Validate strict ancestry and retain the exact validated edge distance."""
        return self._descendant_distance_from(ancestor_id)(descendant_id, return_manifest=True)

    def verify_descendant_distance(self, ancestor_id: str, descendant_id: str,
                                   distance: int) -> dict:
        """Prove an exact edge count without reopening a reclaimed ancestor."""
        if (not isinstance(ancestor_id, str) or not DIGEST.fullmatch(ancestor_id)
                or not isinstance(descendant_id, str) or not DIGEST.fullmatch(descendant_id)
                or ancestor_id == descendant_id or type(distance) is not int or distance <= 0):
            raise Denied("Invalid strict ancestry proof")
        if distance.bit_length() > self.history_index:
            raise SnapshotProofWindow("Ancestry fact incomplete within history budget")
        descendant = self.get(descendant_id)
        target = self._walk_ancestry(descendant["ancestry"], distance, ancestor_id,
                                     lambda sid: self.get(sid)["ancestry"])
        if target != ancestor_id:
            raise SnapshotNotDescendant("Strict ancestry proof does not reach its ancestor")
        return descendant

    def current_id(self) -> str:
        """Read the bounded atomic publication pointer, not its large manifest.

        The snapshot ID content-addresses the complete immutable record,
        including its code digest. This lightweight identity is change evidence
        only; callers needing record contents still use :meth:`get` or
        :meth:`binding` for full integrity validation.
        """
        return pointer_at(self.root)["snapshot"]

    def get(self, snapshot_id: str | None = None) -> dict:
        if snapshot_id is None:
            snapshot_id = self.current_id()
        if not isinstance(snapshot_id, str) or not DIGEST.fullmatch(snapshot_id):
            raise Denied("Invalid snapshot ID")
        path = self.root / "snapshots" / f"{snapshot_id}.json"
        # Windows metadata is not a trustworthy witness (see binding()): skip
        # the memo entirely and keep the full read and validation on every call.
        identity = None if _platform.IS_WINDOWS else self._manifest_identity(path)
        if identity is not None:
            with self._path_validation_lock:
                cached = self._record_cache.get(snapshot_id)
                if cached is not None and cached[0] == identity:
                    self._record_cache.move_to_end(snapshot_id)
                    return deepcopy(cached[1])
        record = read_json(path)
        if record is None:
            raise Denied("Snapshot not found")
        validated = self.validate_manifest(snapshot_id, record)
        if identity is not None and self._manifest_identity(path) == identity:
            with self._path_validation_lock:
                self._record_cache[snapshot_id] = (identity, validated)
                self._record_cache.move_to_end(snapshot_id)
                while len(self._record_cache) > _PATH_VALIDATION_CACHE_LIMIT:
                    self._record_cache.popitem(last=False)
        return deepcopy(validated)

    @staticmethod
    def _manifest_identity(path: Path):
        """No-follow stat witness of one regular, singly linked manifest file."""
        try:
            info = path.lstat()
        except OSError:
            return None
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or getattr(info, "st_file_attributes", 0) & 0x400):
            return None
        return (info.st_dev, info.st_ino, info.st_mode, info.st_size,
                info.st_mtime_ns, info.st_ctime_ns)

    def manifest_absent(self, snapshot_id: str) -> bool:
        """Return True only on proven absence of an immutable snapshot manifest.

        A snapshot ID is the content digest of its immutable record, so a
        missing manifest cannot later reappear under the same identity. Any
        other filesystem outcome is unproven and stays False, keeping callers
        on their pending/unknown path rather than claiming terminal absence.
        """
        if not isinstance(snapshot_id, str) or not DIGEST.fullmatch(snapshot_id):
            raise Denied("Invalid snapshot ID")
        try:
            (self.root / "snapshots" / f"{snapshot_id}.json").lstat()
        except FileNotFoundError:
            return True
        except OSError:
            return False
        return False

    def binding(self, snapshot_id: str) -> dict:
        """Verify that a snapshot exists and is intact; return its binding facts.

        Same integrity, goal-digest, code-digest, parent, progress and entry
        checks as :meth:`get`, but without the host path policy (excluded and
        colliding paths), which matters when a tree is materialized or
        published, not when a digest binding is checked. Returns only
        ``id``, ``code_digest``, ``parent`` and, when recorded, ``verification``. Results are memoized per
        process, keyed by snapshot ID and the manifest file's stat identity,
        so a replaced or modified file misses and is read and verified again.
        On Windows it is exactly :meth:`get`.
        """
        if not isinstance(snapshot_id, str) or not DIGEST.fullmatch(snapshot_id):
            raise Denied("Invalid snapshot ID")
        if _platform.IS_WINDOWS:
            # File metadata is not a trustworthy witness there: keep the exact
            # full read, with no memo and no relaxed path policy.
            record = self.get(snapshot_id)
            facts = {"id": record["id"], "code_digest": record["code_digest"],
                     "parent": record["parent"]}
            if "verification" in record:
                facts["verification"] = record["verification"]
            return deepcopy(facts)
        path = self.root / "snapshots" / f"{snapshot_id}.json"
        identity = self._manifest_identity(path)
        if identity is not None:
            with self._path_validation_lock:
                cached = self._binding_cache.get(snapshot_id)
                if cached is not None and cached[0] == identity:
                    self._binding_cache.move_to_end(snapshot_id)
                    return deepcopy(cached[1])
        record = read_json(path)
        if record is None:
            raise Denied("Snapshot not found")
        self.validate_manifest(snapshot_id, record, paths=False)
        facts = {"id": record["id"], "code_digest": record["code_digest"],
                 "parent": record["parent"]}
        if "verification" in record:
            facts["verification"] = record["verification"]
        if identity is not None and self._manifest_identity(path) == identity:
            with self._path_validation_lock:
                self._binding_cache[snapshot_id] = (identity, facts)
                self._binding_cache.move_to_end(snapshot_id)
                while len(self._binding_cache) > _PATH_VALIDATION_CACHE_LIMIT:
                    self._binding_cache.popitem(last=False)
        return deepcopy(facts)

    def validate_manifest(self, snapshot_id: str, record: dict, *, paths: bool = True) -> dict:
        """Validate an already-read manifest against its content-addressed ID.

        Uses this store's path policy and file bounds without reading disk.
        Callers are responsible for bounding and safely reading the record.
        ``paths=False`` skips only the host path policy.
        """
        if not isinstance(snapshot_id, str) or not DIGEST.fullmatch(snapshot_id):
            raise Denied("Invalid snapshot ID")
        if not isinstance(record, dict):
            raise Denied("Invalid snapshot record")
        body = {k: v for k, v in record.items() if k != "id"}
        if record.get("id") != snapshot_id or digest(canonical(body)) != snapshot_id:
            raise Denied("Snapshot integrity failure")
        if not isinstance(record.get("goal"), str) or digest(record["goal"].encode()) != record.get("goal_digest"):
            raise Denied("Snapshot goal digest mismatch")
        return self._validate_manifest_fields(snapshot_id, record, paths=paths)

    def audit_manifest(self, snapshot_id: str, *, metadata_bytes: int, maximum: int) -> dict:
        """Validate historical content without loading a serialized file map.

        Decoded members needed for canonical sorting are bounded by max_files
        and platform-derived per-member limits; no second serialized map is
        built. File members stream with platform-derived per-member bounds (POSIX
        PATH_MAX via pathconf on this store's filesystem, Windows
        extended-length limit); the file-size ceiling adds max_files times
        that bound (not times the generic 1 MiB cap). Code and
        content-address digests were already hashed member-by-member in
        sorted order, so no serialized map or canonical JSON is built here.
        """
        if not isinstance(snapshot_id, str) or not DIGEST.fullmatch(snapshot_id):
            raise Denied("Invalid snapshot ID")
        path_limit = decoded_path_limit(self.root)
        member_limit = file_member_limit(path_limit)
        record, goal_digest = safe_read_stream(
            self.root, f"snapshots/{snapshot_id}.json",
            maximum + self.max_files * member_limit,
            lambda stream: read_manifest(
                stream, metadata_bytes, snapshot_id, self.max_files, self.max_file,
                path_limit))
        if goal_digest != record.get("goal_digest"):
            raise Denied("Snapshot goal digest mismatch")
        return self._validate_audit_fields(snapshot_id, record)

    def _validate_audit_fields(self, snapshot_id: str, record: dict) -> dict:
        """Audit-only validation over the streaming reader's minimal record.

        Content identity, code digest and entry schema were already proven
        member-by-member during the stream. Only record fields and host
        path policy remain, validated here without rebuilding any map.
        """
        _validate_record_fields(record, self.codec)
        names = record.get("file_names")
        shas = record.get("file_shas")
        if (not isinstance(names, list) or not isinstance(shas, list)
                or len(names) != len(shas) or len(names) > self.max_files
                or any(not isinstance(n, str) for n in names)
                or any(not isinstance(s, str) or not DIGEST.fullmatch(s) for s in shas)):
            raise Denied("Invalid snapshot files")
        # Reuse the exact host path/collision policy without entries or a
        # second file-name map. Names are no longer needed after validation.
        self._validate_paths_once(snapshot_id, names)
        record.pop("file_names")
        return record

    def _validate_manifest_fields(self, snapshot_id: str, record: dict, *, paths: bool = True) -> dict:
        """Shared structural validation, only after content identity is proven."""
        _validate_record_fields(record, self.codec)
        if not isinstance(record.get("files"), dict):
            raise Denied("Invalid snapshot files")
        if digest(canonical(record["files"])) != record.get("code_digest"):
            raise Denied("Snapshot code digest mismatch")
        if paths:
            self._validate_paths_once(snapshot_id, record["files"])
        for entry in record["files"].values():
            if not isinstance(entry, dict) or not isinstance(entry.get("sha256"), str) or not DIGEST.fullmatch(entry["sha256"]) or type(entry.get("bytes")) is not int or not 0 <= entry["bytes"] <= self.max_file or type(entry.get("executable")) is not bool:
                raise Denied("Invalid snapshot file metadata")
        return record

    def _validate_paths_once(self, snapshot_id: str, files: dict) -> None:
        """Reuse path-policy validation only after the manifest ID was verified.

        The cache is process-local and bounded. Its key includes every runtime
        input to path validation; a different exclusion policy or host platform
        cannot reuse an earlier result. Concurrent misses may repeat the walk,
        but safely converge on one cache entry.
        """
        key = (snapshot_id, tuple(self.excludes), _platform.IS_WINDOWS)
        with self._path_validation_lock:
            if key in self._path_validation_cache:
                self._path_validation_cache.move_to_end(key)
                return
        self.validate_paths(files)
        with self._path_validation_lock:
            if key in self._path_validation_cache:
                self._path_validation_cache.move_to_end(key)
                return
            self._path_validation_cache[key] = None
            if len(self._path_validation_cache) > _PATH_VALIDATION_CACHE_LIMIT:
                self._path_validation_cache.popitem(last=False)

    def _path_key(self, name):
        relative_parts(name)
        if self.excluded(name):
            raise Denied("Snapshot contains an excluded path")
        return name.casefold() if _platform.IS_WINDOWS else name

    def validate_paths(self, files):
        seen = set()
        for name in files:
            if not isinstance(name, str):
                relative_parts(name)
            key = self._path_key(name)
            if key in seen:
                raise Denied("Snapshot paths collide on this host")
            seen.add(key)
        if any("/".join(name.split("/")[:i]) in seen for name in seen for i in range(1, len(name.split("/")))):
            raise Denied("Snapshot file and directory paths collide")

    def read(self, snapshot: dict, name: str) -> bytes:
        entry = snapshot["files"].get(name)
        if entry is None or not DIGEST.fullmatch(entry["sha256"]):
            raise Denied("File is not part of this snapshot")
        data = safe_read(self.root / "objects", entry["sha256"], self.max_file)
        if digest(data) != entry["sha256"] or len(data) != entry["bytes"]:
            raise Denied("Object integrity failure")
        return data

    def materialize(self, snapshot: dict, destination: Path, *, durable: bool = True) -> None:
        """Write a snapshot's files to a fresh destination.

        durable=False is for a disposable copy: readers that start after the
        call see complete files, but a crash may lose the tree and it is made
        again. The caller owns that lifecycle; a durable destination keeps the
        default.
        """
        if destination.exists():
            raise Denied("Snapshot destination already exists")
        self.validate_paths(snapshot["files"])
        mkdir(destination)
        for name, entry in snapshot["files"].items():
            relative_parts(name)
            atomic_write(destination / name, self.read(snapshot, name),
                         mode=0o700 if entry["executable"] else 0o600, durable=durable)

    def history(self, anchor: str, limit: int = 8) -> list[dict]:
        """Only entries at/before the caller's snapshot; never a moving mixed view."""
        history = self._history_ids()
        if anchor not in history:
            return [self.get(anchor)]
        end = history.index(anchor) + 1
        return [self.get(sid) for sid in history[max(0, end - limit):end]]

    def changes(self, anchor: str, maximum: int = PREVIEW_BYTES, base: str | None = None) -> dict:
        """Bounded unified diff of stored manifests, without exposing a worktree.

        With an explicit base, diff that retained ancestor (or the anchor
        itself, which renders an empty diff and preserves state-only ranges);
        a malformed, unretained or non-ancestral base raises Denied so the
        caller keeps the previous-distinct fallback. Without a base, diff
        against the nearest earlier snapshot with a different code digest.
        Output bounds (PREVIEW_BYTES per file, maximum total) hold either way.
        """
        current = self.get(anchor)
        if base is not None:
            base_record = self._diff_base(anchor, base)
        else:
            ids = self._history_ids()
            earlier = ids[:ids.index(anchor)] if anchor in ids else []
            base_record = None
            for sid in reversed(earlier):
                candidate = self.get(sid)
                if candidate["code_digest"] != current["code_digest"]:
                    base_record = candidate
                    break
            if base_record is None:
                return {"base_snapshot": None, "target_snapshot": anchor, "diff": "", "note": "No earlier distinct code snapshot in the recent window"}
        return self._render_diff(base_record, current, maximum)

    def _diff_base(self, anchor: str, base: str) -> dict:
        """Return the retained record for an explicit diff base.

        The base must name a snapshot still listed in the retained history at
        or before the anchor. Anything else raises Denied: malformed IDs,
        records no longer on disk, generations pruned from the history window
        and IDs that do not descend toward the anchor are all unusable, never
        trusted. A base equal to the anchor is valid and renders empty.
        """
        if not isinstance(base, str) or not DIGEST.fullmatch(base):
            raise Denied("Invalid diff base snapshot")
        record = self.get(base)
        ids = self._history_ids()
        if anchor not in ids or base not in ids or ids.index(base) > ids.index(anchor):
            raise Denied("Diff base is not an ancestor of the target snapshot")
        return record

    def _render_diff(self, base: dict, current: dict, maximum: int) -> dict:
        chunks, count, skipped = [], 0, []
        for name in sorted(set(base["files"]) | set(current["files"])):
            if base["files"].get(name) == current["files"].get(name):
                continue
            if max(base["files"].get(name, {}).get("bytes", 0), current["files"].get(name, {}).get("bytes", 0)) > PREVIEW_BYTES:
                skipped.append(name)
                continue
            before = self.read(base, name) if name in base["files"] else b""
            after = self.read(current, name) if name in current["files"] else b""
            if b"\x00" in before or b"\x00" in after:
                skipped.append(name)
                continue
            old_mode = base["files"].get(name, {}).get("executable")
            new_mode = current["files"].get(name, {}).get("executable")
            mode_lines = [] if old_mode == new_mode else [f"mode {name}: {old_mode} -> {new_mode}\n"]
            for line in itertools.chain(mode_lines, difflib.unified_diff(before.decode("utf-8", "replace").splitlines(True),
                                             after.decode("utf-8", "replace").splitlines(True),
                                             fromfile="before/" + name, tofile="after/" + name)):
                encoded = line.encode()
                if count + len(encoded) > maximum:
                    return {"base_snapshot": base["id"], "target_snapshot": current["id"], "diff": "".join(chunks), "truncated": True, "skipped": skipped}
                chunks.append(line)
                count += len(encoded)
        return {"base_snapshot": base["id"], "target_snapshot": current["id"], "diff": "".join(chunks), "truncated": bool(skipped), "skipped": skipped}
