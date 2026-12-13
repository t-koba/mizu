"""Content-addressed, coherent views; never expose a moving worktree to readers."""
from __future__ import annotations

from collections import OrderedDict
import datetime as dt
from copy import deepcopy
import difflib
import fnmatch
from functools import lru_cache
import itertools
import os
import re
import stat
import threading
import time
from pathlib import Path

from . import held_fact_events, platform as _platform
from .config import (MAX_NO_PROGRESS_BACKOFF_SECONDS, outcome_effects,
                     role_no_progress_backoff_seconds, role_progress_signals)
from .errors import CaptureLimitExceeded, Denied, LimitExceeded, SnapshotConflict
from .fs import DIGEST, ID, PREVIEW_BYTES, PRIVATE_EVIDENCE_TREES, atomic_write, canonical, digest, lock, mkdir, now, publish_pointer, read_json, safe_read, safe_read_info, safe_read_stream, write_json, relative_parts
from .distribution import is_private_name
from .startup import HOST_STATE_FILES
from .snapshot_manifest import decoded_path_limit, file_member_limit, read_manifest
from .vcs import REF_PREFIX


class SnapshotNotDescendant(Denied):
    """Validated strict-negative ancestry, not missing or uncertain evidence."""


class SnapshotProofWindow(Denied):
    """A lift distance requires more bits than one proof window supports."""


_CURRENT_PARENT = object()
_PATH_VALIDATION_CACHE_LIMIT = 256


@lru_cache(maxsize=16)
def _exclude_matcher(excludes):
    # Combine the exact fnmatchcase translations once per policy, not once per
    # path component and pattern. The bounded cache holds no workspace names.
    return re.compile("|".join(fnmatch.translate(p) for p in excludes)).match if excludes else lambda _: False


#: Signals a new progress record states. A stored record keeps the signal
#: names it was written with; validation checks their shape, not the names.
PROGRESS_SIGNALS = ("tool", "code", "state", "message", "input")
MAX_PROGRESS_SIGNALS = 16
_WAIT_TRANSITION_TOKEN = re.compile(r"wi_[0-9a-f]{32}:[1-9][0-9]{0,2}\Z")
# The two opening pages are each bounded to at most 100 rows.
MAX_WAIT_DELIVERY_TOKENS = 200
_PROGRESS_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\Z")
#: Finish-time ready inventory facts mirror one bounded role-scoped ready page.
MAX_READY_INVENTORY_ROWS = 100
_READY_INVENTORY_KEYS = frozenset({"status", "total", "items", "signature",
                                   "coverage_complete", "unknown_blocked"})
MAX_READY_INVENTORY_BYTES = 1024 * 1024
_PROGRESS_FACT_KEYS = frozenset({"ready_inventory", "parked_with_undelivered_facts"})


def validate_next_step(value) -> str:
    """Validate the typed writer handoff; legacy prose is never an input."""
    if (not isinstance(value, str) or not 1 <= len(value) <= 4096
            or value != value.strip() or not value.isprintable()
            or value.casefold().rstrip(".") in ("none", "nothing", "n/a")):
        raise Denied("next_step requires 1–4096 printable characters without surrounding "
                     "whitespace or a placeholder; correct next_step and retry finish")
    return value


def _wait_transition_token(value) -> bool:
    return (isinstance(value, str) and _WAIT_TRANSITION_TOKEN.fullmatch(value) is not None
            and int(value.rsplit(":", 1)[1]) <= 256)


def _validate_wait_delivery_tokens(tokens):
    if (not isinstance(tokens, list) or len(tokens) > MAX_WAIT_DELIVERY_TOKENS
            or any(not _wait_transition_token(token) for token in tokens)
            or len(tokens) != len(set(tokens))):
        raise Denied("Invalid snapshot wait delivery tokens")


def validate_wait_high_water(value: dict) -> dict:
    """Validate the bounded wait-specific prefix receipt (not a ready cursor)."""
    if (not isinstance(value, dict) or set(value) != {"signature", "token"}
            or not isinstance(value["signature"], str)
            or not DIGEST.fullmatch(value["signature"])
            or value["token"] is not None and not _wait_transition_token(value["token"])):
        raise Denied("Invalid snapshot wait high water")
    return value


def validate_deadline_wait_delivery(value: dict) -> dict:
    if not isinstance(value, dict) or set(value) != {"tokens", "high_water"}:
        raise Denied("Invalid snapshot deadline delivery")
    _validate_wait_delivery_tokens(value["tokens"])
    validate_wait_high_water(value["high_water"])
    return value


def validate_progress(value: dict) -> dict:
    """Validate compact immutable progress; legacy schemas stay readable.

    Schema 1 is the original progress record. Schema 2 adds the bounded finish-time
    ready-work observation; schema 3 adds the prompt ready-set signature; schemas
    4–5 add exact wait-resolution delivery receipts. Schema 6 adds a bounded
    writer wait-conversion diagnostic to any schema-2–5 record. Schema 7 records
    ready work without a proven held structured wait, independently of liveness.
    Schema 8 adds bounded finish facts to the current schema-2–5 base: the
    ready inventory (observed or unknown) and pending held-fact count (or
    unknown). Schema 9 adds separate deadline delivery receipts to schema 8
    with a ready signature. These are observations, never an outcome verdict.
    """
    fields_v1 = {"schema", "signals", "selected", "role", "has_progress",
                 "no_progress_count", "obligations_digest", "recorded_at"}
    fields_v2 = fields_v1 | {"ready_work"}
    fields_v3 = fields_v2 | {"ready_work_signature"}
    fields_v4 = fields_v3 | {"wait_resolution_tokens"}
    fields_v5 = fields_v4 | {"wait_resolution_high_water"}
    base_fields = {1: fields_v1, 2: fields_v2, 3: fields_v3, 4: fields_v4, 5: fields_v5}
    if not isinstance(value, dict):
        raise Denied("Invalid snapshot progress record")
    schema = value.get("schema")
    if type(schema) is not int or schema not in (1, 2, 3, 4, 5, 6, 7, 8, 9):
        raise Denied("Invalid snapshot progress schema")
    fact_fields = set(value) & _PROGRESS_FACT_KEYS
    base_keys = set(value) - fact_fields
    if schema in (8, 9):
        if schema == 9:
            if "deadline_wait_delivery" not in value:
                raise Denied("Missing snapshot deadline delivery")
            validate_deadline_wait_delivery(value["deadline_wait_delivery"])
            base_keys.remove("deadline_wait_delivery")
        if fact_fields != _PROGRESS_FACT_KEYS:
            raise Denied("Invalid snapshot progress facts")
        base_schema = next((version for version, fields in base_fields.items()
                            if frozenset(fields) == frozenset(base_keys)), None)
        if base_schema is None or base_schema < (3 if schema == 9 else 2):
            raise Denied("Invalid snapshot progress record")
    elif schema in (6, 7):
        if fact_fields or "wait_conversion" not in value:
            raise Denied("Invalid snapshot progress record")
        base = frozenset(base_keys - {"wait_conversion"})
        base_schema = next((version for version, fields in base_fields.items()
                            if frozenset(fields) == base), None)
        if base_schema is None or base_schema < 2:
            raise Denied("Invalid snapshot progress record")
    else:
        if fact_fields:
            raise Denied("Invalid snapshot progress facts")
        base_schema = schema
        if base_keys != base_fields[schema]:
            raise Denied("Invalid snapshot progress record")
    if "ready_work" in value:
        ready = value["ready_work"]
        if ready is not None and type(ready) is not bool:
            raise Denied("Invalid snapshot ready-work observation")
    if "ready_work_signature" in value:
        signature = value["ready_work_signature"]
        if signature is not None and (not isinstance(signature, str) or not DIGEST.fullmatch(signature)):
            raise Denied("Invalid snapshot ready-work signature")
    if "wait_resolution_tokens" in value:
        _validate_wait_delivery_tokens(value["wait_resolution_tokens"])
    if "wait_resolution_high_water" in value:
        validate_wait_high_water(value["wait_resolution_high_water"])
    if "ready_inventory" in value:
        inventory = value["ready_inventory"]
        if (not isinstance(inventory, dict)
                or inventory.get("status") not in ("observed", "unknown")):
            raise Denied("Invalid snapshot ready inventory fact")
        if inventory["status"] == "unknown":
            if set(inventory) != {"status"}:
                raise Denied("Invalid snapshot ready inventory fact")
        elif (set(inventory) != _READY_INVENTORY_KEYS
              or type(inventory["total"]) is not int
              or not 0 <= inventory["total"] <= MAX_READY_INVENTORY_ROWS
              or not isinstance(inventory["items"], list)
              or len(inventory["items"]) != inventory["total"]
              or any(not isinstance(row, dict) for row in inventory["items"])
              or len(canonical(inventory["items"])) > MAX_READY_INVENTORY_BYTES
              or type(inventory["coverage_complete"]) is not bool
              or inventory["coverage_complete"] is not True
              or type(inventory["unknown_blocked"]) is not int
              or not 0 <= inventory["unknown_blocked"] <= MAX_READY_INVENTORY_ROWS
              or not isinstance(inventory["signature"], str)
              or DIGEST.fullmatch(inventory["signature"]) is None):
            raise Denied("Invalid snapshot ready inventory fact")
    if "parked_with_undelivered_facts" in value:
        count = value["parked_with_undelivered_facts"]
        if (count is not None
                and (type(count) is not int or not 0 <= count <= held_fact_events.MAX_FACTS)):
            raise Denied("Invalid snapshot parked held-fact count")
    if schema in (6, 7):
        conversion = value["wait_conversion"]
        if (not isinstance(conversion, dict)
                or set(conversion) != {"status", "reason", "wait_kind", "backoff_seconds"}
                or conversion.get("status") != "converted"
                or (conversion.get("reason") == "ready_work_with_pending_structured_wait"
                    and (conversion.get("wait_kind") is None
                         or not isinstance(conversion.get("wait_kind"), str)
                         or not ID.fullmatch(conversion["wait_kind"])))
                or (conversion.get("reason") == "ready_work_without_proven_structured_wait"
                    and conversion.get("wait_kind") is not None)
                or conversion.get("reason") not in (
                    "ready_work_with_pending_structured_wait",
                    "ready_work_without_proven_structured_wait")
                or (schema == 6 and conversion.get("reason") !=
                    "ready_work_with_pending_structured_wait")
                or (schema == 7 and conversion.get("reason") !=
                    "ready_work_without_proven_structured_wait")
                or type(conversion.get("backoff_seconds")) is not int
                or not 1 <= conversion["backoff_seconds"] <= MAX_NO_PROGRESS_BACKOFF_SECONDS
                or value.get("ready_work") is not True):
            raise Denied("Invalid snapshot writer wait-conversion diagnostic")
    signals = value["signals"]
    if (not isinstance(signals, dict) or not 1 <= len(signals) <= MAX_PROGRESS_SIGNALS
            or any(not isinstance(name, str) or not ID.fullmatch(name)
                   or type(flag) is not bool for name, flag in signals.items())):
        raise Denied("Invalid snapshot progress signals")
    selected = value["selected"]
    if (not isinstance(selected, list) or len(selected) > len(signals)
            or any(not isinstance(name, str) or name not in signals for name in selected)
            or len(selected) != len(set(selected))):
        raise Denied("Invalid snapshot progress policy")
    if not isinstance(value["role"], str) or not ID.fullmatch(value["role"]):
        raise Denied("Invalid snapshot progress role")
    has_progress = any(signals[name] for name in selected)
    if type(value["has_progress"]) is not bool or value["has_progress"] != has_progress:
        raise Denied("Invalid snapshot progress result")
    count = value["no_progress_count"]
    if (type(count) is not int or not 0 <= count <= 101
            or has_progress and count != 0):
        raise Denied("Invalid snapshot no-progress count")
    obligations_digest = value["obligations_digest"]
    if not isinstance(obligations_digest, str) or not DIGEST.fullmatch(obligations_digest):
        raise Denied("Invalid snapshot progress obligation digest")
    stamp = value["recorded_at"]
    if not isinstance(stamp, str) or len(stamp) > 64 or not _PROGRESS_TIMESTAMP.fullmatch(stamp):
        raise Denied("Invalid snapshot progress timestamp")
    try:
        parsed = dt.datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("timezone required")
        parsed.timestamp()
    except (ValueError, OverflowError, OSError) as exc:
        raise Denied("Invalid snapshot progress timestamp") from exc
    return value

def progress_timestamp(value: dict) -> float | None:
    """Return a validated progress timestamp, or None for malformed evidence."""
    try:
        validate_progress(value)
        return dt.datetime.fromisoformat(value["recorded_at"].replace("Z", "+00:00")).timestamp()
    except (Denied, OverflowError, OSError, ValueError, TypeError):
        return None


def progress_projection(value: dict | None) -> dict | None:
    """Return only schema-bounded progress fields suitable for status output."""
    if value is None:
        return None
    validate_progress(value)
    projected = {"schema": value["schema"],
                 "signals": dict(value["signals"]),
                 "selected": list(value["selected"]), "role": value["role"],
                 "has_progress": value["has_progress"],
                 "no_progress_count": value["no_progress_count"],
                 "recorded_at": value["recorded_at"]}
    if "ready_work" in value:
        projected["ready_work"] = value["ready_work"]
    if "ready_work_signature" in value:
        projected["ready_work_signature"] = value["ready_work_signature"]
    if "wait_resolution_tokens" in value:
        projected["wait_resolution_tokens"] = list(value["wait_resolution_tokens"])
    if "wait_resolution_high_water" in value:
        projected["wait_resolution_high_water"] = dict(value["wait_resolution_high_water"])
    # Content-addressed manifests remain immutable. Do not project retired receipts.
    if value["schema"] == 9:
        projected["schema"] = 8
    if "wait_conversion" in value:
        projected["wait_conversion"] = dict(value["wait_conversion"])
    for name in sorted(_PROGRESS_FACT_KEYS):
        if name in value:
            projected[name] = deepcopy(value[name])
    return projected


def progress_disposition(value: dict | None, outcome: str, config=None,
                         role_name: str | None = None, current_time: float | None = None) -> str:
    """Describe progress-based self-admission, not overall run readiness.

    Writer handoffs are validated independently of progress.
    """
    if value is None:
        return "legacy_behavior"
    try:
        validate_progress(value)
        limits = config.limits
        roles = getattr(config, "roles", None)
        role = value["role"] if role_name is None else role_name
        role_config = roles.get(role) if isinstance(roles, dict) else None
        selected = role_progress_signals(config, role_config)
        if set(value["selected"]) != set(selected) or value["role"] != role:
            return "reevaluate"
        if getattr(role_config, "workspace", None) == "write":
            return "not_applicable"
        effects = outcome_effects(config, role_config)
        if outcome not in effects.no_progress or outcome not in effects.continuation:
            return "not_applicable"
        allowance = limits.no_progress_continuations
        # Effective per-role timer: roles.<name>.no_progress_backoff_seconds
        # when set, else the read-only project limit.
        backoff = role_no_progress_backoff_seconds(config, role_config)
        if value["has_progress"]:
            return "self_admit_progress"
        if value["no_progress_count"] <= allowance:
            return "self_admit_allowance"
        if backoff > 0:
            timestamp = progress_timestamp(value)
            current_time = time.time() if current_time is None else current_time
            if timestamp is not None and current_time >= timestamp + backoff:
                return "self_admit_backoff"
        return "parked_no_progress"
    except (AttributeError, TypeError, ValueError, Denied):
        return "reevaluate"


def no_progress_recovery_due(value: dict | None, outcome: str, config,
                             role_name: str | None = None) -> bool:
    """Whether a matching no-progress finish requires a fresh session next time.

    This is an admission-independent signal: it never schedules a run. A
    persistent session rotates only when another trigger already admits a
    unit, so recovery cannot create a no-progress spin.
    """
    if value is None:
        return False
    try:
        validate_progress(value)
        limits = config.limits
        role = value["role"] if role_name is None else role_name
        roles = getattr(config, "roles", None)
        role_config = roles.get(role) if isinstance(roles, dict) else None
        if outcome not in outcome_effects(config, role_config).no_progress:
            return False
        if getattr(role_config, "workspace", None) != "write":
            return False
        try:
            selected = tuple(role_progress_signals(config, role_config))
        except Exception:
            selected = tuple(limits.progress_signals)
        return (value["role"] == role
                and set(value["selected"]) == set(selected)
                and not value["has_progress"]
                and value["no_progress_count"] >= limits.no_progress_recovery_after)
    except (AttributeError, TypeError, ValueError, Denied):
        return False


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
                     history_index=limits.history_index, create_dirs=create_dirs)


class Snapshots:
    def __init__(self, root: Path, *, excludes: tuple[str, ...], max_file: int,
                 max_bytes: int, max_files: int, history_index: int = 128,
                 create_dirs: bool = True):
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
    def _reserved_prefix(name: str) -> bool:
        """Whether a workspace path falls under the reserved virtual-ref prefix.

        The ``refs/remotes/upstream/**`` subtree is reserved for virtual
        upstream refs served from the harness store, plus the legacy
        in-workspace subtree that the migration still excludes. Unlike
        operator excludes (chosen policy, silent by design), a reservation
        hit is reported in the capture record, refused at plain-directory
        import, and refused on colliding reads.
        """
        parts = name.split("/")
        return len(parts) >= len(REF_PREFIX) and tuple(parts[:len(REF_PREFIX)]) == REF_PREFIX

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

    def excluded(self, name: str) -> bool:
        # Legacy in-workspace upstream-ref subtree (pre-move): the store now
        # lives outside the working tree, so this only guards workspaces
        # that have not yet refreshed. It stays excluded so the migration
        # never moves code_digest. Operators must not keep project source
        # here.
        parts = name.split("/")
        if len(parts) >= len(REF_PREFIX) and tuple(parts[:len(REF_PREFIX)]) == REF_PREFIX:
            return True
        match = _exclude_matcher(tuple(self.excludes))
        return any(match(part) for part in parts)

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
            return self._capture_openat(workspace, files, skipped, reserved, total, persist=persist,
                                    exclude_dirs=exclude_dirs)
        return self._capture_portable(workspace, files, skipped, reserved, total, persist=persist,
                                      exclude_dirs=exclude_dirs)

    def _capture_openat(self, workspace: Path, files: dict, skipped: list, reserved: list,
                        total: int, *, bounds_only: bool = False, persist: bool = True,
                        exclude_dirs: tuple[str, ...] = ()) -> dict:
        # fwalk does not traverse symlink directories; safe_read pins each component.
        for directory, dirs, names, directory_fd in os.fwalk(workspace, follow_symlinks=False):
            relative = Path(directory).relative_to(workspace)
            visible_dirs = []
            for d in sorted(dirs):
                rel = (relative / d).as_posix()
                if self._reserved_prefix(rel):
                    if stat.S_ISLNK(os.stat(d, dir_fd=directory_fd, follow_symlinks=False).st_mode):
                        reserved.append(rel)
                    else:
                        visible_dirs.append(d)
                    continue
                if rel in exclude_dirs or self.excluded(rel) or self._private_evidence(rel) or self._private(rel):
                    continue
                if stat.S_ISLNK(os.stat(d, dir_fd=directory_fd, follow_symlinks=False).st_mode):
                    skipped.append(rel)
                else:
                    visible_dirs.append(d)
            dirs[:] = visible_dirs
            for name in sorted(names):
                path = (relative / name).as_posix()
                if self._reserved_prefix(path):
                    reserved.append(path)
                    continue
                if self.excluded(path) or self._host_state(path) or self._private(path):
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
                if self._reserved_prefix(rel):
                    if full.is_symlink() or bool(getattr(full.lstat(), "st_file_attributes", 0) & 0x400):
                        reserved.append(rel)
                    else:
                        visible_dirs.append(d)
                    continue
                if rel in exclude_dirs or self.excluded(rel) or self._private_evidence(rel) or self._private(rel):
                    continue
                if full.is_symlink() or bool(getattr(full.lstat(), "st_file_attributes", 0) & 0x400):
                    skipped.append(rel)
                else:
                    visible_dirs.append(d)
            dirs[:] = visible_dirs
            for name in sorted(names):
                rel = (relative / name).as_posix()
                if self._reserved_prefix(rel):
                    reserved.append(rel)
                    continue
                if self.excluded(rel) or self._host_state(rel) or self._private(rel):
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
            atomic_write(self.root / "objects" / sha, data, exclusive=True)
        files[name] = {"sha256": sha, "bytes": len(data), "executable": bool(info.st_mode & 0o111)}
        return total

    def _history_ids(self) -> list[str]:
        pointer = read_json(self.root / "current.json")
        if pointer is None:
            return []
        if not isinstance(pointer, dict):
            raise Denied("Invalid publication pointer")
        generation = pointer.get("history")
        if not isinstance(generation, str) or not DIGEST.fullmatch(generation):
            raise Denied("Publication pointer requires a history generation")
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

    def _ancestry(self, record: dict) -> dict | None:
        fact = record.get("ancestry")
        if (not isinstance(fact, dict)
                or set(fact) not in ({"depth", "up"}, {"depth", "up", "base"})
                or type(fact["depth"]) is not int or fact["depth"] < 0
                or not isinstance(fact["up"], list) or len(fact["up"]) > self.history_index
                or any(sid is not None and (not isinstance(sid, str) or not DIGEST.fullmatch(sid))
                       for sid in fact["up"])):
            return None
        base = fact.get("base")
        if ("base" in fact and (not isinstance(base, str) or not DIGEST.fullmatch(base)
                                or base == record.get("id"))):
            return None
        return {"depth": fact["depth"], "up": fact["up"], "base": base}

    def _child_ancestry(self, parent: dict) -> dict | None:
        fact = self._ancestry(parent)
        if fact is None:
            if "ancestry" in parent:
                return None
            # A legacy manifest has no lift table. Start a new segment at that
            # exact content-addressed parent; descendants can lift within the
            # segment without rewriting the legacy ID or guessing its depth.
            fact = {"depth": 0, "up": [], "base": parent["id"]}
        base = fact["base"]
        depth = fact["depth"] + 1
        up = [parent["id"]]
        for bit in range(1, min(self.history_index, depth.bit_length())):
            # Compose two equal jumps. The previous entry is the midpoint,
            # which is the parent only for the first doubling.
            if bit > 1:
                try:
                    fact = self._ancestry(self.get(up[-1]))
                except Denied:
                    # A pruned or invalid midpoint cannot prove longer jumps.
                    break
                if fact is None or fact["base"] != base:
                    break
            if bit > len(fact["up"]) or fact["up"][bit - 1] is None:
                break
            up.append(fact["up"][bit - 1])
        result = {"depth": depth, "up": up}
        if base is not None:
            result["base"] = base
        return result

    def create(self, captured: dict, *, goal: str, state: str, run: str | None,
               outcome: str, summary: str, verification: dict | None = None,
               wake_at: float | None = None, wake_generation: str = "",
               progress: dict | None = None, next_step: str | None = None, review: dict | None = None,
               author: str | None = None,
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
            validate_progress(progress)
        if author is not None and (not isinstance(author, str) or ID.fullmatch(author) is None):
            raise Denied("Invalid snapshot author")
        record = {**captured, "created_at": now(), "goal": goal,
                  "goal_digest": digest(goal.encode()), "state": state, "run": run,
                  "outcome": outcome, "summary": summary, "verification": verification,
                  "wake_at": wake_at, "wake_generation": wake_generation,
                  "parent": parent}
        if author is not None:
            record["author"] = author
        if progress is not None:
            record["progress"] = progress
        if review is not None:
            from .reviews import check
            record["review"] = check(review)
        if next_step is not None:
            record["next_step"] = validate_next_step(next_step)
        if ancestry is None:
            record.pop("ancestry", None)
        else:
            record["ancestry"] = ancestry
        record["id"] = digest(canonical(record))
        write_json(self.root / "snapshots" / f"{record['id']}.json", record, exclusive=True)
        return record

    def publish(self, snapshot: dict) -> None:
        """Publish under one store-scoped fs.lock, after validating stored data.

        New records compare their parent (including an initial None) with the
        current ID. SnapshotConflict leaves history/current untouched; retrying
        the already-current ID is a no-op. Legacy records without parent remain
        readable; parentless legacy records may initialize an empty store but
        cannot replace an existing head. Caller-supplied fields never override
        a stored record's CAS. Immutable history precedes the durable pointer commit;
        I/O failure can leave an unreferenced generation, as before. No external
        I/O or admission changes; fs.lock releases on exit/process death.
        Never acquire records.lock here: delivery binding takes this publication
        lock first, then records.lock through its immutable work-item append.
        """
        with lock(self.root / "locks" / "publication.lock"):
            from .continuations import pointer_at, publication_metadata
            pointer = pointer_at(self.root)
            record = self.get(snapshot["id"])
            metadata = publication_metadata(pointer, record)
            history = self._history_ids()
            current = history[-1] if history else None
            if current == record["id"]:
                return
            if "parent" in record:
                if record["parent"] != current:
                    raise SnapshotConflict("Snapshot parent is no longer current")
                if record["parent"] is not None:
                    self.get(record["parent"])
            elif current is not None:
                # Old records remain readable, but without a bound base they
                # cannot replace a head whose lineage is already advancing.
                raise SnapshotConflict("Legacy snapshot has no compare-and-swap parent")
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
        if ours.get("parent") != base:
            raise Denied("Merge head must be directly based on base")
        ancestor = theirs
        for _ in range(self.history_index):
            if ancestor["id"] == base:
                break
            parent = ancestor.get("parent")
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

    def _descendant_distance_from(self, ancestor_id: str, *, load_record=None):
        """Return a call-local checker for strict immutable ancestry.

        Reuse validated lifts for endpoints sharing a proof segment. New
        segments can anchor at an exact legacy parent; otherwise use a bounded
        parent walk. Incomplete evidence is not proof of non-ancestry.
        A caller with a validated manifest inventory may supply its loader.
        """
        if not isinstance(ancestor_id, str) or not DIGEST.fullmatch(ancestor_id):
            raise Denied("Ancestry requires exact snapshot IDs")
        def load(sid):
            return (load_record or self.get)(sid)

        ancestor_record = load(ancestor_id)
        ancestor = self._ancestry(ancestor_record)
        legacy_anchor = ancestor is None and "ancestry" not in ancestor_record
        facts = {ancestor_id: ancestor}
        parents, distances = {}, {ancestor_id: 0}

        def load_fact(sid, record=None):
            if sid not in facts or record is not None:
                if record is None:
                    record = load(sid)
                facts[sid] = self._ancestry(record)
                if facts[sid] is None:
                    parents.setdefault(sid, record.get("parent"))
            return facts[sid]

        def distance(descendant_id, *, return_manifest=False, return_distance=False):
            if not isinstance(descendant_id, str) or not DIGEST.fullmatch(descendant_id):
                raise Denied("Ancestry requires exact snapshot IDs")
            if ancestor_id == descendant_id:
                raise SnapshotNotDescendant("Replacement must be a newer snapshot")
            descendant = load(descendant_id) if return_manifest else None
            fact = load_fact(descendant_id, descendant)
            steps = None
            if ancestor is not None and fact is not None and fact["base"] == ancestor["base"]:
                steps = fact["depth"] - ancestor["depth"]
            elif legacy_anchor and fact is not None and fact["base"] == ancestor_id:
                steps = fact["depth"]
            if steps is not None:
                if steps <= 0:
                    raise SnapshotNotDescendant("Replacement is not a newer descendant")
                incomplete = "Ancestry fact incomplete within history budget"
                if steps.bit_length() > self.history_index:
                    raise SnapshotProofWindow(incomplete)
                current = descendant_id
                for bit in range(steps.bit_length()):
                    if not steps & (1 << bit):
                        continue
                    if fact is None or bit >= len(fact["up"]) or fact["up"][bit] is None:
                        raise Denied(incomplete)
                    current = fact["up"][bit]
                    fact = load_fact(current)
                if current != ancestor_id:
                    raise SnapshotNotDescendant("Replacement is not a newer descendant")
                if return_distance:
                    return descendant, steps
                return descendant if return_manifest else steps
            current, path = descendant_id, []
            while current is not None and current not in distances:
                if len(path) >= self.history_index:
                    raise Denied("Replacement ancestry is incomplete within history budget")
                if current not in parents:
                    record = descendant if current == descendant_id and descendant is not None else load(current)
                    parents[current] = record.get("parent")
                path.append(current)
                current = parents[current]
            steps = distances.get(current)
            for sid in reversed(path):
                steps = None if steps is None else steps + 1
                distances[sid] = steps
            steps = distances[descendant_id]
            if steps is None:
                raise SnapshotNotDescendant("Replacement is not a newer descendant")
            if steps > self.history_index:
                raise Denied("Replacement ancestry is incomplete within history budget")
            if return_distance:
                return (descendant if descendant is not None else load(descendant_id)), steps
            return descendant if return_manifest else steps

        return distance

    def require_descendant(self, ancestor_id: str, descendant_id: str) -> dict:
        """Validate strict ancestry with bounded lifts or a bounded parent walk.

        History order is not ancestry. Missing proof refuses the claim even
        if the endpoint is retained or current.
        Return the validated descendant manifest, independent of moving history.
        """
        return self._descendant_distance_from(ancestor_id)(descendant_id, return_manifest=True)

    def require_descendant_proof(self, ancestor_id: str, descendant_id: str) -> tuple[dict, int]:
        """Validate strict ancestry and retain the exact validated edge distance."""
        return self._descendant_distance_from(ancestor_id)(
            descendant_id, return_manifest=True, return_distance=True)

    def verify_descendant_distance(self, ancestor_id: str, descendant_id: str,
                                   distance: int, *, lifts_only: bool = False) -> dict:
        """Verify an exact parent distance without reopening a reclaimed ancestor.

        The descendant's content-addressed lifting facts prove large distances;
        a bounded parent walk handles short or legacy chains. The claimed
        distance alone is never proof: every route must resolve to the exact
        ancestor ID, and the ancestor manifest itself is deliberately not read.
        A resumed proof uses only lifts and distinguishes an exact wrong endpoint
        from an unavailable lift.
        """
        if (not isinstance(ancestor_id, str) or not DIGEST.fullmatch(ancestor_id)
                or not isinstance(descendant_id, str) or not DIGEST.fullmatch(descendant_id)
                or ancestor_id == descendant_id or type(distance) is not int or distance <= 0
                or distance.bit_length() > self.history_index):
            raise Denied("Invalid strict ancestry proof")
        descendant = self.get(descendant_id)
        fact = self._ancestry(descendant)
        if fact is not None and distance <= fact["depth"]:
            current_id, current_fact = descendant_id, fact
            bits = [bit for bit in range(distance.bit_length()) if distance & (1 << bit)]
            for index, bit in enumerate(bits):
                if bit >= len(current_fact["up"]) or current_fact["up"][bit] is None:
                    break
                current_id = current_fact["up"][bit]
                if index == len(bits) - 1:
                    if current_id == ancestor_id:
                        return descendant
                    if lifts_only:
                        raise SnapshotNotDescendant("Strict ancestry proof does not reach its ancestor")
                    break
                if current_id == ancestor_id:
                    break
                current_fact = self._ancestry(self.get(current_id))
                if current_fact is None:
                    break
        if not lifts_only and distance <= self.history_index:
            current = descendant
            for step in range(distance):
                parent = current.get("parent")
                if not isinstance(parent, str) or not DIGEST.fullmatch(parent):
                    raise Denied("Strict ancestry proof is incomplete")
                if step == distance - 1:
                    if parent == ancestor_id:
                        return descendant
                    raise Denied("Strict ancestry proof does not reach its ancestor")
                current = self.get(parent)
        raise Denied("Strict ancestry proof is incomplete")

    def get(self, snapshot_id: str | None = None) -> dict:
        if snapshot_id is None:
            pointer = read_json(self.root / "current.json")
            if pointer is None:
                raise Denied("No published snapshot")
            if not isinstance(pointer, dict) or not isinstance(pointer.get("history"), str) or not DIGEST.fullmatch(pointer["history"]):
                raise Denied("Publication pointer requires a history generation")
            snapshot_id = pointer.get("snapshot")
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
                     "parent": record.get("parent")}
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
                 "parent": record.get("parent")}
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
        member-by-member during the stream. Only parent, progress and host
        path policy remain, validated here without rebuilding any map.
        """
        if "parent" in record and record["parent"] is not None and (
                not isinstance(record["parent"], str) or not DIGEST.fullmatch(record["parent"])):
            raise Denied("Invalid parent snapshot ID")
        if "next_step" in record:
            validate_next_step(record["next_step"])
        if "progress" in record:
            validate_progress(record["progress"])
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
        if "parent" in record and record["parent"] is not None and (not isinstance(record["parent"], str) or not DIGEST.fullmatch(record["parent"])):
            raise Denied("Invalid parent snapshot ID")
        if not isinstance(record.get("files"), dict):
            raise Denied("Invalid snapshot files")
        if "next_step" in record:
            validate_next_step(record["next_step"])
        if "progress" in record:
            validate_progress(record["progress"])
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

    def materialize(self, snapshot: dict, destination: Path) -> None:
        if destination.exists():
            raise Denied("Snapshot destination already exists")
        self.validate_paths(snapshot["files"])
        mkdir(destination)
        for name, entry in snapshot["files"].items():
            relative_parts(name)
            atomic_write(destination / name, self.read(snapshot, name),
                         mode=0o700 if entry["executable"] else 0o600)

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
