"""Declared persistent directories: identities, access and liveness.

A declaration names a directory and the facts that form its identity. The
identity is either a digest of exactly those established facts or an explicit
configured literal used only where facts cannot be established. Mount rules
are ordered, generic equalities over facts; a rule grants read-only or
writable use. Access holds a declaration-wide lock and keeps completion
records outside the directories callers expose to commands.

An instance is a (declaration name, identity) pair. Liveness is referential:
an instance remains while a declaration or execution references its identity
and is eligible for removal only when nothing references it. The kernel knows
no meaning of a fact, a name or a directory beyond these rules.

Declarations are validated as a whole: one bad declaration refuses the set.
Runtime facts are bounded and reference records are validated as caller-owned facts.
"""
from __future__ import annotations

import contextlib
import dataclasses
import os
import re
import shutil
import stat
from os import stat_result
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable, Iterable, Iterator, Mapping

from .. import fs
from ..errors import ConfigError, Denied, LimitExceeded
from ..strings import UNSAFE
from .queues import NAME, _name

#: Mechanism bounds, following kernel/queues.py: declarations, the fact names
#: forming an identity, and strings in facts or configured identities.
MAX_DECLARATIONS = 64
MAX_IDENTITY_KEYS = 32
MAX_STRING = 255
MAX_MOUNT_RULES = 64
MAX_STAGED_PATHS = 32
MODES = ("ro", "rw")
_DECLARATION_KEYS = frozenset({"identity_from", "identity_value", "mounts", "paths"})
_MOUNT_KEYS = frozenset({"mode", "when"})
_STATUS = "status.json"


def _string(value: Any, where: str, error: type[Exception]) -> str:
    if (not isinstance(value, str) or not value or len(value) > MAX_STRING
            or UNSAFE.search(value)):
        raise error(f"{where} must be a nonempty single-line string of at most "
                    f"{MAX_STRING} characters")
    return value


def _config_string(value: Any, where: str) -> str:
    return _string(value, where, ConfigError)


def _runtime_string(value: Any, where: str) -> str:
    return _string(value, where, Denied)


def _table(raw: Any, allowed: frozenset[str], where: str) -> None:
    if not isinstance(raw, Mapping):
        raise ConfigError(f"{where} must be a table")
    unknown = set(raw) - allowed
    if unknown:
        raise ConfigError(f"Unknown keys in {where}: {', '.join(sorted(map(repr, unknown)))}")


@dataclasses.dataclass(frozen=True)
class MountRule:
    """One mode granted when every named fact equals its configured value."""
    mode: str
    when: Mapping[str, str]


@dataclasses.dataclass(frozen=True)
class PersistentDirectory:
    """A declared directory with a fact-derived identity and ordered mounts."""
    name: str
    identity_from: tuple[str, ...]
    identity_value: str | None
    mounts: tuple[MountRule, ...]
    paths: tuple[str, ...] = ()

    def manifest(self) -> dict:
        return {"name": self.name, "identity_from": self.identity_from,
                "identity_value": self.identity_value, "paths": self.paths,
                "mounts": [{"mode": rule.mode, "when": dict(rule.when)} for rule in self.mounts]}


@dataclasses.dataclass(frozen=True)
class PersistentAccess:
    """A context-scoped data path and its state at admission."""

    path: Path
    identity: str
    mode: str
    was_complete: bool
    _committed: bool = dataclasses.field(default=False, init=False, repr=False, compare=False)
    _active: bool = dataclasses.field(default=True, init=False, repr=False, compare=False)

    @property
    def owner(self) -> Path:
        return self.path.parent / "owner"

    def commit(self) -> None:
        """Signal successful writable use; publication waits for normal context exit."""
        if not self._active:
            raise Denied("Persistent access is no longer active")
        if self.mode != "rw":
            raise Denied("Read-only persistent access cannot commit")
        object.__setattr__(self, "_committed", True)


def _mount(raw: Any, where: str) -> MountRule:
    _table(raw, _MOUNT_KEYS, where)
    mode = raw.get("mode")
    if mode not in MODES:
        raise ConfigError(f"{where}.mode must be 'ro' or 'rw'")
    when = raw.get("when")
    if not isinstance(when, Mapping) or len(when) > MAX_IDENTITY_KEYS:
        raise ConfigError(f"{where}.when must be a table of at most "
                          f"{MAX_IDENTITY_KEYS} fact equalities")
    equalities = {_config_string(key, f"{where}.when"):
                  _config_string(value, f"{where}.when[{key!r}]")
                  for key, value in when.items()}
    return MountRule(mode=mode, when=MappingProxyType(equalities))


def valid_staged_paths(paths: Any) -> bool:
    """Shared wire shape for declarations and recorded execution grants."""
    return (isinstance(paths, list) and len(paths) <= MAX_STAGED_PATHS
            and all(isinstance(path, str) and len(path) <= MAX_STRING
                    and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", path) for path in paths)
            and len(set(map(Path, paths))) == len(paths))


def parse_persistent(raw: Any) -> Mapping[str, PersistentDirectory]:
    """Validate all declared persistent directories; refuse the set on error."""
    if not isinstance(raw, Mapping):
        raise ConfigError("persistent must be a table")
    if len(raw) > MAX_DECLARATIONS:
        raise ConfigError(f"persistent has more than {MAX_DECLARATIONS} declarations")
    result = {}
    for name, spec in raw.items():
        where = f"persistent.{name}"
        _name(name, where)
        _table(spec, _DECLARATION_KEYS, where)
        raw_identity = spec.get("identity_from", [])
        if not isinstance(raw_identity, list) or len(raw_identity) > MAX_IDENTITY_KEYS:
            raise ConfigError(f"{where}.identity_from must be a list of at most "
                              f"{MAX_IDENTITY_KEYS} fact names")
        identity_from = tuple(_config_string(key, f"{where}.identity_from")
                              for key in raw_identity)
        if len(set(identity_from)) != len(identity_from):
            raise ConfigError(f"{where}.identity_from has duplicates")
        identity_value = None
        if "identity_value" in spec:
            identity_value = _config_string(spec["identity_value"], f"{where}.identity_value")
        if identity_from and identity_value is not None:
            raise ConfigError(f"{where} cannot combine identity_from with identity_value")
        if not identity_from and identity_value is None:
            raise ConfigError(f"{where} requires identity_from or identity_value")
        raw_mounts = spec.get("mounts")
        if not isinstance(raw_mounts, list) or len(raw_mounts) > MAX_MOUNT_RULES:
            raise ConfigError(f"{where}.mounts must be a list of at most {MAX_MOUNT_RULES} rules")
        mounts = tuple(_mount(rule, f"{where}.mounts[{index}]")
                       for index, rule in enumerate(raw_mounts))
        paths = spec.get("paths", [])
        if not valid_staged_paths(paths):
            raise ConfigError(f"{where}.paths must list at most {MAX_STAGED_PATHS} paths "
                              "with unique top-level directory names")
        if paths:
            if any(item.paths for item in result.values()):
                raise ConfigError("Only one persistent directory may stage paths")
            if identity_from != ("execution",) or any(
                    rule.mode != "rw" or not {"kind"} <= set(rule.when) <= {"kind", "path"}
                    or rule.when.get("path", paths[0]) not in paths for rule in mounts):
                raise ConfigError(f"{where}: staged paths require execution identity and rw rules by kind")
        result[name] = PersistentDirectory(name=name, identity_from=identity_from,
                                           identity_value=identity_value, mounts=mounts, paths=tuple(paths))
    return MappingProxyType(result)


def identity_for(declaration: PersistentDirectory, facts: Mapping[str, str]) -> str:
    """Digest exactly the declared identity facts, or return the configured literal."""
    if not isinstance(declaration, PersistentDirectory):
        raise Denied("Invalid persistent directory declaration")
    identity_from = declaration.identity_from
    if declaration.identity_value is not None:
        if not isinstance(identity_from, tuple) or identity_from:
            raise Denied("identity_value cannot be combined with identity_from; "
                         "literal declarations require an empty identity_from tuple")
        return _runtime_string(declaration.identity_value, "identity_value")
    if (not isinstance(identity_from, tuple) or not identity_from
            or len(identity_from) > MAX_IDENTITY_KEYS):
        raise Denied("identity_from must be a nonempty bounded tuple without identity_value")
    keys = tuple(_runtime_string(key, "identity_from") for key in identity_from)
    if len(set(keys)) != len(keys):
        raise Denied("identity_from has duplicates")
    if not isinstance(facts, Mapping):
        raise Denied("facts must be a table")
    selected = {}
    for key in keys:
        if key not in facts:
            raise Denied(f"identity fact {key!r} is missing")
        selected[key] = _runtime_string(facts[key], f"identity fact {key!r}")
    return fs.digest(fs.canonical(selected))


def mount_mode(declaration: PersistentDirectory, execution_facts: Mapping[str, str]) -> str | None:
    """Mode of the first mount rule whose fact equalities all match, else None."""
    if not isinstance(declaration, PersistentDirectory):
        raise Denied("Invalid persistent directory declaration")
    if not isinstance(execution_facts, Mapping):
        raise Denied("facts must be a table")
    if len(declaration.mounts) > MAX_MOUNT_RULES:
        raise Denied("mounts exceed their bound")
    for rule in declaration.mounts:
        if not isinstance(rule, MountRule) or rule.mode not in MODES:
            raise Denied("Invalid mount rule")
        when = rule.when
        if not isinstance(when, Mapping) or len(when) > MAX_IDENTITY_KEYS:
            raise Denied("Invalid mount equalities")
        matched = True
        for key, expected in when.items():
            key = _runtime_string(key, "mount fact")
            expected = _runtime_string(expected, f"mount fact {key!r}")
            if execution_facts.get(key) != expected:
                matched = False
                break
        if matched:
            return rule.mode
    return None


def _runtime_name(name: Any, where: str) -> str:
    if not isinstance(name, str) or not NAME.fullmatch(name):
        raise Denied(f"{where} name must be a lowercase identifier")
    return name


def _path_info(path: Path, kind: int, *, missing_ok: bool = False) -> stat_result | None:
    try:
        info = path.lstat()
    except FileNotFoundError as exc:
        if missing_ok:
            return None
        raise Denied(f"Missing persistent path: {path.name}") from exc
    if (stat.S_IFMT(info.st_mode) != kind
            or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        raise Denied(f"Unsafe persistent path: {path.name}")
    return info


def _directory(path: Path, *, create: bool) -> None:
    if create:
        with contextlib.suppress(FileExistsError):
            path.mkdir(mode=0o700)
    _path_info(path, stat.S_IFDIR)


def select_staged(root: Path, identity: str | None, guard: Path,
                  current: Callable[[], str | None]) -> None:
    """Replace the staged group under its stable, cross-identity writer lock.

    The caller excludes all transfers for the lifetime of each use. No
    command mounts this root. The pointer is written before materialization
    and stays on the former owner until retirement completes. A released
    slot remembers that fact to fence a stale writer after removal.
    """
    if not fs.held(guard) or (identity is not None and not fs.DIGEST.fullmatch(identity)):
        raise Denied("Invalid staged ownership")
    desired = identity.encode("ascii") if identity is not None else b"-"
    if _path_info(root, stat.S_IFDIR, missing_ok=True) is None:
        if identity is None:
            return
        _directory(root, create=True)
    if _path_info(root / "current", stat.S_IFREG, missing_ok=True) is not None:
        raw = fs.safe_read(root, "current", 64)
        if raw != b"-" and not re.fullmatch(b"[a-f0-9]{64}", raw):
            raise Denied("Invalid staged identity")
        if raw != desired and current() != identity:
            raise Denied("Staged directory configuration changed")
        if raw != b"-":
            old = root / raw.decode("ascii")
            retired = root / ("retiring-" + old.name)
            # Resume an interrupted removal, even on configuration rollback.
            if _path_info(retired, stat.S_IFDIR, missing_ok=True) is not None:
                shutil.rmtree(retired)
            if raw != desired and _path_info(old, stat.S_IFDIR, missing_ok=True) is not None:
                old.rename(retired)
                fs.sync_dir(root)
                shutil.rmtree(retired)
        if raw == desired:
            return
    fs.safe_write(root, "current", desired)


def discard_staged(root: Path, group: Path, children: tuple[str, ...] | None) -> None:
    """Discard named children, or the entire group for an exclusive owner.

    Caller holds exclusion and commands are quiescent. Unlink a malformed
    group itself, never descend through a link.
    """
    from .. import platform
    parts = fs.relative_parts(group.relative_to(root).as_posix())
    if not fs.DIGEST.fullmatch(parts[-1]):
        raise Denied("Invalid staged identity")
    if children is not None and any(len(fs.relative_parts(name)) != 1 for name in children):
        raise Denied("Invalid staged paths")
    pinned = platform.HAS_OPENAT and platform.HAS_DIR_FD and shutil.rmtree.avoids_symlink_attacks
    with contextlib.suppress(FileNotFoundError), contextlib.ExitStack() as stack:
        fd = None
        parent = root

        def enter(path):
            nonlocal fd
            fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            stack.callback(os.close, fd)

        if pinned:
            enter(root)
            for part in parts[:-1]:
                enter(part)
        else:
            parent = fs._check_read_components(root, str(group.parent), parts[:-1])

        def discard(name, *, descend=False):
            path = name if pinned else parent / name
            info = os.stat(path, dir_fd=fd, follow_symlinks=False)
            if not stat.S_ISDIR(info.st_mode):
                os.unlink(path, dir_fd=fd)
            elif getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
                os.rmdir(path, dir_fd=fd)
            elif descend:
                return True
            else:
                shutil.rmtree(path, dir_fd=fd)
            return False

        if discard(parts[-1], descend=children is not None):
            if pinned:
                enter(parts[-1])
            parent = group
            for name in children:
                with contextlib.suppress(FileNotFoundError):
                    discard(name)


class InvalidStagedEntry(Denied):
    """The selected source leaf exists but is not a real directory."""


def stage_directories(root: Path, source: Path, destination: Path, names: tuple[str, ...], *,
                      create_missing: bool) -> None:
    """Move a selection between disjoint, quiescent trees under host exclusion.

    Validate the entire selection before moving anything. Each rename is
    atomic, not the batch: the owner must handle interrupted transfers.
    """
    if source.is_relative_to(destination) or destination.is_relative_to(source):
        raise Denied("Overlapping directory trees")
    for base in (source, destination):
        current = root
        for part in fs.relative_parts(base.relative_to(root).as_posix()):
            current /= part
            if _path_info(current, stat.S_IFDIR, missing_ok=True) is None:
                break
    moves = {}
    for name in names:
        if len(fs.relative_parts(name)) != 1:
            raise Denied("Expected a top-level directory name")
        target = destination / name
        if target in moves or fs.path_present(target):
            raise Denied("Directory destination is occupied")
        previous = source / name
        try:
            moves[target] = previous if _path_info(previous, stat.S_IFDIR, missing_ok=True) else None
        except Denied as exc:
            raise InvalidStagedEntry(name) from exc
    fs.mkdir(destination)
    for target, previous in moves.items():
        if previous is not None:
            previous.replace(target)
        elif create_missing:
            target.mkdir(mode=0o700)


def _is_complete(instance: Path, complete: bytes, maximum: int) -> bool:
    # Compare exact canonical bytes: malformed or noncanonical records, stale
    # identities, and incomplete records are not proof of completion.
    try:
        return fs.safe_read(instance, _STATUS, maximum) == complete
    except (OSError, Denied, LimitExceeded):
        return False


@contextlib.contextmanager
def access_persistent(root: Path, declaration: PersistentDirectory, facts: Mapping[str, str],
                      execution_facts: Mapping[str, str], *,
                      exclusive: bool = False, blocking: bool = True) -> Iterator[PersistentAccess | None]:
    """Access a declared instance under a trusted, host-only storage root.

    Expose only the yielded path in the selected mode and only for the context
    lifetime. No match touches no storage. Writable access invalidates prior
    completion before yielding and leaves recovery of the data to the caller.
    """
    mode = mount_mode(declaration, execution_facts)
    if mode is None:
        yield None
        return
    identity = identity_for(declaration, facts)
    name = _runtime_name(declaration.name, "persistent directory")
    # The prefix also avoids reserved platform names such as CON and NUL.
    base = root / f"state-{name}"
    writable = mode == "rw"
    _directory(root, create=writable)
    _directory(base, create=writable)
    guard = base / "access.lock"
    info = _path_info(guard, stat.S_IFREG, missing_ok=writable)
    if info is not None and info.st_nlink != 1:
        raise Denied("Persistent lock must not be hardlinked")
    acquire = fs.lock if writable or exclusive else fs.shared_lock
    with acquire(guard, blocking=blocking, create=writable):
        instance = base / fs.digest(identity.encode("utf-8"))
        _directory(instance, create=writable)
        _require_idle(instance)
        path = instance / "data"
        existed = _path_info(path, stat.S_IFDIR, missing_ok=writable) is not None
        complete = fs.canonical({"identity": identity, "status": "complete"})
        incomplete = fs.canonical({"identity": identity, "status": "incomplete"})
        was_complete = existed and _is_complete(instance, complete, len(incomplete))
        if writable:
            fs.safe_write(instance, _STATUS, incomplete)
            if not existed:
                # Do not let a crash while recreating data make stale evidence valid.
                _directory(path, create=True)
        elif not was_complete:
            raise Denied("Persistent instance is not complete for its identity")
        access = PersistentAccess(path, identity, mode, was_complete)
        try:
            yield access
            if access._committed:
                _directory(path, create=False)
                fs.safe_write(instance, _STATUS, complete)
        finally:
            object.__setattr__(access, "_active", False)


def remove_unreferenced_instance(root: Path, instance: tuple[str, str],
                                 is_referenced: Callable[[str, str], bool], *,
                                 blocking: bool = True) -> bool:
    """Remove one explicit instance only when its reference check is false.

    The reference query runs under the same stable declaration lock as access.
    Callers serialize mutations to that reference view with this lock; the query
    must not reacquire persistent access. This operation neither scans for
    candidates nor creates missing state.
    """
    name, identity = _pair(instance, "instance")
    if not isinstance(root, Path):
        raise Denied("persistent root must be a path")
    if not callable(is_referenced):
        raise Denied("is_referenced must be callable")
    if type(blocking) is not bool:
        raise Denied("blocking must be boolean")
    if _path_info(root, stat.S_IFDIR, missing_ok=True) is None:
        return False
    base = root / f"state-{name}"
    if _path_info(base, stat.S_IFDIR, missing_ok=True) is None:
        return False
    directory = base / fs.digest(identity.encode("utf-8"))
    if _path_info(directory, stat.S_IFDIR, missing_ok=True) is None:
        return False
    guard = base / "access.lock"
    info = _path_info(guard, stat.S_IFREG)
    if info.st_nlink != 1:
        raise Denied("Persistent lock must not be hardlinked")
    with fs.reuse_owned_locks((guard,)), fs.lock(guard, blocking=blocking, create=False):
        # Recheck after locking: another cleaner may have removed this exact
        # candidate while this caller waited.
        if _path_info(directory, stat.S_IFDIR, missing_ok=True) is None:
            return False
        _require_idle(directory)
        live = is_referenced(name, identity)
        if type(live) is not bool:
            raise Denied("reference check must return a boolean")
        if live:
            return False
        incomplete = fs.canonical({"identity": identity, "status": "incomplete"})
        # Revoke read-only admission before recursive removal. A partial delete
        # therefore remains unmountable after an exception or process death.
        fs.safe_write(directory, _STATUS, incomplete)
        shutil.rmtree(directory)
        fs.sync_dir(base)
        return True


def _pair(item: Any, where: str) -> tuple[str, str]:
    if not isinstance(item, (tuple, list)) or len(item) != 2:
        raise Denied(f"{where} must be a (name, identity) pair")
    return (_runtime_name(item[0], where), _runtime_string(item[1], f"{where} identity"))


def _pairs(items: Iterable[Any], where: str) -> set[tuple[str, str]]:
    # Liveness answers for any number of instances: callers pass the iterables
    # they already hold, so per-call work is bounded by what the caller can list.
    # Each pair is still validated; declarations, keys and strings stay bounded.
    try:
        iterator = iter(items)
    except TypeError:
        raise Denied(f"{where} must be iterable") from None
    return {_pair(item, where) for item in iterator}


def unreferenced(instances: Iterable[tuple[str, str]],
                 referenced: Iterable[tuple[str, str]]) -> frozenset[tuple[str, str]]:
    """Instances with no reference, irrespective of who holds the references."""
    live = _pairs(referenced, "reference")
    return frozenset(pair for pair in _pairs(instances, "instance") if pair not in live)


def _require_idle(instance: Path) -> None:
    if _path_info(instance / "owner", stat.S_IFREG, missing_ok=True) is not None:
        raise Denied("Persistent directory requires container recovery")


def select_instances(root: Path, desired: dict[str, str], guard: Path,
                     validate_change: Callable[[], None]) -> None:
    """Reconcile a bounded ownership map before admission under caller exclusion."""
    if not fs.held(guard):
        raise Denied("Persistent selection requires exclusion")
    _directory(root, create=True)
    raw = b"{}\n"
    if _path_info(root / "current", stat.S_IFREG, missing_ok=True) is not None:
        # UTF-8/JSON escaping uses at most six bytes per character.
        raw = fs.safe_read(root, "current", MAX_DECLARATIONS * (6 * MAX_STRING + 80))
    try:
        old = fs.loads_finite(raw)
        if not isinstance(old, dict) or fs.canonical(old) != raw:
            raise ValueError
    except (ValueError, RecursionError):
        raise Denied("Invalid persistent ownership record") from None
    for entries in (old, desired):
        if len(entries) > MAX_DECLARATIONS:
            raise Denied("Invalid persistent ownership count")
        _pairs(entries.items(), "persistent ownership")
    if old != desired:
        validate_change()
        for pair in unreferenced(old.items(), desired.items()):
            remove_unreferenced_instance(root, pair, lambda name, key: desired.get(name) == key,
                                         blocking=False)
        fs.safe_write(root, "current", fs.canonical(desired))
