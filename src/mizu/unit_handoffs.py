"""Durable ownership for queue and routed-failure input delivered by one unit.

Each exact input is journaled before its delivery marker is written. A missing
finish replays only that unit's journal; a durable finish retires it. One unit
per role is protected by admission's role lock, so recovery never races a live
consumer and costs only what that unit handed off.
"""
from __future__ import annotations

import os
import re
import shutil
import stat

from .errors import Denied, LimitExceeded
from .fs import (ATOMIC_WRITE_TEMP_PREFIX, atomic_write, canonical, digest, identifier,
                 loads_finite, managed_directory, path_present, safe_read, sync_dir)

_RUN = re.compile(r"[0-9a-f]{32}\Z")
_FAMILIES = frozenset({"deliveries", "prompt-notices", "failures"})
MAX_ENTRY_BYTES = 8192


def _relative(role, run, family, key):
    identifier(role)
    if not isinstance(run, str) or not _RUN.fullmatch(run) or family not in _FAMILIES:
        raise Denied("Invalid unit handoff binding")
    if not isinstance(key, str) or not re.fullmatch(r"[0-9a-f]{64}", key):
        raise Denied("Invalid unit handoff key")
    return f"handoffs/{role}/{run}/{family}/{key}.json"


def record(project, role, run, family, item) -> None:
    """Persist one exact handoff item before its durable delivery is written."""
    path = _relative(role, run, family, digest(canonical(item)))
    row = {"schema": 1, "role": role, "run": run, "family": family, "item": item}
    raw = canonical({"record": row, "digest": digest(canonical(row))})
    if len(raw) > MAX_ENTRY_BYTES:
        raise LimitExceeded("Unit handoff entry exceeds its format bound")
    parent = path.rpartition("/")[0]
    managed_directory(project.root, parent, create=True)
    target = project.root / path
    atomic_write(target, raw, exclusive=True)


def preserve_finished(project, role, run) -> None:
    """Retain a durable finish fact if role-health persistence was unavailable."""
    identifier(role)
    if not isinstance(run, str) or not _RUN.fullmatch(run):
        raise Denied("Invalid unit handoff binding")
    relative = f"handoffs/{role}/{run}/finished.json"
    managed_directory(project.root, relative.rpartition("/")[0], create=True)
    row = {"schema": 1, "role": role, "run": run}
    raw = canonical({"record": row, "digest": digest(canonical(row))})
    atomic_write(project.root / relative, raw, exclusive=True)


def _finished_marker(project, role, run) -> bool:
    relative = f"handoffs/{role}/{run}/finished.json"
    if not path_present(project.root / relative):
        return False
    data = safe_read(project.root, relative, MAX_ENTRY_BYTES)
    try:
        envelope = loads_finite(data)
        row = envelope["record"]
        if (type(envelope) is not dict or set(envelope) != {"record", "digest"}
                or envelope["digest"] != digest(canonical(row))
                or type(row) is not dict or row != {"schema": 1, "role": role, "run": run}
                or canonical(envelope) != data):
            raise Denied("Corrupt finished unit handoff")
    except (TypeError, ValueError, KeyError, RecursionError) as exc:
        raise Denied("Corrupt finished unit handoff") from exc
    return True


def _finish_intent(project, run) -> bool:
    relative = f"runs/{run}/finish-intent.json"
    path = project.root / relative
    if not path_present(path):
        return False
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise Denied("Unsafe unit finish intent")
    safe_read(project.root, relative, 1024 * 1024)
    return True


def _entries(project, role, run):
    result = {family: [] for family in _FAMILIES}
    if not managed_directory(project.root, f"handoffs/{role}"):
        return result
    base = project.root / "handoffs" / role / run
    try:
        info = base.lstat()
    except FileNotFoundError:
        return result
    if not stat.S_ISDIR(info.st_mode):
        raise Denied("Unsafe unit handoff directory")
    for family in _FAMILIES:
        relative = f"handoffs/{role}/{run}/{family}"
        if not managed_directory(project.root, relative):
            continue
        directory = project.root / relative
        with os.scandir(directory) as scan:
            names = sorted(entry.name for entry in scan)
        for name in names:
            if name.startswith(ATOMIC_WRITE_TEMP_PREFIX):
                path = directory / name
                info = path.lstat()
                if not stat.S_ISREG(info.st_mode):
                    raise Denied("Unsafe unit handoff temporary")
                path.unlink()
                sync_dir(directory)
                continue
            if not re.fullmatch(r"[0-9a-f]{64}\.json", name):
                raise Denied("Invalid unit handoff filename")
            data = safe_read(project.root, f"{relative}/{name}", MAX_ENTRY_BYTES)
            try:
                envelope = loads_finite(data)
                row = envelope["record"]
                if (type(envelope) is not dict or set(envelope) != {"record", "digest"}
                        or envelope["digest"] != digest(canonical(row))
                        or type(row) is not dict or set(row) != {"schema", "role", "run", "family", "item"}
                        or type(row["schema"]) is not int or row["schema"] != 1
                        or row["role"] != role or row["run"] != run or row["family"] != family
                        or not isinstance(row["item"], dict)
                        or (family in ("deliveries", "prompt-notices") and
                            (set(row["item"]) != {"queue", "seq"}
                             or not isinstance(row["item"]["queue"], str)
                             or not re.fullmatch(r"[a-z][a-z0-9_-]{0,62}", row["item"]["queue"])
                             or type(row["item"]["seq"]) is not int or row["item"]["seq"] < 1))
                        or digest(canonical(row["item"])) != name[:-5]
                        or canonical(envelope) != data):
                    raise Denied("Corrupt unit handoff entry")
            except (TypeError, ValueError, KeyError, RecursionError) as exc:
                raise Denied("Corrupt unit handoff entry") from exc
            result[family].append(row["item"])
    return result


def _wake(project, role):
    config = project.config
    configured = config.roles.get(role)
    return bool(configured is not None and (
        configured.daemon or "queue" in configured.event_wakes
        or any(rule.queue is not None or rule.event == "queue" for rule in configured.wake_rules)))


def _clear(project, role, run):
    identifier(role)
    if not isinstance(run, str) or not _RUN.fullmatch(run):
        raise Denied("Invalid unit handoff binding")
    if not managed_directory(project.root, f"handoffs/{role}"):
        return
    base = project.root / "handoffs" / role / run
    try:
        entry = base.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISDIR(entry.st_mode):
        raise Denied("Unsafe unit handoff directory")
    shutil.rmtree(base)
    parent = base.parent
    sync_dir(parent)
    for directory in (parent, parent.parent):
        try:
            directory.rmdir()
        except OSError:
            break
        sync_dir(directory.parent)


def _pending_runs(project, role):
    identifier(role)
    if not managed_directory(project.root, "handoffs"):
        return ()
    if not managed_directory(project.root, f"handoffs/{role}"):
        return ()
    directory = project.root / "handoffs" / role
    try:
        info = directory.lstat()
    except FileNotFoundError:
        return ()
    if not stat.S_ISDIR(info.st_mode):
        raise Denied("Unsafe role handoff directory")
    with os.scandir(directory) as scan:
        names = sorted(entry.name for entry in scan)
    if any(not _RUN.fullmatch(name) for name in names):
        raise Denied("Invalid role handoff directory entry")
    return tuple(names)


def recover_pending(project, role) -> bool:
    """Recover every exact unit journal while the caller owns role exclusion."""
    from .run_health import read_health
    health = read_health(project, role)
    if health is None:
        return False
    for run in _pending_runs(project, role):
        if health.get("last_run") == run and health.get("last_unit_finished") is True:
            seal(project, role, run)
        elif (health.get("last_run") == run and health.get("last_unit_finished") is False
              or _finished_marker(project, role, run) or _finish_intent(project, run)):
            if not recover(project, role, run):
                return False
        else:
            return False
    return True


def recover_role(project, role) -> bool:
    """Recover crashed units without racing an active role execution."""
    from .admission import role_exclusion
    from .errors import Busy
    from .fs import lock
    try:
        if not _pending_runs(project, role):
            return True
        with lock(role_exclusion(project.root, role), blocking=False):
            return recover_pending(project, role)
    except Busy:
        return False
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError):
        return False


def recover(project, role, run) -> bool:
    """Release exact inputs from an unsealed unit, or retire a sealed journal."""
    identifier(role)
    if not isinstance(run, str) or not _RUN.fullmatch(run):
        return False
    items = _entries(project, role, run)
    finished = _finished_marker(project, role, run) or _finish_intent(project, run)
    if finished:
        from .run_health import read_health, record_sealed_unit
        health = read_health(project, role)
        if (not isinstance(health, dict) or health.get("last_run") != run
                or health.get("last_unit_finished") is not True):
            record_sealed_unit(project, role, run, {})
            health = read_health(project, role)
        if (not isinstance(health, dict) or health.get("last_run") != run
                or health.get("last_unit_finished") is not True):
            return False
        _clear(project, role, run)
        return True
    wake = _wake(project, role)
    actor = f"role:{role}"
    store = project.kernel_queues
    for row in items["deliveries"]:
        store.release_delivery(row["queue"], row["seq"], actor, run, wake=wake)
    for row in items["prompt-notices"]:
        store.release_prompt_notice(row["queue"], row["seq"], actor, run, wake=wake)
    if items["failures"]:
        from .failure_events import release_delivery
        release_delivery(project, role, items["failures"])
    _clear(project, role, run)
    return True


def seal(project, role, run) -> None:
    """Retire this unit's journal after the durable finish settlement."""
    _clear(project, role, run)
