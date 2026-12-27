"""Per-run activity accounting for runtime Contexts."""
from __future__ import annotations

import contextlib
import time

from .errors import Denied, LimitExceeded
from .fs import (atomic_write, canonical, identifier, loads_finite, managed_directory, now, path_present,
                 safe_read_managed, safe_write, sync_dir, unique_object)
from .run_records import run_id, stamp

# One admission pointer or bounded live gauge, never an activity history.
_RECORD_BYTES = 64 * 1024
_GAUGE = ("activity", "activity_since", "activity_seconds", "activity_total_seconds")


def _read(root, name):
    try:
        raw = safe_read_managed(root, name, _RECORD_BYTES)
        value = loads_finite(raw, object_pairs_hook=unique_object)
        if isinstance(value, dict):
            return value
    except (OSError, LimitExceeded, ValueError, RecursionError) as exc:
        raise Denied("Unavailable activity record") from exc
    raise Denied("Invalid activity record")


def active_pointer(root, role):
    name = f"active/{identifier(role)}.json"
    if not managed_directory(root, "active") or not path_present(root / name):
        return None
    record = _read(root, name)
    if record.get("role") != role:
        raise Denied("Invalid active role")
    try:
        stamp(record.get("started_at"))
    except (ValueError, OverflowError, OSError) as exc:
        raise Denied("Invalid active start") from exc
    return {"run": run_id(record.get("run")), "role": role, "started_at": record["started_at"]}


def clear_active(root, role, run, *, durable=False):
    """Under role exclusion, remove only this admission's pointer."""
    record = active_pointer(root, role)
    if record and record["run"] == run:
        path = root / "active" / f"{role}.json"
        path.unlink()
        if durable:
            sync_dir(path.parent)


def activate(stack, project, role, run, started_at):
    """Only admission writes the pointer, including on selector re-entry."""
    def clear():
        with contextlib.suppress(OSError, Denied):
            clear_active(project.root, role, run)

    managed_directory(project.root, "active", create=True)
    stack.callback(clear)
    safe_write(project.root, f"active/{identifier(role)}.json",
               canonical({"run": run_id(run), "role": role, "started_at": started_at}))


def active_view(root, role):
    """Join the sampled pointer with its own run's optional gauge."""
    try:
        record = active_pointer(root, role)
    except (Denied, OSError):
        return {"status": "unavailable", "record": None}
    if record is None:
        return {"status": "absent", "record": None}
    run = record["run"]
    with contextlib.suppress(Denied, KeyError, OSError):
        gauge = _read(root, f"runs/{run}/activity.json")
        if (type(gauge.get("schema")) is int and gauge["schema"] == 1
                and gauge["run"] == run and gauge["role"] == role and gauge["parent_run"] is None):
            record.update({key: gauge[key] for key in _GAUGE})
    return {"status": "current", "record": record}


def activity_bucket(context) -> str:
    if context._activity_join is not None:
        return "join:" + context._activity_join
    if context._activity_operation is not None:
        kind = "local_exec" if context._activity_operation in ("exec", "experiment", "verify") else "tool"
        return kind + ":" + context._activity_operation
    if context.request_deadlines:
        return "model_request"
    return "other"


def activity_change(context, change, *, count: str | None = None) -> None:
    current = time.monotonic()
    context._activity_seconds[context._activity_current] = (
        context._activity_seconds.get(context._activity_current, 0.0)
        + max(0.0, current - context._activity_last))
    # Advance the accounting boundary even if a state mutation fails, then
    # derive the bucket from the state that actually remains. This prevents
    # an exception from charging the same interval again on the next read.
    context._activity_last = current
    try:
        change()
    finally:
        context._activity_current = activity_bucket(context)
    if context._activity_current != context._activity_published:
        publish_activity(context)
    if count is not None:
        context._activity_counts[count] = context._activity_counts.get(count, 0) + 1


def publish_activity(context) -> None:
    """Best-effort publish the bounded live activity gauge."""
    parent = getattr(context, "parent_run", None)
    if context._run_started_at is None and not parent:
        return
    try:
        seconds = dict(context._activity_seconds)
        total = sum(seconds.values())
        seconds[context._activity_current] = seconds.get(context._activity_current, 0.0)
        gauge = {"activity": context._activity_current,
                 "activity_since": now(),
                 "activity_seconds": {key: round(value, 3) for key, value in sorted(seconds.items())},
                 "activity_total_seconds": round(total, 3)}
        # The gauge describes a running process; readers only need the
        # complete file, never its survival of a crash.
        data = canonical({
            "schema": 1, "run": context.run_dir.name, "role": context.role.name,
            "parent_run": parent, **gauge})
        if len(data) > _RECORD_BYTES:
            return
        atomic_write(context.run_dir / "activity.json", data, durable=False)
        context._activity_published = context._activity_current
    except Exception:
        return


def activity_summary(context) -> dict:
    """Return bounded exclusive wall-time totals for this Context only."""
    with context.mutex:
        current = time.monotonic()
        seconds = dict(context._activity_seconds)
        seconds[context._activity_current] = (
            seconds.get(context._activity_current, 0.0)
            + max(0.0, current - context._activity_last))
        return {"schema": 1, "elapsed_seconds": round(current - context._activity_origin, 6),
                "exclusive_seconds": {key: round(value, 6)
                                      for key, value in sorted(seconds.items())},
                "counts": dict(sorted(context._activity_counts.items())),
                "max_concurrent_model_requests": context._activity_max_requests,
                "open_model_requests": len(context.request_deadlines),
                "reaped_model_requests": context._activity_reaped_requests}
