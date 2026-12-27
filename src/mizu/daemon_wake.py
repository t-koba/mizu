"""Resident daemon wake detection with a bounded degraded fallback.

A settled daemon must not re-read configuration, rebuild its project, or run
full admission on a fixed idle tick. It fingerprints a fixed set of authoritative
paths and normally blocks on native notifications until a change, exact deadline,
or stop. If native watching is unavailable or incomplete, the caller's configured
recovery interval bounds metadata-only polling of that same fixed set. A changed
fingerprint is only a reason to look: admission still reads durable state and
decides whether a role may run.

Detection relies on writer-published top-level hints plus exact deadlines,
never traversal of retained state: writers bump a fixed watched directory when
a nested revision is committed, and delayed appends carry a ``deliver_at``
deadline supplied by the caller.  The fingerprint stats a fixed set of paths,
so its cost is independent of how many retained files or entity
directories exist. The project root itself is deliberately not watched: its
mtime churns with ledger journal files and would wake the daemon on every pass.  Nothing here reads file contents or
enumerates directories.
"""
from __future__ import annotations

import json
import math
import time
from pathlib import Path

# Every top-level input that admission can read, plus the directories where
# writers publish nested hints. A negative admission result is memoized until
# this fingerprint changes or an actionable deadline lapses, so an unwatched
# readiness input would keep a settled daemon asleep indefinitely. These are
# fixed paths only: no traversal of retained state.
WATCHED_FILES = (
    "control.json", "current.json", "PROJECT.md", "goal.md", "project.toml",
    "bridge.json",
)

WATCHED_DIRS = (
    "wake", "queues", "histories", "snapshots", "check-jobs", "waits", "spool/editor",
    "active", "health", "health/pauses", "health/events", "health/events/success",
    "role-state", "routing", "selection", "observed", "shared-records",
)

# Deployment-declared project-root paths (``extra_files``/``extra_dirs``) are
# fingerprinted and watched alongside the fixed host set above; the host names
# no deployment queue or record directory itself.


def fingerprint(root: Path | None, config_file: Path | None = None,
                *, config_files=(), extra_files=(), extra_dirs=()) -> tuple:
    """Return a metadata-only fingerprint of the authoritative paths.

    Missing paths contribute a stable sentinel.  The fingerprint changes when a
    watched file is created, replaced, resized or rewritten, or when a watched
    directory gains, loses or replaces a direct child. ``config_file`` is the
    root deployment config path and ``config_files`` is its bounded authoritative
    input set (the root plus every transitive ``include`` actually loaded); each
    is statted once, in that order, before the project-root rows. A config edit
    therefore wakes a settled daemon even when there is no project or deadline.
    """
    rows = []
    authoritative = []
    if config_file is not None:
        authoritative.append(config_file)
    for path in config_files:
        if path not in authoritative:
            authoritative.append(path)
    for path in authoritative:
        try:
            st = path.stat()
            rows.append(("config", str(path),
                         (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)))
        except (OSError, TypeError, ValueError):
            rows.append(("config", str(path), None))
    if root is None:
        return tuple(rows)
    for name in dict.fromkeys((*WATCHED_FILES, *extra_files)):
        try:
            st = (root / name).stat()
            rows.append((name, (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)))
        except (OSError, TypeError, ValueError):
            rows.append((name, None))
    for name in dict.fromkeys((*WATCHED_DIRS, *extra_dirs)):
        try:
            st = (root / name).stat()
            rows.append((name, (st.st_dev, st.st_ino, st.st_mtime_ns)))
        except (OSError, TypeError, ValueError):
            rows.append((name, None))
    return tuple(rows)


def wait(stop, root: Path | None, baseline: tuple, deadline: float | None,
         poll: float | None = None, config_file: Path | None = None,
         *, config_files=(), fallback_poll: float | None = None,
         extra_files=(), extra_dirs=()) -> str:
    """Block until state changes, ``deadline`` passes, or ``stop`` is set.

    ``deadline`` is a monotonic instant. ``fallback_poll`` is used only when a
    native backend or one of its fixed-path registrations is unavailable; a
    healthy native wait remains tick-free. Returns ``"change"``, ``"deadline"``
    or ``"stop"``. A change already present when this is called returns
    immediately, so a change that happens during a state read cannot be lost.
    """
    if poll is None:
        # Production callers leave poll unset: use the platform's native change
        # notification so a settled daemon does no periodic work. An explicit
        # poll keeps the portable loop below (and every existing assertion).
        from . import daemon_notify
        if not daemon_notify.available():
            print(json.dumps({"event": "native_wake_unavailable",
                              "reason": "unsupported_platform"}), flush=True)
            return _wait_unwatchable(stop, root, baseline, deadline,
                                     config_file, config_files, fallback_poll,
                                     extra_files, extra_dirs)
        try:
            return _wait_native(stop, root, baseline, deadline,
                                config_file, config_files, fallback_poll,
                                extra_files, extra_dirs)
        except OSError as exc:
            # An unusable backend is a reported fact. Use the configured
            # recovery interval only in this degraded path; healthy native waits
            # retain zero periodic work.
            print(json.dumps({"event": "native_wake_unavailable",
                              "error": str(exc)}), flush=True)
            return _wait_unwatchable(stop, root, baseline, deadline,
                                     config_file, config_files, fallback_poll,
                                     extra_files, extra_dirs)
    return _wait_portable(stop, root, baseline, deadline, poll,
                          config_file, config_files, extra_files, extra_dirs)


def _wait_unwatchable(stop, root, baseline, deadline, config_file, config_files,
                      fallback_poll, extra_files=(), extra_dirs=()) -> str:
    """Recover from missing native coverage without an indefinite blind wait."""
    if fingerprint(root, config_file, config_files=config_files,
                   extra_files=extra_files, extra_dirs=extra_dirs) != baseline:
        return "change"
    if fallback_poll is not None:
        if (type(fallback_poll) not in (int, float)
                or not math.isfinite(fallback_poll) or fallback_poll <= 0):
            raise ValueError("fallback_poll must be a finite positive interval")
        return _wait_portable(stop, root, baseline, deadline, fallback_poll,
                              config_file, config_files, extra_files, extra_dirs)
    if deadline is None:
        raise ValueError("native wake unavailable without a fallback poll or deadline; "
                         "configure roles.<name>.event_poll_seconds")
    return _wait_signal_only(stop, deadline)


def _wait_signal_only(stop, deadline) -> str:
    """Block on stop or the exact deadline alone: no change detection, no ticks."""
    while not stop.is_set():
        if deadline is None:
            stop.wait()
            return "stop"
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return "deadline"
        stop.wait(remaining)
    return "stop"


def _wait_portable(stop, root, baseline, deadline, poll, config_file, config_files,
                   extra_files=(), extra_dirs=()) -> str:
    while not stop.is_set():
        if fingerprint(root, config_file, config_files=config_files,
                       extra_files=extra_files, extra_dirs=extra_dirs) != baseline:
            return "change"
        now = time.monotonic()
        if deadline is not None and now >= deadline:
            return "deadline"
        sleep_for = poll
        if deadline is not None:
            sleep_for = min(sleep_for, max(0.0, deadline - now))
        if sleep_for <= 0:
            continue
        stop.wait(sleep_for)
    return "stop"


def _wait_native(stop, root, baseline, deadline, config_file, config_files,
                 fallback_poll, extra_files=(), extra_dirs=()) -> str:
    from . import daemon_notify
    while not stop.is_set():
        # A wake is a hint, not authority. Re-arm before blocking again: a
        # directory that first appeared on this wake must be watched before
        # the daemon can see a file restored inside it.
        unwatchable = None
        with daemon_notify.Watcher(root, config_file, config_files, stop,
                                   extra_files, extra_dirs) as watcher:
            # Report the coverage boundary as a fact on every arming: local
            # writes on watched paths wake the daemon, but an accepted watch
            # cannot establish remote-origin delivery, so that is reported as
            # unverified instead of being silently assumed.
            print(json.dumps(daemon_notify.coverage_fact(watcher)), flush=True)
            if watcher.unwatchable:
                unwatchable = watcher.unwatchable
                print(json.dumps({"event": "native_wake_unwatchable",
                                  "paths": [p.name for p in unwatchable]}),
                      flush=True)
            else:
                while not stop.is_set():
                    if fingerprint(root, config_file, config_files=config_files,
                                   extra_files=extra_files, extra_dirs=extra_dirs) != baseline:
                        return "change"
                    now = time.monotonic()
                    if deadline is not None and now >= deadline:
                        return "deadline"
                    watcher.wait(deadline)
                    break
        # Release every watcher resource before a potentially long degraded
        # recovery wait; polling does not depend on the partially armed backend.
        if unwatchable is not None:
            return _wait_unwatchable(stop, root, baseline, deadline,
                                     config_file, config_files, fallback_poll,
                                     extra_files, extra_dirs)
    return "stop"
