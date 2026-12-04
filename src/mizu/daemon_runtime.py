"""Daemon orchestration and per-project VCS poll coordination.

Owns the shared per-project poll lock name, the wall-clock event stamp,
single-tick poll coordination (``poll_project_vcs``) and the resident daemon
loop (``daemon``). ``mizu.runtime`` re-exports these names to preserve its
established import seams.
"""
from __future__ import annotations

import contextlib
import json
import math
import signal
import threading
import time

from . import admission, check_jobs, ci_waits, daemon_wake, editor, queue_facts
from .ci_observation import POLL_STATE_FILE, _clean_ci_failures, _clean_ci_successes
from .ci_polling import _live_ci_branches, poll_ci
from .config import (
    DAEMON_POLICIES, Config, load, role_daemon_spacing_seconds,
    role_event_poll_seconds,
)
from .errors import Busy, ConfigError, Denied, MizuError
from .fs import lock, now, read_json, write_json
from .project import Project
from .role_admission import should_run
from . import scoped_pause
from .vcs_poll_policy import (upstream_fetch_due, vcs_poll_enabled,
                              vcs_poll_interval, vcs_poll_proposals_enabled)
from .vcs_poll_state import _refresh_ci_cache, refresh_poll_state
from .vcs_proposal_poll import poll_proposals
from .vcs_upstream_poll import poll_upstream
from .work_item_waits import next_deadline as next_work_item_deadline

#: Shared per-project poll lock name (state filename lives in ci_observation).
POLL_LOCK_NAME = "vcs-poll.lock"
#: Wake a resident project daemon only while bounded queue migration is pending.
QUEUE_IDENTITY_MIGRATION_RETRY_SECONDS = 1.0


def now_iso() -> str:
    """Wall-clock event stamp for CI polling."""
    return now()


def poll_project_vcs(config, project, state: dict, *, now: float, interval: float) -> list:
    """Poll upstream refs and CI once for a project under the shared lock.

    Schema: ``state`` is daemon in-memory poll state; ``now`` is wall-clock
    seconds; returns the due poll events (possibly empty). Bounds: at most one
    fetch, one CI tick, and one proposal page per call under timeout caps. Trust: host
    side only; refs and CI facts stay external-untrusted. Retry/cancellation:
    no retry; timestamps advance even on failure. Evidence: returned events and
    the shared ``vcs-poll.json`` timestamps. Failure: never raises; a missed
    lock or bad state yields no events.
    """
    try:
        with lock(project.root / "locks" / POLL_LOCK_NAME, blocking=False):
            try:
                shared = read_json(project.root / POLL_STATE_FILE, {})
            except (OSError, ValueError, TypeError):
                shared = {}
            ci_state = refresh_poll_state(state, shared, config, refresh_ci=False)
            events = []
            fetched = poll_upstream(config, project, state, now=now, interval=interval)
            if fetched is not None:
                events.append(fetched)
            # Fetch can delete refs. Discover their lifetime before cache capacity
            # selection, but keep skipped/disabled polls free of ref reads.
            # When the CI tick is not due there is no complete inventory, so
            # defer configured capacity selection (fixed envelope still
            # applies) to avoid evicting live rows via a stale wake ref.
            ci_due = bool(config.vcs.get("command")
                          and upstream_fetch_due(ci_state.get("last_poll"), now, interval))
            live = None
            if ci_due:
                try:
                    live = _live_ci_branches(config, project)
                except (Denied, OSError):
                    pass  # Unknown inventory must not imply branch deletion.
            _refresh_ci_cache(ci_state, shared, config, live_branches=live,
                              defer_branch_cap=not ci_due)
            polled = poll_ci(config, project, ci_state, now=now, interval=interval)
            if polled is not None:
                events.append(polled)
            waited = ci_waits.poll(config, project, state, now=now, interval=interval)
            if waited is not None:
                events.append(waited)
            proposals = poll_proposals(config, project, state, now=now,
                                       interval=interval)
            if proposals is not None:
                events.append(proposals)
            try:
                write_json(project.root / POLL_STATE_FILE,
                           {"last_fetch": state.get("last_fetch"),
                            "last_poll": ci_state.get("last_poll"),
                            "last_proposal_poll": state.get("last_proposal_poll"),
                            "proposal_cursor": state.get("proposal_cursor"),
                            "proposal_refs": state.get("proposal_refs", {}),
                            "proposal_complete_messages": state.get("proposal_complete_messages", {}),
                            "last_ci_wait_poll": state.get("last_ci_wait_poll"),
                            "ci_wait_cursor": state.get("ci_wait_cursor"),
                            "ci_changes_cursor": state.get("ci_changes_cursor"),
                            "ci_changes_pending": state.get("ci_changes_pending"),
                            "ci_changes_epoch": state.get("ci_changes_epoch"),
                            "ci_wait_invalidation": state.get("ci_wait_invalidation"),
                            "failures": _clean_ci_failures(
                                ci_state.get("failures"), config,
                                defer_branch_cap=not ci_due),
                            "successes": _clean_ci_successes(
                                ci_state.get("successes"), config,
                                defer_branch_cap=not ci_due)})
            except (OSError, ValueError, TypeError) as exc:
                # Do not report a proposal page as successful when its cursor
                # and tick timestamp could not be durably resumed. Other VCS
                # polling retains its existing best-effort state semantics.
                proposal_event = next((event for event in events
                                       if event.get("event") == "proposal_poll"), None)
                if proposal_event is not None and proposal_event.get("ok"):
                    message = str(exc) or type(exc).__name__
                    proposal_event.update(
                        ok=False,
                        error=f"Could not persist proposal poll state: {message}"[:512])
            return events
    except Busy:
        return []
    except (OSError, ValueError, TypeError):
        return []


def _config_stamp(config) -> tuple:
    """Cheap identity of the on-disk policy that can change admission."""
    try:
        st = config.file.stat()
        return (st.st_dev, st.st_ino, st.st_mtime_ns)
    except (OSError, AttributeError, TypeError, ValueError):
        return ()


def _queue_migration_baseline(baseline, latest):
    """Ignore this pass's queue-root mtime while preserving every other hint."""
    queue_row = next((row for row in latest if row[0] == "queues"), None)
    if queue_row is None:
        return baseline
    return tuple(queue_row if row[0] == "queues" else row for row in baseline)


def _wait_already_met(project, role_name):
    """Whether a wake fact for the role is already true when its unit ends.

    Only facts another writer produces count: an unseen terminal check result
    or exact check wait, and a due message in a queue that wakes the role. A
    read failure counts as not met, so the unit's own bound still applies.
    """
    try:
        return bool(check_jobs.wake_ready(project, role_name)
                    or queue_facts.due(project, role_name))
    except (MizuError, OSError, ValueError, TypeError, KeyError):
        return False


def _wake_deadline(config, project, name, role_name, ordinary_after,
                   baseline=(), delivery_cache=None,
                   pause_wake_cache=None, queue_migration_pending=False) -> float | None:
    """Earliest monotonic instant at which a quiet daemon re-checks state.

    Every deadline comes from a real fact with no watched-file write: cooldown,
    delayed delivery, probe eligibility, an explicit wait, a check wait, or an
    active queue identity migration's bounded retry.
    Writers publish a fingerprint change for every other state change, so there
    is no fixed idle re-evaluation. Wall-clock facts are converted to the
    monotonic clock exactly once, at computation time.

    ``pause_wake_cache`` is a process-local one-shot guard for an already-due
    scoped-pause end: the same crossed end yields at most one clipped wake.
    It holds at most one wall-clock value and is released when no pause
    candidate exists. ``None`` disables the guard.
    """
    now_mono = time.monotonic()
    now_wall = time.time()
    candidates: list[float] = []
    if queue_migration_pending:
        # Migration owns a real bounded maintenance pass even when no queue
        # writer or reader changes the watched project state.
        candidates.append(now_mono + QUEUE_IDENTITY_MIGRATION_RETRY_SECONDS)
    if ordinary_after > now_mono:
        candidates.append(ordinary_after)
    control = {}
    if project is not None:
        try:
            control = project.control()
        except (MizuError, OSError, ValueError, TypeError, AttributeError):
            control = {}
    # A paused or disarmed project cannot service a recovery probe, so its
    # overdue contribution must not supply a wake deadline. control.json is
    # watched; resuming re-enters admission and re-arms this exact deadline.
    if project is None or (control.get("armed") and not control.get("paused")):
        try:
            from .probes import next_deadline
            probe_at = next_deadline(config, name)
            if probe_at is not None:
                candidates.append(now_mono + max(0.1, probe_at - now_wall))
        except (MizuError, OSError, ValueError):
            pass
    if project is not None and control.get("armed") and not control.get("paused"):
        # A scoped pause can end by wall clock with no writer, so the gate's
        # end is also a wake deadline. Fact ends arrive through watched files.
        # An already-due end is a one-shot edge, not a repeating timer: the
        # same crossed end must not re-arm on every pass while its record
        # persists (periodic roles never retire it at the gate). The
        # process-local cache holds at most one crossed end.
        try:
            pause_at = scoped_pause.next_time_end(
                project, role_name, current_time=now_wall)
            if pause_at is None:
                if pause_wake_cache is not None:
                    pause_wake_cache.clear()
            elif pause_wake_cache is None:
                candidates.append(now_mono + max(0.1, pause_at - now_wall))
            elif pause_at <= now_wall:
                if pause_wake_cache.get("at") != pause_at:
                    pause_wake_cache.clear()
                    pause_wake_cache["at"] = pause_at
                    candidates.append(now_mono + max(0.1, pause_at - now_wall))
            else:
                pause_wake_cache.clear()
                candidates.append(now_mono + max(0.1, pause_at - now_wall))
        except (MizuError, OSError, ValueError, TypeError, AttributeError):
            pass
    if delivery_cache is not None:
        cached = delivery_cache.get("baseline") == baseline
        delivery_at = delivery_cache.get("at") if cached else None
        if cached and delivery_at is not None and delivery_at <= now_wall:
            cached = False  # lapsed: recompute for the next pending delivery
    else:
        cached = False
    if not cached:
        # Scanning queued messages is proportional to retained backlog. Reuse
        # the result until a writer changes the state fingerprint; future
        # delayed appends bump the wake directory so this is recomputed.
        try:
            delivery_at = (queue_facts.next_delivery_at(project, role_name)
                           if project is not None else None)
        except (MizuError, OSError, ValueError):
            delivery_at = None
        if delivery_cache is not None:
            delivery_cache["baseline"] = baseline
            delivery_cache["at"] = delivery_at
    if delivery_at is not None:
        candidates.append(now_mono + max(0.1, delivery_at - now_wall))
    if project is not None:
        try:
            # A restart resets cooldown, but a persisted check wait still holds
            # the role until its own bound; fingerprint changes alone cannot
            # wake it then.
            hold = check_jobs.deferral(project, role_name)
            if hold is not None:
                wait_until = hold.get("wait_until")
                if (type(wait_until) in (int, float) and math.isfinite(wait_until)
                        and wait_until > 0):
                    candidates.append(now_mono + max(0.1, wait_until - now_wall))
        except (MizuError, OSError, ValueError):
            pass
    if project is not None:
        try:
            # A persisted wait bound is an edge to observe once, not a licence
            # for a fresh timer on every pass. An elapsed bound is admitted at
            # the top of the loop (the wait_expired fact), so re-arming it at the
            # clamp floor reloads configuration ~10x/s while the same snapshot
            # persists. When control makes the wait unactionable (paused or
            # disarmed) there is no admission to wake, so block on a real input
            # change instead: control.json is watched and a resume re-enters
            # admission, which still honours a due wait.
            snapshot = project.snapshots.get()
            wake_at = snapshot.get("wake_at")
            if (control.get("armed") and not control.get("paused")
                    and snapshot.get("outcome") == "wait"
                    and type(wake_at) in (int, float) and math.isfinite(wake_at)
                    and wake_at > now_wall):
                candidates.append(now_mono + (wake_at - now_wall))
            # A work item blocked on a deadline becomes ready when the clock
            # passes it, with no file change. The wait module owns the kind,
            # timestamp format and role visibility; this is only a wake fact.
            try:
                if control.get("armed") and not control.get("paused"):
                    at = next_work_item_deadline(
                        project.work_items, role_name, now=now_wall)
                    if at is not None and at > now_wall:
                        candidates.append(now_mono + (at - now_wall))
            except (MizuError, OSError, ValueError, TypeError, AttributeError):
                pass
            # The one bounded external observation (docs/kernel.md): CI and
            # upstream refs cannot notify the host, so the next VCS poll is an
            # exact deadline. Without it an idle daemon never observed a CI
            # result that a waiting role depends on.
            if (control.get("armed") and not control.get("paused")
                    and vcs_poll_enabled(config)):
                polled = read_json(project.root / POLL_STATE_FILE, {})
                keys = ("last_fetch", "last_poll", "last_ci_wait_poll")
                if vcs_poll_proposals_enabled(config):
                    keys += ("last_proposal_poll",)
                stamps = [polled.get(key) for key in keys]
                stamps = [s for s in stamps if type(s) in (int, float) and math.isfinite(s)]
                due = (min(stamps) + vcs_poll_interval(config)) if stamps else now_wall
                # A poll skipped under another poller's lock leaves the stamps
                # behind; one second is the floor, not a cadence.
                candidates.append(now_mono + max(1.0, due - now_wall))
        except (MizuError, OSError, ValueError, TypeError, AttributeError):
            pass
    return min(candidates) if candidates else None


def daemon(config: Config, name: str, role_name: str) -> None:
    from .runtime import Engine  # runtime seam: patched Engine still takes effect
    stop = threading.Event()
    def stopped(signum, frame):
        stop.set()
    watched = [sig for sig in (getattr(signal, "SIGTERM", None), getattr(signal, "SIGINT", None)) if sig is not None]
    old = {s: signal.signal(s, stopped) for s in watched}
    try:
        with contextlib.ExitStack() as lock_scope, \
                lock(config.data / "locks" / f"daemon-{name}-{role_name}.lock", blocking=False):
            lock_scope.enter_context(config.runtime_policy())
            upstream_state: dict = {"last_fetch": None}
            ordinary_after = 0.0
            project = None
            policy = None
            delivery_cache: dict = {}
            pause_wake_cache: dict = {}
            readiness_memo: dict = {}
            # A unit that ended waiting or deferred names when it can next make
            # progress. That bound holds dispatch only while nothing changes:
            # any later change to the watched state (a message, a check
            # result, an operator wake) lifts it, and the bound stays a wake
            # deadline. Without a change, the role is not re-dispatched early.
            hold_fingerprint = None
            spacing_after = 0.0
            # A dispatch refused as Busy waits its turn in the shared execution
            # admission queue, which lives outside the project root. While it
            # waits, the queue file joins the watched inputs, so a peer leaving
            # the queue wakes this daemon instead of a wait deadline hours away.
            admission_wait = False
            while not stop.is_set():
                queue_migration_pending = False
                # Arm before the first state read: anything that changes during
                # the read/render/pass leaves a fingerprint difference that ends
                # the wait immediately, so no wake is lost between look and sleep.
                root = project.root if project is not None else None
                # Arm with the set loaded so far, before any state read. The
                # bounded input set (root + transitive includes) covers every
                # config file whose edit can change policy; the root's own
                # fingerprint also covers edits that add or remove includes.
                config_path = config.file
                input_files = tuple(config.input_files) or (config_path,)
                if admission_wait:
                    input_files += (admission.queue_state_path(config),)
                baseline = daemon_wake.fingerprint(root, config_path,
                                                   config_files=input_files)
                if hold_fingerprint is not None and baseline != hold_fingerprint:
                    ordinary_after = min(ordinary_after, spacing_after)
                    hold_fingerprint = None
                try:
                    updated = load(config.file)
                    if updated.data != config.data:
                        raise ConfigError("Changing data_dir requires a daemon restart")
                    config = updated
                    lock_scope.close()
                    lock_scope.enter_context(config.runtime_policy())
                    from .probes import service_due
                    # Retain process-local history caches across unchanged reloads,
                    # but revalidate mutable project settings on every pass.
                    if project is None or project.config != config:
                        project = Project(config, name)
                    else:
                        project.refresh_settings()
                    try:
                        queue_migration_pending = not project.kernel_queues.maintain_identity_migration()
                    except (OSError, ValueError, TypeError):
                        queue_migration_pending = True
                        latest = daemon_wake.fingerprint(
                            project.root, config_path, config_files=input_files)
                        baseline = _queue_migration_baseline(baseline, latest)
                        raise
                    if queue_migration_pending:
                        latest = daemon_wake.fingerprint(
                            project.root, config_path, config_files=input_files)
                        baseline = _queue_migration_baseline(baseline, latest)
                    role = config.roles[role_name]
                    policy = getattr(role, "daemon_policy", None)
                    if policy not in DAEMON_POLICIES:
                        raise ConfigError("Invalid daemon_policy; reload validated configuration")
                    control = project.control()
                    ready = False
                    # An unarmed or paused project has no work: probes, editor
                    # ingestion, VCS polling and readiness are skipped entirely.
                    if control.get("armed") and not control.get("paused"):
                        probe = service_due(config, name, stop)
                        if probe is not None:
                            print(json.dumps(probe, ensure_ascii=False), flush=True)
                        editor.ingest(project)
                        if vcs_poll_enabled(config):
                            interval = vcs_poll_interval(config)
                            for event in poll_project_vcs(config, project, upstream_state,
                                                          now=time.time(), interval=interval):
                                print(json.dumps(event, ensure_ascii=False), flush=True)
                        if policy == "signals":
                            # Admission reads may scan retained records. A
                            # negative result is reused only while the state
                            # fingerprint and configuration are unchanged and
                            # no actionable deadline has lapsed: every wake
                            # that could change readiness invalidates it.
                            memo_key = (baseline, _config_stamp(config))
                            if readiness_memo.get("key") == memo_key:
                                ready = False
                            else:
                                ready = should_run(project, project.snapshots.get(),
                                                   role_name=role_name)
                                readiness_memo.clear()
                                if not ready:
                                    readiness_memo["key"] = memo_key
                        else:
                            ready = not control.get("draining")
                    if ready and time.monotonic() >= ordinary_after:
                        result = Engine(config, stop=stop).run(project, role_name, probes_serviced=True,
                                        enqueue_busy=True)
                        print(json.dumps(result, ensure_ascii=False), flush=True)
                        admission_wait = False
                        delay = role_daemon_spacing_seconds(config, role)
                        # Cooldown gates dispatch, never just a state read.
                        spacing_after = time.monotonic() + delay
                        ordinary_after = spacing_after
                        hold_fingerprint = None
                        if result.get("status") in ("waiting", "deferred"):
                            # The reported bound is the real reason to re-enter
                            # when nothing changes; a change after this unit
                            # lifts it (see hold_fingerprint).
                            # The hold baseline is read after the unit, so a
                            # wait fact another writer completed while the unit
                            # ran (a check result, a due message) is already in
                            # it and would never count as a change. Such a fact
                            # is not the unit's own write: it ends the wait now.
                            if not _wait_already_met(project, role_name):
                                bound = max(0.1, result["next_evaluation_at"] - time.time())
                                ordinary_after = time.monotonic() + bound
                                hold_fingerprint = daemon_wake.fingerprint(
                                    project.root, config_path, config_files=input_files)
                except (MizuError, OSError, ValueError) as exc:
                    admission_wait = isinstance(exc, Busy)
                    queue_file = admission.queue_state_path(config)
                    if admission_wait and queue_file not in input_files:
                        # This pass's baseline predates the queue watch, so the
                        # wait below returns at once and the next pass arms it.
                        input_files += (queue_file,)
                    print(json.dumps({"event": "run_deferred", "error": str(exc), "time": now()}), flush=True)
                # A single interruptible wait covers every idle path: a state
                # change, an explicit deadline, or a stop request ends it.
                root = project.root if project is not None else None
                deadline = _wake_deadline(config, project, name, role_name,
                                          ordinary_after, baseline, delivery_cache,
                                          pause_wake_cache, queue_migration_pending)
                fallback_poll = role_event_poll_seconds(config.roles[role_name])
                reason = daemon_wake.wait(stop, root, baseline, deadline,
                                          config_file=config_path,
                                          config_files=input_files,
                                          fallback_poll=fallback_poll)
                if reason == "change" or reason == "deadline":
                    readiness_memo.clear()
    finally:
        for sig, handler in old.items():
            signal.signal(sig, handler)
