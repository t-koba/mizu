"""Resident daemon scheduling and wake deadlines."""
from __future__ import annotations

import contextlib
import json
import math
import signal
import threading
import time

from . import admission, check_jobs, daemon_wake, editor, failure_events, queue_facts
from .config import Config, daemon_cadence, load, role_event_poll_seconds
from .errors import Busy, ConfigError, MizuError
from .fs import lock, now
from .project import Project
from .role_admission import should_run, wake_rule_deadline
from . import scoped_pause


def _config_stamp(config) -> tuple:
    """Cheap identity of the on-disk policy that can change admission."""
    try:
        st = config.file.stat()
        return (st.st_dev, st.st_ino, st.st_mtime_ns)
    except (OSError, AttributeError, TypeError, ValueError):
        return ()


def _wait_already_met(project, role_name, deadlines):
    """Whether a wake fact for the role is already true when its unit ends.

    Only facts another writer produces count: an unseen terminal check result
    or exact check wait, and a due message in a queue that wakes the role. A
    read failure counts as not met, so the unit's own bound still applies.
    """
    try:
        return bool(check_jobs.wake_ready(project, role_name)
                    or queue_facts.due(project, role_name, deadlines=deadlines))
    except (MizuError, OSError, ValueError, TypeError, KeyError):
        return False


def _wake_deadline(config, project, name, role_name, ordinary_after,
                   baseline=(), delivery_cache=None,
                   pause_wake_cache=None, one_shot=None, retry_at=None, held=False, admission_checked=False) -> float | None:
    """Earliest monotonic instant at which a quiet daemon re-checks state.

    Every deadline comes from a real fact with no watched-file write: cooldown,
    delayed delivery, probe eligibility, an explicit wait or a check wait.
    Writers publish a fingerprint change for every other state change, so there
    is no fixed idle re-evaluation. Wall-clock facts are converted to the
    monotonic clock exactly once, at computation time.

    ``pause_wake_cache`` is a process-local one-shot guard for an already-due
    scoped-pause end: the same crossed end yields at most one clipped wake.
    It holds at most one wall-clock value and is released when no pause
    candidate exists. ``None`` disables the guard.

    ``one_shot``, when given, receives the candidates that are one-shot wake
    facts (a due delivery, a check or explicit wait, a pause end). Periodic
    poll and probe deadlines are hints to look, not facts that should lift
    a waiting unit's bound, so they are not included.
    """
    now_mono = time.monotonic()
    now_wall = time.time()
    candidates: list[float] = []
    if one_shot is not None:
        del one_shot[:]

    def wake(at: float, *, fact: bool = False) -> None:
        candidates.append(at)
        if fact and one_shot is not None:
            one_shot.append(at)

    if ordinary_after:
        candidates.append(max(now_mono, ordinary_after))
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
                wake(now_mono + max(0.1, pause_at - now_wall), fact=True)
            elif pause_at <= now_wall:
                if pause_wake_cache.get("at") != pause_at:
                    pause_wake_cache.clear()
                    pause_wake_cache["at"] = pause_at
                    wake(now_mono + max(0.1, pause_at - now_wall), fact=True)
            else:
                pause_wake_cache.clear()
                wake(now_mono + max(0.1, pause_at - now_wall), fact=True)
        except (MizuError, OSError, ValueError, TypeError, AttributeError):
            pass
    # Negative signals admission and post-unit holds both sample queue
    # deadlines in their readiness probe.
    if admission_checked or held:
        cached, delivery_at = True, None
    elif delivery_cache is not None:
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
        wake(now_mono + max(0.1, delivery_at - now_wall), fact=True)
    if project is not None and control.get("armed") and not control.get("paused"):
        if retry_at is not None:
            wake(now_mono + max(0, retry_at - now_wall), fact=True)
        # Ordinary signals admission already collected timed rules. A hold
        # may instead follow a direct wake, or periodic dispatch.
        try:
            rule_at = wake_rule_deadline(project, role_name, now_wall) if held else None
            if rule_at is not None:
                wake(now_mono + max(0.1, rule_at - now_wall), fact=True)
        except (MizuError, OSError, ValueError, TypeError, AttributeError):
            pass
        # A selector/check hold can follow a positive admission or periodic
        # dispatch with no negative readiness memo. Only then look for an
        # earlier role wake that could lift the hold.
        try:
            if held:
                at = config.deployment.wake_base(project, config.roles[role_name]).wait_deadline()
                if at is not None and at > now_wall:
                    wake(now_mono + (at - now_wall), fact=True)
        except (MizuError, OSError, ValueError, TypeError, AttributeError):
            pass
        # External sources cannot notify the host. Their poll deadline
        # remains independent of snapshot availability.
        try:
            source = config.poll_source
            delay = source.next_delay(config, project, now_wall) if source else None
            if delay is not None:
                candidates.append(now_mono + delay)
        except (MizuError, OSError, ValueError, TypeError, AttributeError):
            pass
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
                    wake(now_mono + max(0.1, wait_until - now_wall), fact=True)
        except (MizuError, OSError, ValueError):
            pass
    return min(candidates) if candidates else None


def run_log_line(role_name: str, result: dict) -> str:
    """One line for an unattended log: identity and outcome, never the document.

    The full result is already stored durably as the run's result.json, and an
    interactive or scripted caller still receives it from ``mizu run``.
    """
    return (f"run {result.get('run', '-')} role {result.get('role', role_name)} "
            f"status {result.get('status', 'unknown')} "
            f"finished {result.get('finished_at', '-')}")


def daemon(config: Config, name: str, role_name: str) -> None:
    from .runtime import Engine  # runtime seam: patched Engine still takes effect
    stop = threading.Event()
    def stopped(signum, frame):
        stop.set()
    watched = [sig for sig in (getattr(signal, "SIGTERM", None), getattr(signal, "SIGINT", None)) if sig is not None]
    old = {s: signal.signal(s, stopped) for s in watched}
    project = None
    try:
        with contextlib.ExitStack() as lock_scope, \
                lock(config.data / "locks" / f"daemon-{name}-{role_name}.lock", blocking=False):
            lock_scope.enter_context(config.runtime_policy())
            ordinary_after = 0.0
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
                if project is not None:
                    role_config = config.roles[role_name]
                    if failure_events.SOURCE in role_config.event_wakes:
                        input_files += (failure_events.observer_path(project, role_name),)
                    input_files += tuple(project.root / "queues" / queue
                                         for queue in sorted({rule.queue
                                                              for rule in role_config.wake_rules
                                                              if rule.queue is not None}))
                if admission_wait:
                    input_files += (admission.queue_state_path(config),)
                watched = {"extra_files": tuple(getattr(config.deployment, "DAEMON_WATCHED_FILES", ())),
                           "extra_dirs": tuple(getattr(config.deployment, "DAEMON_WATCHED_DIRS", ()))}
                baseline = daemon_wake.fingerprint(
                    root, config_path, config_files=input_files, **watched)
                if hold_fingerprint is not None and baseline != hold_fingerprint:
                    ordinary_after = min(ordinary_after, spacing_after)
                    hold_fingerprint = None
                # Consume a bound only at the start of a fresh pass. If it
                # crosses before sleep, the waiter must still return at once.
                if ordinary_after and time.monotonic() >= ordinary_after:
                    ordinary_after = 0.0
                    hold_fingerprint = None
                unit_dispatched = False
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
                        if project is not None:
                            project.close()
                            project = None
                        # A reloaded policy can change sources even at the same file stamp.
                        readiness_memo.clear()
                        delivery_cache.clear()
                        poll_state = {}
                        project = Project(config, name)
                    else:
                        project.refresh_settings()
                    role = config.roles[role_name]
                    policy, spacing = daemon_cadence(config, role)
                    control = project.control()
                    ready = False
                    # An unarmed or paused project has no work: probes, editor
                    # ingestion, polling and readiness are skipped entirely.
                    if control.get("armed") and not control.get("paused"):
                        probe = service_due(config, name, stop)
                        if probe is not None:
                            print(json.dumps(probe, ensure_ascii=False), flush=True)
                        editor.ingest(project)
                        if source := config.poll_source:
                            for event in source.tick(config, project, poll_state, now=time.time()):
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
                                deadlines = []
                                ready = should_run(project, project.snapshots.get(),
                                                   role_name=role_name, deadlines=deadlines)
                                readiness_memo.clear()
                                if not ready:
                                    readiness_memo.update(key=memo_key, retry_at=min(deadlines, default=None))
                        else:
                            ready = not control.get("draining")
                    if ready and time.monotonic() >= ordinary_after:
                        unit_dispatched = True
                        result = Engine(config, stop=stop).run(project, role_name, probes_serviced=True,
                                        enqueue_busy=True)
                        print(run_log_line(role_name, result), flush=True)
                        admission_wait = False
                        # Cooldown gates dispatch, never just a state read.
                        spacing_after = time.monotonic() + spacing
                        ordinary_after = spacing_after
                        hold_fingerprint = None
                        if result.get("status") in ("waiting", "deferred"):
                            # Exclude the unit's own writes, then arm before
                            # probing. Earlier completions are visible to the
                            # probe; later ones invalidate this exact baseline.
                            after_unit = daemon_wake.fingerprint(
                                project.root, config_path, config_files=input_files, **watched)
                            deadlines = []
                            if not _wait_already_met(project, role_name, deadlines):
                                hold_fingerprint = after_unit
                                now_wall = time.time()
                                now_mono = time.monotonic()
                                ordinary_after = now_mono + max(0.1, result["next_evaluation_at"] - now_wall)
                                if deadlines:
                                    delivery = now_mono + (min(deadlines) - now_wall)
                                    ordinary_after = min(ordinary_after, max(spacing_after, delivery))
                except (MizuError, OSError, ValueError) as exc:
                    admission_wait = isinstance(exc, Busy)
                    if unit_dispatched and not admission_wait:
                        # A failed unit leaves its original demand pending, but
                        # retries still obey the same spacing as sealed runs.
                        spacing_after = time.monotonic() + spacing
                        ordinary_after = max(ordinary_after, spacing_after)
                        hold_fingerprint = None
                    queue_file = admission.queue_state_path(config)
                    if admission_wait and queue_file not in input_files:
                        # This pass's baseline predates the queue watch, so the
                        # wait below returns at once and the next pass arms it.
                        input_files += (queue_file,)
                    print(json.dumps({"event": "run_deferred", "error": str(exc), "time": now()}), flush=True)
                # A single interruptible wait covers every idle path: a state
                # change, an explicit deadline, or a stop request ends it.
                root = project.root if project is not None else None
                one_shot_at: list[float] = []
                deadline = _wake_deadline(config, project, name, role_name,
                                          ordinary_after, baseline, delivery_cache,
                                          pause_wake_cache, one_shot=one_shot_at,
                                          admission_checked=bool(readiness_memo),
                                          retry_at=readiness_memo.get("retry_at"),
                                          held=hold_fingerprint is not None)
                fallback_poll = role_event_poll_seconds(config.roles[role_name])
                reason = daemon_wake.wait(
                    stop, root, baseline, deadline, config_file=config_path,
                    config_files=input_files, fallback_poll=fallback_poll, **watched)
                if (reason == "deadline" and deadline is not None
                        and one_shot_at and min(one_shot_at) <= deadline
                        and deadline < ordinary_after):
                    # An explicit one-shot wake fact (a due message, a check or
                    # explicit wait, a pause end) fired before the unit's
                    # bound: the bound is only a wake deadline, so it must not
                    # gate this dispatch. Periodic poll/probe deadlines and the
                    # cooldown do not lift it.
                    ordinary_after = min(ordinary_after, spacing_after)
                    hold_fingerprint = None
                if reason == "change" or reason == "deadline":
                    readiness_memo.clear()
    finally:
        if project is not None:
            project.close()
        for sig, handler in old.items():
            signal.signal(sig, handler)
