"""Coordinate one shared VCS poll and its next wall-clock deadline."""
import math

from mizu.errors import Busy, Denied, MizuError
from mizu.fs import lock, read_json, write_json
from . import ci_waits, work_wait_results
from .ci_observation import POLL_STATE_FILE, _clean_ci_failures, _clean_ci_successes
from .ci_polling import _live_ci_branches, poll_ci
from .vcs_poll_policy import (upstream_fetch_due, vcs_poll_enabled,
                              vcs_poll_interval, vcs_poll_proposals_enabled)
from .vcs_poll_state import _refresh_ci_cache, refresh_poll_state
from .vcs_proposal_poll import poll_proposals
from .vcs_upstream_poll import poll_upstream

#: Shared per-project poll lock name (state filename lives in ci_observation).
POLL_LOCK_NAME = "vcs-poll.lock"


def next_delay(config, project, now: float) -> float | None:
    """Sleep until the earliest active poll, allowing for clock rollback."""
    if not vcs_poll_enabled(config):
        return None
    interval = vcs_poll_interval(config)
    try:
        polled = read_json(project.root / POLL_STATE_FILE, {})
    except (MizuError, ValueError, OSError, TypeError):
        return interval  # Lost cache must not permanently disarm the observer.
    if not isinstance(polled, dict):
        return interval
    keys = ("last_fetch", "last_poll", "last_ci_wait_poll")
    if vcs_poll_proposals_enabled(config):
        keys += ("last_proposal_poll",)
    stamps = [polled.get(key) for key in keys]
    stamps = [s for s in stamps if type(s) in (int, float) and math.isfinite(s)]
    # A skipped poll under a competing lock leaves stale stamps. Use the same
    # due predicate as dispatch, with a one-second retry floor, not a cadence.
    if not stamps or any(upstream_fetch_due(s, now, interval) for s in stamps):
        return 1.0
    return max(1.0, min(stamps) + interval - now)


def tick(config, project, state: dict, *, now: float) -> list:
    if not vcs_poll_enabled(config):
        return []
    return poll_project_vcs(config, project, state, now=now, interval=vcs_poll_interval(config))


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
            ci_poll_due = bool(config.vcs.get("command")
                          and upstream_fetch_due(ci_state.get("last_poll"), now, interval))
            live = None
            if ci_poll_due:
                try:
                    live = _live_ci_branches(config, project)
                except (Denied, OSError):
                    pass  # Unknown inventory must not imply branch deletion.
            _refresh_ci_cache(ci_state, shared, config, live_branches=live,
                              defer_branch_cap=not ci_poll_due, now=now)
            polled = poll_ci(config, project, ci_state, now=now, interval=interval)
            if polled is not None:
                ci_state["last_poll_ok"] = polled.get("ok") is True
                events.append(polled)
            waited = ci_waits.poll(config, project, state, now=now, interval=interval)
            if waited is not None:
                events.append(waited)
            proposals = poll_proposals(config, project, state, now=now,
                                       interval=interval)
            if proposals is not None:
                events.append(proposals)
            # Result production visits one bounded current-wait page when a
            # durable input changes, and retains the page/cursor for retry.
            generation = work_wait_results.input_generation(project)
            mirror_failures = 0

            def note_mirror_failure():
                nonlocal mirror_failures
                mirror_failures += 1

            if generation is None:
                # Unreadable invalidation inputs disable the cache. Preserve
                # correctness with the older full scan until they recover.
                try:
                    mirrored = work_wait_results.mirror_pending(
                        project, limit=config.limits.wait_events_limit,
                        on_error=note_mirror_failure)
                except (MizuError, OSError, ValueError, TypeError, RecursionError):
                    note_mirror_failure()
                    mirrored = []
                state["wait_result_generation"] = None
                state["wait_result_scan_generation"] = None
                state["wait_result_scan_cursor"] = None
                state["wait_result_retry"] = bool(
                    mirror_failures or len(mirrored) >= config.limits.wait_events_limit)
            else:
                scan_generation = state.get("wait_result_scan_generation")
                active_scan = scan_generation == generation
                retry = state.get("wait_result_retry") is True
                needs_scan = retry or generation != state.get("wait_result_generation")
                if needs_scan:
                    cursor = state.get("wait_result_scan_cursor") if active_scan else None
                    try:
                        page = work_wait_results.mirror_page(
                            project, cursor=cursor, limit=config.limits.wait_events_limit,
                            on_error=note_mirror_failure)
                        mirrored = page["rows"]
                    except (MizuError, OSError, ValueError, TypeError, RecursionError):
                        note_mirror_failure()
                        mirrored = []
                    if mirror_failures:
                        state["wait_result_scan_generation"] = generation
                        state["wait_result_scan_cursor"] = cursor
                        state["wait_result_retry"] = True
                    elif page["done"]:
                        state["wait_result_generation"] = generation
                        state["wait_result_scan_generation"] = None
                        state["wait_result_scan_cursor"] = None
                        state["wait_result_retry"] = False
                    else:
                        state["wait_result_scan_generation"] = generation
                        state["wait_result_scan_cursor"] = page["next_cursor"]
                        state["wait_result_retry"] = True
                    if mirror_failures or mirrored:
                        events.append({"event": "wait_result_mirror", "ok": mirror_failures == 0,
                                       "mirrored": len(mirrored), "failed": mirror_failures})
            cache_persisted = False
            try:
                write_json(project.root / POLL_STATE_FILE,
                           {"last_fetch": state.get("last_fetch"),
                            "last_poll": ci_state.get("last_poll"),
                            "last_poll_ok": ci_state.get("last_poll_ok"),
                            "last_proposal_poll": state.get("last_proposal_poll"),
                            "proposal_cursor": state.get("proposal_cursor"),
                            "proposal_refs": state.get("proposal_refs", {}),
                            "proposal_complete_messages": state.get("proposal_complete_messages", {}),
                            "wait_result_generation": state.get("wait_result_generation"),
                            "wait_result_scan_generation": state.get("wait_result_scan_generation"),
                            "wait_result_scan_cursor": state.get("wait_result_scan_cursor"),
                            "wait_result_retry": state.get("wait_result_retry", False),
                            "last_ci_wait_poll": state.get("last_ci_wait_poll"),
                            "ci_wait_cursor": state.get("ci_wait_cursor"),
                            "ci_changes_cursor": state.get("ci_changes_cursor"),
                            "ci_changes_pending": state.get("ci_changes_pending"),
                            "ci_changes_epoch": state.get("ci_changes_epoch"),
                            "ci_wait_invalidation": state.get("ci_wait_invalidation"),
                            "failures": _clean_ci_failures(
                                ci_state.get("failures"), config,
                                defer_branch_cap=not ci_poll_due),
                            "successes": _clean_ci_successes(
                                ci_state.get("successes"), config,
                                defer_branch_cap=not ci_poll_due),
                            "head_coverage": ci_state.get("head_coverage", {})})
                cache_persisted = True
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
            if cache_persisted and config.vcs.get("ci_wake_queue"):
                try:
                    from mizu_development.ci_wake import publish_ci_wake_observation
                    publish_ci_wake_observation(
                        project, config, project.snapshots.current_id(), now)
                except (Denied, OSError, ValueError, TypeError):
                    pass
            return events
    except Busy:
        return []
    except (OSError, ValueError, TypeError):
        return []
