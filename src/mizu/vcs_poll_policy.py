"""Pure policy helpers for bounded VCS polling.

This leaf owns poll settings defaults, bounds, cadence and due calculations;
it does not orchestrate polls or call adapters. Runtime re-exports these names
for compatibility with existing callers.
"""
from __future__ import annotations


def upstream_fetch_due(last_fetch: float | None, now: float, interval: float) -> bool:
    """Return True when a periodic upstream fetch is due (fake-clock testable).

    Schema: wall-clock seconds; ``last_fetch=None`` means never fetched.
    Bounds: ``interval <= 0`` always fetches (config floors keep it positive).
    Trust: pure time arithmetic, no I/O. Failure: never raises.
    """
    if last_fetch is None:
        return True
    try:
        last = float(last_fetch)
        current = float(now)
    except (TypeError, ValueError):
        return True
    if last > current:
        return True
    try:
        return (current - last) >= float(interval)
    except (TypeError, ValueError):
        return True


#: Fail-closed defaults for daemon polling bounds (operator policy in
#: `[vcs]` carries the same values; see ``vcs_poll_*`` below). Branch and
#: exact wait-target budgets bound adapter calls per due tick
#: even when every adapter call uses its full per-call timeout. The
#: generic VCS calls use `min(timeout_seconds, cap)` so a large on-demand
#: timeout cannot stall the loop. The separate receipt-wait driver has an
#: operator-configured timeout validated no greater than the status cap.
MAX_CI_BRANCHES = 4
MAX_CI_WAIT_TARGETS = 16
POLL_CALL_TIMEOUT_CAP = 15
POLL_FETCH_TIMEOUT_CAP = 30
#: Shared daemon polling cadence default used by config load and defensive policy reads.
DEFAULT_VCS_POLL_INTERVAL_SECONDS = 300


def _vcs_poll_number(settings: dict, key: str, default: int) -> int:
    """Configured `[vcs]` poll bound or its fail-closed default."""
    try:
        value = int(settings.get(key, default))
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def vcs_poll_max_branches(config) -> int:
    """Daemon CI branches per tick from `vcs.poll_max_branches` (default 4)."""
    try:
        settings = config.vcs
    except AttributeError:
        return MAX_CI_BRANCHES
    return _vcs_poll_number(settings, "poll_max_branches", MAX_CI_BRANCHES)


def vcs_poll_max_ci_wait_targets(config) -> int:
    """Exact branch/SHA wait targets per tick (default 16; configured 1–64)."""
    try:
        settings = config.vcs
    except AttributeError:
        return MAX_CI_WAIT_TARGETS
    return _vcs_poll_number(settings, "poll_max_ci_wait_targets", MAX_CI_WAIT_TARGETS)


def vcs_poll_fetch_timeout(config) -> int:
    """Daemon fetch cap from `vcs.poll_fetch_timeout_seconds` (default 30)."""
    try:
        settings = config.vcs
    except AttributeError:
        return POLL_FETCH_TIMEOUT_CAP
    return _vcs_poll_number(settings, "poll_fetch_timeout_seconds",
                            POLL_FETCH_TIMEOUT_CAP)


def vcs_poll_status_timeout(config) -> int:
    """Daemon per-status-call cap from `vcs.poll_status_timeout_seconds` (default 15)."""
    try:
        settings = config.vcs
    except AttributeError:
        return POLL_CALL_TIMEOUT_CAP
    return _vcs_poll_number(settings, "poll_status_timeout_seconds",
                            POLL_CALL_TIMEOUT_CAP)


def vcs_poll_proposals_enabled(config) -> bool:
    """True only when proposal polling, its queue and a host-only wait driver are configured."""
    try:
        name = config.vcs.get("wait_driver")
        driver = config.drivers.get(name) if isinstance(name, str) and name else None
        return (vcs_poll_enabled(config)
                and config.vcs.get("poll_proposals_enabled") is True
                and bool(config.vcs.get("observation_queue"))
                and driver is not None and not driver.roles
                and driver.observation_queue is None)
    except (AttributeError, TypeError):
        return False


def vcs_poll_enabled(config) -> bool:
    """True only when daemon VCS polling is explicitly opted in.

    Schema: operator config. Trust: config, never model input.
    Failure: never raises; unconfigured/disabled reads as False.
    """
    try:
        return bool(config.vcs.get("poll_enabled")) and bool(config.vcs.get("command"))
    except (AttributeError, TypeError):
        return False


def vcs_default_branch(config) -> str:
    """Configured `[vcs] default_branch`, or empty when absent or malformed.

    Schema: nonempty branch name or empty string. Trust: operator config, never
    model input; this helper never invents a branch. Failure: never raises and
    fails closed to the empty string so callers add no branch at all.
    """
    try:
        value = config.vcs.get("default_branch", "")
    except (AttributeError, TypeError):
        return ""
    return value if isinstance(value, str) and value else ""


def vcs_poll_interval(config) -> float:
    """Daemon VCS poll cadence (seconds) from `vcs.poll_interval_seconds`."""
    try:
        value = float(config.vcs.get(
            "poll_interval_seconds", DEFAULT_VCS_POLL_INTERVAL_SECONDS))
    except (TypeError, ValueError):
        return float(DEFAULT_VCS_POLL_INTERVAL_SECONDS)
    return value if value > 0 else float(DEFAULT_VCS_POLL_INTERVAL_SECONDS)


def capped_vcs_settings(settings: dict, cap: int) -> dict:
    """Copy adapter settings with the timeout capped for daemon polling."""
    try:
        timeout = int(settings.get("timeout_seconds", 20))
    except (TypeError, ValueError):
        timeout = 20
    return {**settings, "timeout_seconds": min(timeout, cap)}
