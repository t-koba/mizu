"""Bounded upstream ref refresh and periodic fetch polling."""
from __future__ import annotations

from mizu.errors import Denied
from mizu_development import vcs as _vcs
from mizu.fs import now as now_iso, write_json
from .vcs_poll_policy import (capped_vcs_settings, upstream_fetch_due,
                              vcs_default_branch, vcs_poll_fetch_timeout)


def _refresh(settings, project, *, cancel=lambda: False) -> dict:
    """One trusted fetch and injection; neither path edits the worktree."""
    try:
        refs = _vcs.invoke(settings, {"op": "fetch"}, cancel=cancel).get("refs")
    except OSError as exc:
        raise Denied(f"Upstream sync is unavailable: {exc}") from exc
    try:
        receipt = _vcs.inject_refs(project.root, refs)
    except OSError as exc:
        raise Denied(f"Upstream refs are unavailable: {exc}") from exc
    return {**receipt, "refs": refs}


def sync(context, args: dict) -> dict:
    if context.role.workspace != "write":
        raise Denied("Sync requires a writable workspace")
    receipt = _refresh(context.config.vcs, context.project, cancel=context.tools_cancelled)
    write_json(context.run_dir / "sync.json", receipt)
    refs = receipt["refs"]
    return {**receipt, "synced": True, "evidence": "sync.json", "refs": sorted(refs),
            "upstream": refs.get(vcs_default_branch(context.config))}


def refresh_upstream(config, project) -> dict:
    return _refresh(capped_vcs_settings(config.vcs, vcs_poll_fetch_timeout(config)), project)


def poll_upstream(config, project, state: dict, *, now: float, interval: float,
                  refresh=None) -> dict | None:
    """Best-effort periodic upstream refresh for the daemon loop.

    Schema: ``state`` holds ``last_fetch`` (wall-clock) across calls; returns
    an ``upstream_fetch`` event dict or ``None`` when skipped (disabled or not
    due). Bounds: one ``refresh`` invocation per due poll under the adapter
    timeout. Trust: host side only via ``refresh_upstream``; refs stay
    external-untrusted. Retry/cancellation: no retry; ``last_fetch`` advances
    on failure too so one bad adapter cannot busy-loop. Evidence: the
    returned event names ok/injected or error; this helper never publishes a
    snapshot (injected refs are digest-excluded). Failure: ``Denied``,
    ``OSError`` and ``ValueError`` become ``ok=False`` events, never raised.
    """
    if not config.vcs.get("command"):
        return None
    if not upstream_fetch_due(state.get("last_fetch"), now, interval):
        return None
    state["last_fetch"] = now
    do_refresh = refresh if refresh is not None else refresh_upstream
    try:
        receipt = do_refresh(config, project)
    except (Denied, OSError, ValueError) as exc:
        state["last_error"] = str(exc)
        return {"event": "upstream_fetch", "ok": False,
                "error": str(exc), "time": now_iso()}
    state["last_error"] = ""
    state["last_ok"] = now
    return {"event": "upstream_fetch", "ok": True,
            "injected": receipt["injected"], "prefix": receipt["prefix"],
            "trust": "external-untrusted", "time": now_iso()}
