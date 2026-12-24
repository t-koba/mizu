"""Bounded proposal-page polling and opaque cursor validation."""
from __future__ import annotations

from mizu.errors import Denied
from mizu import vcs as _vcs
from mizu.fs import now as now_iso, lock, read_json, write_json
from mizu_development.ci_observation import POLL_STATE_FILE
from mizu.vcs_poll_policy import (capped_vcs_settings, upstream_fetch_due,
                              vcs_poll_proposals_enabled,
                              vcs_poll_status_timeout)
from mizu_development import vcs_responses

#: Proposal-poll diagnostics can include adapter/storage errors; retain only a
#: bounded preview so an untrusted error cannot inflate an event.
MAX_PROPOSAL_POLL_ERROR_CHARS = 512


def _valid_proposal_cursor(value) -> str | None:
    """Return a usable opaque proposal cursor, else None (never raises)."""
    try:
        if not isinstance(value, str) or not value or len(value) > vcs_responses.MAX_PROPOSAL_CURSOR:
            return None
        _vcs._reject_terminal_controls(value, "Invalid VCS proposals cursor")
        return value
    except Denied:
        return None


def poll_proposals(config, project, state: dict, *, now: float,
                   interval: float, reader=None) -> dict | None:
    """Observe at most one external-proposal page on each opted-in tick.

    Schema: state stores ``last_proposal_poll`` and an opaque
    ``proposal_cursor`` across ticks, plus host-only ``proposal_refs`` (open
    proposal id -> referenced short branch names, at most 256 IDs) and
    ``proposal_complete_messages`` (id -> fact-derived queue message id of the
    latest complete enumeration, at most 256 IDs), which the caller persists in
    the shared poll cache. Each observed row is
    appended to ``vcs.observation_queue`` when its facts changed
    (``vcs_responses.record_proposal_state``). A cursor-free complete enumeration
    replaces ``proposal_refs`` wholesale; a cursor page only updates its
    rows. Bounds: one normalized proposal page (at most 256 rows) per due
    tick, using the existing status timeout cap. Trust: host-side
    observation only; never implies state for missing rows of a partial
    page. Retry/cancellation: no same-tick retries; the timestamp advances
    on all failures, while the cursor advances only after the entire page is
    recorded successfully. Evidence: one bounded ``proposal_poll`` event.
    Failure: adapter, malformed-page, or recording errors are visible as
    ``ok=False``; a failed page preserves its input cursor for retry. A
    complete enumeration publishes its message-id inventory before any row
    write so a failed row cannot leave stale facts registration-eligible.
    """
    if not vcs_poll_proposals_enabled(config):
        return None
    if not upstream_fetch_due(state.get("last_proposal_poll"), now, interval):
        return None
    state["last_proposal_poll"] = now
    cursor = _valid_proposal_cursor(state.get("proposal_cursor"))
    params = {"cursor": cursor} if cursor is not None else {}

    def _default_reader(settings, op, request):
        return vcs_responses.read_via(
            capped_vcs_settings(settings, vcs_poll_status_timeout(config)),
            op, request)

    do_read = reader if reader is not None else _default_reader
    observed = 0
    recorded = 0
    changed = 0
    try:
        data = do_read(config.vcs, "proposals", params)
        if not isinstance(data, dict):
            raise Denied("VCS proposals response must be an object")
        rows = data.get("proposals")
        complete = data.get("complete")
        next_cursor = data.get("cursor")
        if not isinstance(rows, list) or len(rows) > vcs_responses.MAX_PROPOSALS:
            raise Denied("VCS proposals response must carry a bounded proposals array")
        if complete is not None and not isinstance(complete, bool):
            raise Denied("Invalid VCS proposals completeness flag")
        if next_cursor is not None and _valid_proposal_cursor(next_cursor) is None:
            raise Denied("Invalid VCS proposals cursor")
        if complete is False and next_cursor is None:
            raise Denied("Incomplete VCS proposals page must carry a cursor")
        if complete is False and next_cursor == cursor:
            raise Denied("Incomplete VCS proposals cursor did not advance")

        rows = vcs_responses.parse_proposals({"proposals": rows})
        if len({row["id"] for row in rows}) != len(rows):
            raise Denied("Duplicate VCS proposal id")
        # A terminal page is not a complete enumeration when it had an input
        # cursor. Do not combine moving pages into a fictional atomic view.
        enumeration_complete = cursor is None and next_cursor is None and complete is not False
        observed = len(rows)
        if enumeration_complete:
            complete_messages = {row["id"]: vcs_responses.proposal_message_id(
                row, enumeration_complete=True) for row in rows}
            # Publish the inventory before row writes, under the same lock as
            # wait registration. A failed row cannot leave its older id eligible.
            with lock(project.root / "locks" / "records.lock"):
                shared = read_json(project.root / POLL_STATE_FILE, {})
                if not isinstance(shared, dict):
                    raise Denied("Invalid VCS poll state")
                write_json(project.root / POLL_STATE_FILE,
                           {**shared, "proposal_complete_messages": complete_messages})
                state["proposal_complete_messages"] = complete_messages
        for row in rows:
            receipt = vcs_responses.record_proposal_state(
                project, row, enumeration_complete=enumeration_complete)
            recorded += 1
            if receipt.get("changed") is True:
                changed += 1
        if enumeration_complete:
            from mizu_development.proposal_waits import observe
            observe(project, rows)
        refs = {} if enumeration_complete else dict(state.get("proposal_refs") or {})
        for row in rows:
            names = vcs_responses.proposal_refs(row)
            if names is None:
                refs.pop(row["id"], None)
            else:
                refs[row["id"]] = names
        if len(refs) > vcs_responses.MAX_PROPOSALS:
            raise Denied("Open proposal references exceed their bound")
        state["proposal_refs"] = refs

        # Do not move/clear the cursor until every validated row has been
        # recorded. Re-reading a partially committed page is safe because
        # record_proposal_state appends by a facts-derived message id.
        if complete is True:
            state["proposal_cursor"] = None
        elif next_cursor is not None:
            state["proposal_cursor"] = next_cursor
        else:
            # No completeness/cursor metadata is the legacy, non-paginated
            # response shape; it represents one complete enumeration.
            state["proposal_cursor"] = None
        state["proposal_last_error"] = ""
        return {"event": "proposal_poll", "ok": True,
                "observed": observed, "recorded": recorded,
                "changed": changed,
                "complete": complete,
                "has_cursor": state.get("proposal_cursor") is not None,
                "trust": "external-untrusted", "time": now_iso()}
    except (Denied, OSError, ValueError, TypeError) as exc:
        message = str(exc) or type(exc).__name__
        message = message[:MAX_PROPOSAL_POLL_ERROR_CHARS]
        state["proposal_last_error"] = message
        return {"event": "proposal_poll", "ok": False,
                "observed": observed, "recorded": recorded,
                "error": message, "trust": "external-untrusted",
                "time": now_iso()}
