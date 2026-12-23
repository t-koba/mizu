"""Shared worker eligibility checks and field construction for Stage-3 transitions."""
from __future__ import annotations

from mizu_development.work_records import ConversionError, canonical

WORKER = "role:worker"
_UNSET = object()


def resolution_wait_row(thread: dict) -> dict:
    """Both inline blocks and separate blocked wait events bind the proof."""
    from mizu_development import work_replay, work_view

    current = thread["item"]
    if current.get("holder") != WORKER:
        raise ConversionError("wait resolution requires its holder to be role:worker")

    row = work_view.appendable_tail(thread)
    body = thread["events"][-1][1]
    if body["kind"] != "wait" and not (body["kind"] == "transition" and "wait" in body):
        raise ConversionError("resolution requires the current wait event")
    return row


def transition_body(current: dict, *, status: str, reason: str | None = None,
                    scope: object = _UNSET, smoke_refs: object = _UNSET) -> dict:
    """Build a transition body, inheriting smoke pins unless explicitly replaced."""
    from mizu_development import work_replay, work_view

    body = {key: current[key] for key in ("title", "body", "scope") if key in current}
    delivery = work_replay.delivery_value(current)
    body.update(kind="transition", status=status, item=current["item"],
                rev=current["rev"] + 1, delivery_schema=1,
                delivery=canonical(delivery).decode("utf-8"))
    if reason is not None:
        body["reason"] = reason
    if scope is not _UNSET:
        body["scope"] = scope
    if smoke_refs is _UNSET:
        smoke_refs = current.get("smoke_refs", _UNSET)
    if smoke_refs is not _UNSET:
        body["smoke_refs"] = (
            list(smoke_refs) if isinstance(smoke_refs, list) else smoke_refs
        )
    return body
