"""Shared worker eligibility checks and field construction for Stage-3 transitions."""
from __future__ import annotations

from convert_work import ConversionError

WORKER = "role:worker"
_UNSET = object()


def require_worker_resolution_holder(current: dict) -> None:
    """Require the current holder to be the actor that can append a resolution."""
    if current.get("holder") != WORKER:
        raise ConversionError("wait resolution requires its holder to be role:worker")


def transition_body(current: dict, *, status: str, reason: str | None = None,
                    scope: object = _UNSET, smoke_refs: object = _UNSET) -> dict:
    """Build a transition body, inheriting smoke pins unless explicitly replaced."""
    body = {key: current[key] for key in ("title", "body", "scope") if key in current}
    body.update(kind="transition", status=status, item=current["item"],
                rev=current["rev"] + 1)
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
