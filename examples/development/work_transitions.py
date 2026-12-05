"""Pure field construction shared by Stage-3 work transition planners."""
from __future__ import annotations

WORKER = "role:worker"
_UNSET = object()


def transition_body(current: dict, *, status: str, reason: str | None = None,
                    scope: object = _UNSET) -> dict:
    """Build the common queue event body while preserving current content."""
    body = {key: current[key] for key in ("title", "body", "scope") if key in current}
    body.update(kind="transition", status=status, item=current["item"],
                rev=current["rev"] + 1)
    if reason is not None:
        body["reason"] = reason
    if scope is not _UNSET:
        body["scope"] = scope
    return body
