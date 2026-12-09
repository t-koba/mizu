"""Pure field construction shared by Stage-3 work transition planners."""
from __future__ import annotations

WORKER = "role:worker"
_UNSET = object()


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
