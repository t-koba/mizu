"""Project current smoke pins from a complete development work catalog.

This pure pre-cutover helper mirrors the store collector's live-reference
semantics. Its caller supplies pair manifests already validated as complete;
it neither reads stores nor makes a retention decision.
"""
from __future__ import annotations

from collections.abc import Mapping

from mizu_development.work_records import ConversionError, smoke_refs_field

_CATALOG_FIELDS = {"active", "stale", "incomplete", "coverage_incomplete", "item_filter"}
_LIVE_STATUSES = {"open", "doing", "blocked"}


def collect_refs(catalog: object, pairs: Mapping, *, max_refs: int,
                 ref_count: list[int] | None = None) -> set[str]:
    """Return live pins, charging every field occurrence to a shared budget.

    ``catalog`` must be the fully exhausted, unfiltered (``item=None``) result
    of ``work_catalog.project_catalog``; its ``item_filter`` marker must be
    ``None``. ``pairs`` maps smoke IDs to manifests
    already read and validated as complete. Reuse ``ref_count`` across roots
    with one budget; charges remain consumed if scanning or a bound check
    fails, matching the existing store collector.
    """
    if type(max_refs) is not int or max_refs < 1:
        raise ConversionError("invalid smoke reference budget")
    if ref_count is None:
        ref_count = [0]
    elif (not isinstance(ref_count, list) or len(ref_count) != 1
          or type(ref_count[0]) is not int or ref_count[0] < 0):
        raise ConversionError("invalid shared smoke reference counter")
    if not isinstance(pairs, Mapping):
        raise ConversionError("complete smoke pair evidence is unavailable")
    if not isinstance(catalog, dict) or set(catalog) != _CATALOG_FIELDS:
        raise ConversionError("work catalog scope or shape is missing or malformed")
    if catalog["item_filter"] is not None:
        raise ConversionError("smoke retention requires a global unfiltered work catalog")
    if (not isinstance(catalog.get("active"), list)
            or not isinstance(catalog.get("stale"), list)
            or not isinstance(catalog.get("incomplete"), list)
            or catalog.get("coverage_incomplete") is not False
            or catalog["incomplete"]):
        raise ConversionError("work catalog coverage is incomplete or malformed")

    pinned: set[str] = set()

    def has_complete_pair(ref: str) -> bool:
        pair = pairs.get(ref)
        return isinstance(pair, Mapping) and pair.get("smoke_id") == ref

    def add(refs: object, field: str) -> None:
        smoke_refs_field(refs, field)
        ref_count[0] += len(refs)
        if ref_count[0] > max_refs:
            raise ConversionError("smoke live reference bound exceeded")
        if any(not has_complete_pair(ref) for ref in refs):
            raise ConversionError("live smoke reference has no complete pair")
        pinned.update(refs)

    for entry in catalog["active"]:
        if not isinstance(entry, dict) or not isinstance(entry.get("view"), dict):
            raise ConversionError("malformed active work catalog entry")
        view = entry["view"]
        if view.get("status") not in _LIVE_STATUSES:
            raise ConversionError("active work catalog entry is not live")
        add(view.get("smoke_refs", []), "work item smoke_refs")
        wait = view.get("wait")
        if wait is None:
            wait = {}
        if not isinstance(wait, dict):
            raise ConversionError("malformed work wait")
        add(wait.get("smoke_refs", []), "work wait smoke_refs")
    return pinned
