"""Typed addresses for retained fetched-source receipts."""
from __future__ import annotations

import re

from .errors import Denied

MAX_SOURCE_REFS = 64
SOURCE_REF_PATTERN = r"^[0-9a-f]{32}:[0-9a-f]{64}$"
_SOURCE_REF = re.compile(SOURCE_REF_PATTERN)


def parse_source_ref(value: str) -> tuple[str, str]:
    """Return the exact producer run and fetch receipt IDs in one address."""
    if not isinstance(value, str) or _SOURCE_REF.fullmatch(value) is None:
        raise Denied("Source reference must be a producer run and fetch receipt ID")
    run, receipt = value.split(":")
    return run, receipt


def validate_source_refs(values) -> list[str]:
    """Validate a bounded, unique list of exact source addresses."""
    if not isinstance(values, list) or len(values) > MAX_SOURCE_REFS:
        raise Denied(f"Source references must be a list of at most {MAX_SOURCE_REFS} addresses")
    seen = set()
    for value in values:
        parse_source_ref(value)
        if value in seen:
            raise Denied("Duplicate source reference")
        seen.add(value)
    return values
