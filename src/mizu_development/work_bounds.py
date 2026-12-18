"""Shared bounds for bounded work-item pages and projections."""
from __future__ import annotations

import re

from mizu.errors import Denied

MAX_PAGE_ROWS = 100
MAX_PAGE_BYTES = 1024 * 1024
MAX_CURSOR_CHARS = 128
#: Order-key timestamps are exact signed integer microseconds.
CURSOR_TIME = re.compile(r"-?(?:0|[1-9][0-9]{0,17})\Z")


def validate_page_limit(limit):
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE_ROWS:
        raise Denied(f"Work-item page limit must be an integer in [1, {MAX_PAGE_ROWS}]")
