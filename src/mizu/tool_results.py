"""Per-response byte bound for model-facing tool results, with paging.

Schema: a result whose canonical JSON exceeds the effective response bound
is replaced by ``{"truncated", "operation", "cursor", "total_bytes", "offset",
"next_offset", "page", "continue"}``. ``page`` is a UTF-8 slice of the full
result's canonical JSON starting at byte ``offset``; pages concatenate to the
complete JSON. ``next_offset`` is null on the last page. ``continue`` is
``{"tool": "mizu_result_read", "cursor", "offset"}``: the one continuation tool
``result_read`` takes ``{cursor, offset}`` and returns the next page in the same
shape. Every role holding a tool other than ``finish`` receives ``result_read``
at configuration load; no other tool schema carries continuation fields.
The page is served from the copy retained under the run, never by executing
the producing tool again, so a continuation has no side effect and a mutating
tool is not repeated. Bounds: every response, including its wrapper, is at
most the configured bytes (minimum 4096) and always small enough that the
bridge and MCP success envelopes both fit MAX_FRAME; the retained copy is one file per
oversized result under ``<run>/tool-results``, removed with the run directory
by run retention. Each file is a canonical JSON header line followed by
raw canonical result bytes. Reads pin one regular file and check the header
binding and size, not a whole-body digest on every slice.
Trust: local run state; the cursor is a content digest valid
only in the run and for the role that received the first page. Failure:
unknown cursor, other role, an offset past the text or inside a UTF-8
character raise ``Denied``; a result that is not canonical JSON is returned
unchanged. Producers with their own frame-safe continuation contract
return a ``NativePage`` instead of triggering a second layer of paging.
"""
from __future__ import annotations

import codecs
import re

from . import message_acks
from .errors import Denied
from .fs import atomic_write, canonical, digest, loads_finite, safe_read_stream, unique_object
from .protocol import KERNEL_CURSOR_SCHEMA

CURSOR = re.compile(r"[0-9a-f]{32}\Z")
_OVERHEAD = 1024  # reserve for page envelope; also bounds the smaller stored header
_MAX_TOTAL = KERNEL_CURSOR_SCHEMA["maximum"]  # all byte offsets must be addressable


class NativePage(dict):
    """A page bounded by its host producer, never a flag in untrusted JSON."""


def _page(operation: str, cursor: str, window: bytes, offset: int, total: int, bound: int) -> dict:
    if window and 0x80 <= window[0] < 0xC0:
        raise Denied("Invalid offset for this result")
    budget = bound - _OVERHEAD
    while True:
        # Only an incomplete final character may be dropped at a page boundary.
        chunk, size = codecs.utf_8_decode(window[:budget], "strict", offset + budget >= total)
        end = offset + size
        response = {"truncated": end < total, "operation": operation, "cursor": cursor,
                    "total_bytes": total, "offset": offset, "next_offset": end if end < total else None,
                    "page": chunk}
        if end < total:
            response["continue"] = {"tool": "mizu_result_read", "cursor": cursor, "offset": end}
        excess = len(canonical(response)) - bound
        if not size and offset < total:
            raise Denied("Invalid result page")
        if excess <= 0:
            return NativePage(response)
        # Escaping can double the chunk. Subtracting all that expansion
        # would shrink a quote-heavy page to just the envelope reserve.
        budget = max(budget // 2, budget - excess)


def bounded(context, operation: str, result):
    """Return ``result`` unchanged when within the bound, else its first page."""
    if operation == "finish" or isinstance(result, NativePage):
        return result
    bound = context.config.limits.response_bound
    rows = (context.message_acks.result(context, operation, result)
            if operation in message_acks.READS else ())
    tracked = any("ack_token" in row for row in rows)
    try:
        text = canonical(result)
    except (TypeError, ValueError):
        return result
    if len(text) <= bound:
        if tracked:
            context.message_acks.handoff(rows)
        return result
    header = canonical({"role": context.role.name, "operation": operation,
                        "total": len(text), "digest": digest(text)})
    if len(header) > _OVERHEAD or len(text) > _MAX_TOTAL:
        raise Denied("Result exceeds paging format")
    cursor = digest(header)[:32]
    atomic_write(context.run_dir / "tool-results" / cursor, header + text)
    response = _page(operation, cursor, text, 0, len(text), bound)
    if tracked:
        context.message_acks.paged(cursor, result, rows, text)
        context.message_acks.page(response)
    return response


def read(context, arguments: dict) -> dict:
    """``result_read``: the page of a retained result at ``arguments['offset']``."""
    cursor = arguments.get("cursor")
    if not isinstance(cursor, str) or CURSOR.fullmatch(cursor) is None:
        raise Denied("Unknown result cursor")
    offset = arguments["offset"]
    bound = context.config.limits.response_bound

    def consume(stream):
        header = stream.readline(_OVERHEAD)
        if not header.endswith(b"\n") or digest(header)[:32] != cursor:
            raise Denied("Unknown result cursor")
        record = loads_finite(header, object_pairs_hook=unique_object)
        total = stream.seek(0, 2) - len(header)
        if (not isinstance(record, dict) or record.get("role") != context.role.name
                or not isinstance(record.get("operation"), str) or record.get("total") != total):
            raise Denied("Unknown result cursor")
        if type(offset) is not int or not 0 <= offset <= total:
            raise Denied("Invalid offset for this result")
        stream.seek(len(header) + offset)
        window = stream.read(bound - _OVERHEAD)
        return _page(record["operation"], cursor, window, offset, total, bound)

    try:
        response = safe_read_stream(context.run_dir, f"tool-results/{cursor}", _MAX_TOTAL + _OVERHEAD, consume)
    except (OSError, ValueError) as exc:
        raise Denied("Unknown result cursor") from exc
    # The unit owns the tracked cursor set. Never credit bytes until the
    # pinned file has passed its post-read stability check.
    if response["operation"] in message_acks.READS:
        context.message_acks.page(response)
    return response
