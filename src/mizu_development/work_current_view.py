"""A derived view of current work items, bound to one exact history position.

The work history is append-only and every record immutable, so the current
state of every item is a function of the history position alone. This view
stores that function's result at one exact position and serves it only while
the queue head equals that position; a later read advances it by folding the
messages appended since, and anything it cannot fold exactly falls back to the
validating replay, which replaces the view. Delivery validation depends on
current snapshots rather than the log, so it runs again on every serve: an
unchanged position never serves a snapshot-stale answer.

The view is derived state and holds no fact of its own: a missing, malformed
or mismatched view only costs a replay, and the full replay remains the audit
that proves it.
"""

from __future__ import annotations

import json

from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical, digest, read_json, write_json
from mizu.kernel.queues import QueueStore
from mizu.work_items import (HISTORY_QUEUE, HISTORY_RETIREMENT_ORDINAL, _decode_history,
                             _event_bound, _history_decl, _link, _pointer, _queue_read_stable,
                             history_id)

from . import completion, creation, lifecycle, waits
from .wait_resolutions import reduce_message

NAME = "work-view.json"
SCHEMA = 1
# A declared read bound, not a capacity target: a larger view is ignored and
# rebuilt from the replay, never an error.
MAX_BYTES = 64 * 1024 * 1024
_KEYS = ("schema", "position", "head_id", "items")
#: One item entry: current record, creator, doing start, blocked start,
#: latest revision and the history sequence that wrote it.
_RECORD, _CREATOR, _DOING, _BLOCKED, _REV, _SEQ = range(6)


class Unfoldable(Exception):
    """The messages since the stored position do not continue it exactly."""


def rows(work):
    """Current index rows per item, served from the view when it is exact."""
    view = _current(work)
    try:
        return {item_id: _row(work, entry) for item_id, entry in view["items"].items()}
    except (KeyError, TypeError, ValueError):
        # A checksum-valid view can still hold a record the row builder
        # refuses; the replay is the authority and replaces it.
        return {entry[0]: entry for _, entry in work.ledger_entries()}


def positions(work):
    """Latest history sequence of every item, from the same exact view."""
    return {item_id: entry[_SEQ] for item_id, entry in _current(work)["items"].items()}


def _current(work):
    """The view made exact at the history head, or rebuilt from the replay."""
    position = work.change_head()
    view = _load(work)
    if view is not None and view["position"] <= position:
        stored = view["position"]
        if stored < position:
            try:
                _advance(work, view)
            except Unfoldable:
                view = None
            else:
                if view["position"] != stored:
                    _write(work, view)
        if view is not None:
            return view
    return _rebuild(work, position)


def _load(work):
    try:
        view = _checked(read_json(work.root / NAME, None, max_bytes=MAX_BYTES))
        return view if _bound(work, view) else None
    except (KeyError, TypeError, ValueError, RecursionError, LimitExceeded):
        return None


def _bound(work, view):
    """The stored position still names the same message: not another line's view."""
    if not view["position"]:
        return view["head_id"] is None
    try:
        head = QueueStore(work.root, work.queues)._retained_row(HISTORY_QUEUE, view["position"])
    except (Denied, KeyError, TypeError, ValueError):
        return False
    return head is not None and head.get("id") == view["head_id"]


def _checked(raw):
    if not isinstance(raw, dict) or set(raw) != set(_KEYS) | {"digest"}:
        raise ValueError("not a work view")
    if raw["schema"] != SCHEMA or type(raw["position"]) is not int or raw["position"] < 0:
        raise ValueError("work view header")
    if raw["head_id"] is not None and not isinstance(raw["head_id"], str):
        raise ValueError("work view head")
    items = raw["items"]
    if not isinstance(items, dict):
        raise ValueError("work view items")
    for item_id, entry in items.items():
        if (not isinstance(item_id, str) or not isinstance(entry, list) or len(entry) != 6
                or not isinstance(entry[_RECORD], str)
                or any(value is not None and not isinstance(value, str)
                       for value in entry[_CREATOR:_REV])
                or type(entry[_REV]) is not int or not 1 <= entry[_REV] <= HISTORY_RETIREMENT_ORDINAL
                or type(entry[_SEQ]) is not int or entry[_SEQ] < 1):
            raise ValueError("work view entry")
    if raw["digest"] != digest(canonical({key: raw[key] for key in _KEYS})):
        raise ValueError("work view checksum")
    return raw


def _head_id(work, position):
    if not position:
        return None
    return QueueStore(work.root, work.queues)._retained_row(HISTORY_QUEUE, position)["id"]


def _row(work, entry):
    item = json.loads(entry[_RECORD])
    if not isinstance(item, dict):
        raise ValueError("work view record")
    if item["status"] in lifecycle.OPEN_STATUS_ORDER and item.get("delivery") is not None:
        completion.validate_page(work, item)
    return work._index_row(item, entry[_CREATOR], entry[_DOING], entry[_BLOCKED])


def _entries(work, rows):
    """View entries for replayed rows, reading each item's last sequence."""
    store = QueueStore(work.root, work.queues)
    entries = {}
    for item_id, entry in rows.items():
        rev = json.loads(entry[11])["rev"]
        seq = _pointer(store, history_id(item_id, HISTORY_RETIREMENT_ORDINAL))
        if seq is None:
            seq = _pointer(store, history_id(item_id, rev))
        if seq is None:
            raise Denied("Missing work-item history pointer")
        entries[item_id] = [entry[11], entry[7], entry[9], entry[10], rev, seq]
    return entries


def _write(work, view):
    payload = {key: view[key] for key in _KEYS}
    payload["digest"] = digest(canonical(payload))
    if len(canonical(payload)) > MAX_BYTES:
        return
    try:
        write_json(work.root / NAME, payload)
    except OSError:
        pass  # Derived state: a failed view write never fails the read.


def _rebuild(work, position):
    """The validating replay, stored only when its exact position is known."""
    rows = {entry[0]: entry for _, entry in work.ledger_entries()}
    view = {"schema": SCHEMA, "position": position, "head_id": None,
            "items": _entries(work, rows)}
    # The replay may have seen appends after the position was read, so its
    # exact position is unknown unless none landed; only then is it stored.
    if work.change_head() == position:
        view["head_id"] = _head_id(work, position)
        _write(work, view)
    return view


def _advance(work, view):
    store = QueueStore(work.root, work.queues)
    # The same shared scope the replay uses: head and messages are one
    # committed state, so the fold never meets a half-written append.
    with _queue_read_stable(work.root):
        head, prefix = store._history(HISTORY_QUEUE) or (0, 0)
        if prefix or view["position"] > head:
            raise Unfoldable("work history boundary moved")
        last = None
        for seq in range(view["position"] + 1, head + 1):
            last = store._message(HISTORY_QUEUE, seq)
            if last is None:
                raise Unfoldable("work history sequence has no message")
            try:
                _fold(work, store, view, last)
            except (Denied, KeyError, TypeError, ValueError, LimitExceeded):
                # Derived state: an entry that no longer folds costs a rebuild,
                # never a failed read. The validating replay is the authority.
                raise Unfoldable("work history message does not fold") from None
        if last is not None:
            view["head_id"] = last["id"]
            view["position"] = head


def _fold(work, store, view, row):
    if "removed" in row or row.get("replaced_by") is not None:
        raise Unfoldable("work history row is no longer live")
    body = store._body(_history_decl(work.queues), row["body"])
    item_id, ordinal = body.get("item"), body.get("ordinal")
    hid = history_id(item_id, ordinal)
    if _pointer(store, hid) != row["seq"]:
        raise Unfoldable("work history pointer does not match its sequence")
    record = _decode_history(_link(store, row, hid, row["seq"]))
    entry = view["items"].get(item_id)
    if ordinal == 1:
        if entry is not None:
            raise Unfoldable("work history seed repeated")
        created = creation.validate_record(item_id, record)
        item = created["work_item"]
        view["items"][item_id] = [canonical(item).decode(), created.get("actor"),
                                  lifecycle.doing_start(None, item),
                                  waits.blocked_since(item), item["rev"], row["seq"]]
        return
    if entry is None or ordinal != entry[_REV] + 1:
        raise Unfoldable("work history does not continue the view")
    if ordinal == HISTORY_RETIREMENT_ORDINAL:
        _retire(work, view, item_id, row["seq"])
        return
    current = json.loads(entry[_RECORD])
    expanded = reduce_message(record, lambda: current, item_id, ordinal)
    if expanded is not record and len(canonical(expanded)) > _event_bound(expanded):
        raise Denied("Expanded work-item event exceeds byte bound")
    lifecycle.validate_transition(work, current, expanded, verify_snapshots=False,
                                  allow_missing_proof=True)
    view["items"][item_id] = [canonical(expanded).decode(), entry[_CREATOR],
                              lifecycle.doing_start(entry[_DOING], expanded),
                              waits.blocked_since(expanded), ordinal, row["seq"]]


def _retire(work, view, item_id, seq):
    # One item's own chain, not the whole ledger: retirement is rare and the
    # exact row must come from the validating replay. The caller holds the
    # shared queue lock, so the locked chain walk runs directly.
    row = work._ledger_row(item_id, work._history_revisions_locked(item_id))
    view["items"][item_id] = [row[11], row[7], row[9], row[10], json.loads(row[11])["rev"], seq]
