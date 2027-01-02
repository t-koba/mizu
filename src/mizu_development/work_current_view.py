"""A derived view of current work items, bound to one exact history position.

The work history is append-only and every record immutable, so the current
state of every item is a function of the history position alone. Nonterminal
items are kept in one small file bound to that position; terminal items are
indexed in checksum-linked ranges, so a page reads only the statuses it asks for and one
change writes only the entries its messages touch. The archive's size never
enters the cost of an open page.

The view serves only while the queue head equals its stored position; a later
read advances it by folding the messages appended since, and anything it
cannot fold exactly falls back to the validating replay, which replaces it.
Delivery validation depends on current snapshots rather than the log, so it
runs again on every serve: an unchanged position never serves a
snapshot-stale answer. The current view preserves the latest blocked revision
through `doing` and clears it only on `open`, so transition liveness needs no
full-chain replay.

The view also retains exact superseded waiter revisions while their delivery
evidence still exists, so interrupted cleanup is retried without scanning the
item's history. A missing, malformed or mismatched view only costs a replay,
and the full replay remains the audit that proves it.

Beside it, ``work-receipt-waits.sqlite3`` is a separate fail-closed derived index
of current active receipt waits (``ci``, ``publication_ci`` and
``proposal_merged``), built sequentially from ``work_history`` in bounded
atomic catch-up transactions. Default keyset pages are pinned to an exact
``(head_seq, head_id)``. The receipt-result mirror may carry its item-key
position across a newer retained head; its poller schedules a fresh pass after
input changes. Pruning, gaps and malformed source or index state refuse reads
instead of rebuilding or serving partial rows.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing, contextmanager

from mizu.errors import Busy, ConfigError, Denied, LimitExceeded
from mizu.fs import canonical, digest, lock, read_json, write_json
from mizu.kernel.queues import QueueStore
from mizu_development.work_history import (HISTORY_QUEUE,
                             _decode_history, _event_bound, _history_decl, _link, _pointer,
                             _queue_read_stable, history_id)

from . import closed_index, completion, creation, lifecycle, waits, work_bounds, work_rows
from .closed_index import Unfoldable
from .wait_resolutions import reduce_message
from .work_records import IDENTIFIER, ITEM_ID, MESSAGE_ID

NAME = "work-view.json"
TERMINAL = closed_index.NAME
SCHEMA = 10
#: Derived receipt-wait discovery index beside the current-item view.
RECEIPT_WAIT_NAME = "work-receipt-waits.sqlite3"
RECEIPT_WAIT_LOCK = "work-receipt-waits.lock"
RECEIPT_WAIT_KINDS = ("ci", "publication_ci", "proposal_merged")
CATCH_UP_LIMIT = 64
MAX_CATCH_UP = 256
_CURSOR_PREFIX = "wr1"
# A declared read bound, not a capacity target: a larger view is ignored and
# rebuilt from the replay, never an error.
MAX_BYTES = closed_index.MAX_BYTES
_KEYS = ("schema", "position", "head_id", "terminal_digest", "terminal_seq", "items", "retirements")
#: Current record, creator, doing start, blocked start, prior blocked revision,
#: current revision and the history sequence that wrote it.
_RECORD, _CREATOR, _DOING, _BLOCKED, _BLOCKED_REV, _REV, _SEQ = range(7)


def active(work):
    """Index rows of nonterminal items: the whole cost of an open page."""
    try:
        return {item_id: _row(work, entry)
                for item_id, entry in _current(work)["items"].items()}
    except (KeyError, TypeError, ValueError):
        return {entry[0]: entry for _, entry in work.ledger_entries()
                if entry[2] in lifecycle.OPEN_STATUSES}


def terminal(work):
    """Index rows of terminal items."""
    try:
        entries = _terminal_entries(work, _current(work))
        return {item_id: _row(work, entry) for item_id, entry in entries.items()}
    except (KeyError, TypeError, ValueError, Unfoldable):
        return {entry[0]: entry for _, entry in work.ledger_entries()
                if entry[2] in lifecycle.TERMINALS}


def _terminal_entries(work, view):
    if "replayed" in view:
        return view["replayed"]
    with closed_index.archive(work.root / TERMINAL, view["terminal_digest"]) as index:
        return index.entries()


def terminal_page(work, select):
    """Select against one proved root or restart the entire page on replay."""
    view = _current(work)
    try:
        with closed_index.archive(work.root / TERMINAL, view["terminal_digest"]) as index:
            return select(index)
    except Unfoldable:
        pass
    if "replayed" not in view:
        view = _rebuild(work, work.change_head())
    with closed_index.archive(None) as index:
        index.replace(view["replayed"])
        return select(index)


def known(work, item_id):
    if creation.ITEM_ID.fullmatch(item_id) is None:
        return False
    view = _current(work)
    if item_id in view["items"]:
        return True
    try:
        with closed_index.archive(work.root / TERMINAL, view["terminal_digest"]) as index:
            return index.entry(item_id) is not None
    except Unfoldable:
        if "replayed" not in view:
            view = _rebuild(work, work.change_head())
        return item_id in view["items"] or item_id in view["replayed"]

def origin_facts(work, origins, *, role_name=None):
    """Exact-origin work summary over the current view and counted terminal index.

    Returns one ``{total, latest}`` row per requested origin. Open, doing and
    blocked items use the same role visibility as open-work pages; terminal
    items follow the closed-page read grant. The latest item follows
    closed-page ordering: newest ``updated_at``, then ascending ID. Requested
    active records are selected during view validation; terminal matches use
    existing counted origin ranges (one candidate per status).
    A damaged terminal index falls back to the same validating replay as a
    closed page. No prompt body, reason or work history is exposed here.
    """
    if isinstance(origins, (str, bytes)) or not isinstance(origins, (list, tuple, set, frozenset)):
        raise Denied("work-item origins must be a finite sequence")
    wanted = set(origins)
    for origin in wanted:
        creation.validate_origin(origin)
        if origin is None:
            raise Denied("work-item origin lookup needs exact text")
    if not wanted:
        return {}
    view = _current(work, origins=wanted)

    def build(active_origins, terminal_index=None, terminal_entries=None):
        facts = {origin: {"total": 0, "latest": None} for origin in wanted}

        def consider(origin, item):
            if item.get("status") in lifecycle.TERMINALS:
                work_rows.closed_row(item)
            current = facts[origin]["latest"]
            key = (work_rows.timestamp_order(item["updated_at"]),
                   -int(item["id"][3:], 16))
            if current is None or key > (
                    work_rows.timestamp_order(current["updated_at"]),
                    -int(current["id"][3:], 16)):
                facts[origin]["latest"] = item

        for origin, entries in active_origins.items():
            for entry in entries.values():
                item = json.loads(entry[_RECORD])
                if waits.visible_to_role(item, role_name):
                    facts[origin]["total"] += 1
                    consider(origin, item)

        if terminal_entries is not None:
            for entry in terminal_entries.values():
                item = json.loads(entry[_RECORD])
                origin = item.get("origin")
                if origin in facts:
                    facts[origin]["total"] += 1
                    consider(origin, item)
        else:
            for origin in wanted:
                for status in sorted(lifecycle.TERMINALS):
                    prefix = [2, origin, status]
                    total, keys = terminal_index.page(prefix, prefix + [float("inf")], 1)
                    facts[origin]["total"] += total
                    if keys:
                        consider(origin, terminal_index.record(keys[0]))
        return {origin: {
            "total": row["total"],
            "latest": (None if row["latest"] is None else {
                "id": row["latest"]["id"], "status": row["latest"]["status"]}),
        } for origin, row in facts.items()}

    if "replayed" in view:
        return build(view["_origin_items"], terminal_entries=view["replayed"])
    try:
        with closed_index.archive(work.root / TERMINAL, view["terminal_digest"]) as index:
            return build(view["_origin_items"], terminal_index=index)
    except Unfoldable:
        rebuilt = _rebuild(work, work.change_head(), origins=wanted)
        if "replayed" not in rebuilt:
            raise Denied("Work origin index is unavailable") from None
        return build(rebuilt["_origin_items"], terminal_entries=rebuilt["replayed"])


def current_details(work, item_id):
    """Return one current item and its hold ages from the exact derived view."""
    if not isinstance(item_id, str) or creation.ITEM_ID.fullmatch(item_id) is None:
        raise Denied("Invalid work-item ID")
    view = _current(work)
    entry = view["items"].get(item_id)
    if entry is None:
        if "replayed" in view:
            entry = view["replayed"].get(item_id)
        else:
            try:
                with closed_index.archive(work.root / TERMINAL, view["terminal_digest"]) as index:
                    entry = index.entry(item_id)
            except Unfoldable:
                view = _rebuild(work, work.change_head())
                entry = view["items"].get(item_id) or view["replayed"].get(item_id)
    if entry is None:
        raise Denied(f"Work item {item_id} has no immutable seed")
    try:
        _checked_entry(item_id, entry)
        record = json.loads(entry[_RECORD])
        if not isinstance(record, dict) or record.get("id") != item_id or record.get("rev") != entry[_REV]:
            raise ValueError("work view record")
        source = work._history_record(item_id, entry[_REV])
        if entry[_REV] == 1 and source is not None:
            source = creation.validate_record(item_id, source)["work_item"]
        if source is None or canonical(source) != canonical(record):
            raise ValueError("work view differs from exact history head")
    except (KeyError, TypeError, ValueError, RecursionError):
        view = _rebuild(work, work.change_head())
        entry = view["items"].get(item_id) or view.get("replayed", {}).get(item_id)
        if entry is None:
            raise Denied(f"Work item {item_id} has no immutable seed") from None
        record = json.loads(entry[_RECORD])
    if record["status"] == "done":
        completion.validate_completion(work, record)
    return record, entry[_DOING], entry[_BLOCKED]


def blocked_waiter(work, item_id, current=None):
    """Exact last blocked revision retained across doing revisions, until open."""
    if current is not None and current["status"] == "blocked":
        item = dict(current)
        item["blocked_since"] = waits.blocked_since(item)
        return item
    view = _current(work)
    entry = view["items"].get(item_id)
    if entry is None:
        return None
    revision = entry[_BLOCKED_REV]
    if revision is None:
        if json.loads(entry[_RECORD])["status"] == "blocked":
            raise Denied("Current blocked work item lacks its waiter revision")
        return None
    current = json.loads(entry[_RECORD])
    if revision > current["rev"]:
        raise Denied("Invalid blocked-waiter projection")
    item = work._history_record(item_id, revision)
    if revision == 1 and item is not None:
        item = creation.validate_record(item_id, item)["work_item"]
    if item is None or item.get("rev") != revision or item.get("status") != "blocked":
        raise Denied("Invalid blocked-waiter history revision")
    if revision > 1:
        previous = work._history_record(item_id, revision - 1)
        if revision == 2 and previous is not None:
            previous = creation.validate_record(item_id, previous)["work_item"]
        if previous is None:
            raise Denied("Blocked-waiter history lacks its predecessor")
        lifecycle.validate_transition(work, previous, item, verify_snapshots=False,
                                      allow_missing_proof=True)
    item["blocked_since"] = waits.blocked_since(item)
    return item


def retirement_revisions(work, item_id):
    """Exact superseded waiter revisions whose delivery cleanup still needs retry."""
    view = _current(work)
    return tuple(view["retirements"].get(item_id, ()))


def clear_retirement(work, item_id, revision):
    """Forget one resolved cleanup candidate in the derived current view."""
    view = _current(work)
    revisions = view["retirements"].get(item_id)
    if revisions is None or revision not in revisions:
        return
    remaining = [rev for rev in revisions if rev != revision]
    if remaining:
        view["retirements"][item_id] = remaining
    else:
        del view["retirements"][item_id]
    _write(work, view)


def rows(work):
    """Current index rows per item, served from the view when it is exact."""
    view = _current(work)
    try:
        entries = dict(view["items"])
        entries.update(_terminal_entries(work, view))
        return {item_id: _row(work, entry) for item_id, entry in entries.items()}
    except (KeyError, TypeError, ValueError, Unfoldable):
        # A checksum-valid view can still hold a record the row builder
        # refuses; the replay is the authority and replaces it.
        return {entry[0]: entry for _, entry in work.ledger_entries()}


def positions(work, after=None, limit=None):
    """Latest active positions plus only the needed closed change range."""
    view = _current(work)
    latest = {item_id: entry[_SEQ] for item_id, entry in view["items"].items()}
    if (after or 0) < view["terminal_seq"]:
        try:
            with closed_index.archive(work.root / TERMINAL, view["terminal_digest"]) as index:
                _, keys = index.page([1, (after or 0) + 1], [2], limit)
                latest.update({item_id: seq for _, seq, item_id in keys})
        except Unfoldable:
            if "replayed" not in view:
                view = _rebuild(work, work.change_head())
            latest = {key: entry[_SEQ] for side in ("items", "replayed")
                      for key, entry in view[side].items()}
    return latest, view["position"]


def _empty_view():
    return {"schema": SCHEMA, "position": 0, "head_id": None,
            "terminal_digest": closed_index.EMPTY, "terminal_seq": 0, "items": {},
            "retirements": {}}


def _current(work, *, origins=None):
    """The view made exact at the history head, or rebuilt from the replay."""
    position = work.change_head()
    # change_head checked for a retained or pending undeclared source. A
    # deployment without that source neither consumes nor builds its caches.
    if HISTORY_QUEUE not in work.queues:
        view = _empty_view()
        if origins is not None:
            view["_origin_items"] = {origin: {} for origin in origins}
        return view
    view = _load(work, origins=origins)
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
    return _rebuild(work, position, origins=origins)


def _load(work, *, origins=None):
    try:
        view = _checked(read_json(work.root / NAME, None, max_bytes=MAX_BYTES), origins=origins)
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


def _checked(raw, *, origins=None):
    if not isinstance(raw, dict) or set(raw) != set(_KEYS) | {"digest"}:
        raise ValueError("not a work view")
    if raw["schema"] != SCHEMA or type(raw["position"]) is not int or raw["position"] < 0:
        raise ValueError("work view header")
    if raw["head_id"] is not None and not isinstance(raw["head_id"], str):
        raise ValueError("work view head")
    if (type(raw["terminal_seq"]) is not int or not 0 <= raw["terminal_seq"] <= raw["position"]):
        raise ValueError("work view terminal position")
    if (not isinstance(raw["terminal_digest"], str) or len(raw["terminal_digest"]) != 64
            or any(char not in "0123456789abcdef" for char in raw["terminal_digest"])):
        raise ValueError("work view terminal digest")
    items = raw["items"]
    if not isinstance(items, dict):
        raise ValueError("work view items")
    origin_items = ({origin: {} for origin in origins} if origins is not None else None)
    for item_id, entry in items.items():
        record = _checked_entry(item_id, entry)
        origin = record.get("origin")
        if origin_items is not None and isinstance(origin, str) and origin in origin_items:
            origin_items[origin][item_id] = entry
    retirements = raw["retirements"]
    if not isinstance(retirements, dict):
        raise ValueError("work retirement view")
    for item_id, revisions in retirements.items():
        if (not isinstance(item_id, str) or creation.ITEM_ID.fullmatch(item_id) is None
                or not isinstance(revisions, list) or not revisions
                or any(type(rev) is not int or rev < 1 for rev in revisions)
                or revisions != sorted(set(revisions))):
            raise ValueError("work retirement view")
    if raw["digest"] != digest(canonical({key: raw[key] for key in _KEYS})):
        raise ValueError("work view checksum")
    if origin_items is not None:
        raw = dict(raw)
        raw["_origin_items"] = origin_items
    return raw


def _checked_entry(item_id, entry):
    if (not isinstance(item_id, str) or creation.ITEM_ID.fullmatch(item_id) is None
            or not isinstance(entry, list) or len(entry) != 7
            or not isinstance(entry[_RECORD], str)
            or any(value is not None and not isinstance(value, str)
                   for value in entry[_CREATOR:_BLOCKED_REV])
            or type(entry[_REV]) is not int or entry[_REV] < 1
            or entry[_BLOCKED_REV] is not None
            and (type(entry[_BLOCKED_REV]) is not int or not 1 <= entry[_BLOCKED_REV] <= entry[_REV])
            or type(entry[_SEQ]) is not int or entry[_SEQ] < 1):
        raise ValueError("work view entry")
    record = json.loads(entry[_RECORD])
    if (not isinstance(record, dict) or record.get("id") != item_id or record.get("rev") != entry[_REV]
            or record.get("status") == "open" and entry[_BLOCKED_REV] is not None
            or record.get("status") == "blocked" and entry[_BLOCKED_REV] != entry[_REV]):
        raise ValueError("work view blocked-waiter projection")
    return record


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


def _entries(work, rows, blocked_waiters):
    """View entries for replayed rows, using validated sequence and block history."""
    entries = {}
    for item_id, (entry, seq) in rows.items():
        rev = json.loads(entry[11])["rev"]
        entries[item_id] = [entry[11], entry[7], entry[9], entry[10],
                            blocked_waiters.get(item_id), rev, seq]
    return entries


def _write(work, view):
    payload = {key: view[key] for key in _KEYS}
    encoded = canonical(payload)
    # The stored checksum is one 64-hex member plus its comma and JSON syntax.
    if len(encoded) + len(b',"digest":"') + 64 + 1 > MAX_BYTES:
        return
    payload["digest"] = digest(encoded)
    try:
        write_json(work.root / NAME, payload)
    except OSError:
        pass  # Derived state: a failed view write never fails the read.


def _rebuild(work, position, *, origins=None):
    """The validating replay, stored only when its exact position is known."""
    superseded_waits = []
    blocked_waiters = {}
    rows = {entry[0]: (entry, seq)
            for _, entry, seq in work.ledger_entries(
                with_sequences=True, superseded_waits=superseded_waits,
                blocked_waiters=blocked_waiters)}
    entries = _entries(work, rows, blocked_waiters)
    view = _empty_view()
    origin_items = {origin: {} for origin in origins} if origins is not None else None
    for item in superseded_waits:
        if _retirement_pending(work, item):
            view["retirements"].setdefault(item["id"], []).append(item["rev"])
    closed = {}
    for item_id, entry in entries.items():
        item = json.loads(entry[_RECORD])
        if item["status"] in lifecycle.OPEN_STATUS_ORDER:
            view["items"][item_id] = entry
            origin = item.get("origin")
            if origin_items is not None and isinstance(origin, str) and origin in origin_items:
                origin_items[origin][item_id] = entry
        else:
            closed[item_id] = entry
    if origin_items is not None:
        view["_origin_items"] = origin_items
    view["replayed"] = closed
    # A replay may have observed a later head. Only publish when it stayed
    # fixed, and always return the fence actually represented by these rows.
    view["position"] = max((entry[_SEQ] for entry in entries.values()), default=0)
    view["terminal_seq"] = max((entry[_SEQ] for entry in closed.values()), default=0)
    if view["position"] != position or work.change_head() != position:
        view["terminal_digest"] = None
        return view
    view["head_id"] = _head_id(work, position)
    if not closed and not (work.root / TERMINAL).exists():
        _write(work, view)
        return view
    try:
        view["terminal_digest"] = closed_index.rebuild(work.root / TERMINAL, closed)
    except Unfoldable:
        # Never bind a failed cache write as an empty set.
        view["terminal_digest"] = None
    else:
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
        state = {}
        last = None
        for seq in range(view["position"] + 1, head + 1):
            last = store._message(HISTORY_QUEUE, seq)
            if last is None:
                raise Unfoldable("work history sequence has no message")
            try:
                _fold(work, store, view, last, state)
            except (Denied, KeyError, TypeError, ValueError, LimitExceeded):
                # Derived state: an entry that no longer folds costs a rebuild,
                # never a failed read. The validating replay is the authority.
                raise Unfoldable("work history message does not fold") from None
    if state:
        with closed_index.archive(work.root / TERMINAL, view["terminal_digest"], write=True) as index:
            index.replace(state)
            view["terminal_digest"] = index.root
        for entry in state.values():
            if entry is not None:
                view["terminal_seq"] = max(view["terminal_seq"], entry[_SEQ])
    if last is not None:
        view["head_id"] = last["id"]
        view["position"] = head


def _place(view, state, item_id, entry):
    item = json.loads(entry[_RECORD])
    origin_items = view.get("_origin_items")
    previous = view["items"].get(item_id)
    if origin_items is not None and previous is not None:
        old_origin = json.loads(previous[_RECORD]).get("origin")
        if isinstance(old_origin, str) and old_origin in origin_items:
            origin_items[old_origin].pop(item_id, None)
    if item["status"] in lifecycle.OPEN_STATUS_ORDER:
        if item_id in state:
            state[item_id] = None
        view["items"][item_id] = entry
        origin = item.get("origin")
        if origin_items is not None and isinstance(origin, str) and origin in origin_items:
            origin_items[origin][item_id] = entry
    else:
        view["items"].pop(item_id, None)
        state[item_id] = entry


def _retirement_pending(work, item):
    """Keep only exact superseded waits with retained delivery evidence."""
    kind = (item.get("wait") or {}).get("kind")
    try:
        if kind in ("ci", "publication_ci"):
            from . import ci_waits
            return ci_waits.retirement_pending(work, item)
        if kind == "proposal_merged":
            from . import proposal_waits
            return proposal_waits.retirement_pending(work, item)
        return False
    except (Busy, ConfigError, Denied, LimitExceeded, OSError, ValueError, TypeError,
            KeyError, AttributeError, OverflowError, RecursionError):
        return True


def _fold(work, store, view, row, state):
    if "removed" in row or row.get("replaced_by") is not None:
        raise Unfoldable("work history row is no longer live")
    body = _history_decl(work.queues).validate_body(row["body"])
    item_id, ordinal = body.get("item"), body.get("ordinal")
    hid = history_id(item_id, ordinal)
    if _pointer(store, hid) != row["seq"]:
        raise Unfoldable("work history pointer does not match its sequence")
    record = _decode_history(_link(store, row, hid, row["seq"], body))
    entry = view["items"].get(item_id)
    if entry is None:
        entry = state.get(item_id)
        if item_id not in state:
            with closed_index.archive(work.root / TERMINAL, view["terminal_digest"]) as index:
                entry = index.entry(item_id)
                if entry is not None:
                    state[item_id] = entry
    if ordinal == 1:
        if entry is not None:
            raise Unfoldable("work history seed repeated")
        created = creation.validate_record(item_id, record)
        item = created["work_item"]
        _place(view, state, item_id,
               [canonical(item).decode(), created.get("actor"),
                lifecycle.doing_start(None, item), waits.blocked_since(item),
                item["rev"] if item["status"] == "blocked" else None,
                item["rev"], row["seq"]])
        return
    if entry is None or ordinal != entry[_REV] + 1:
        raise Unfoldable("work history does not continue the view")
    current = json.loads(entry[_RECORD])
    expanded = reduce_message(record, lambda: current, item_id, ordinal)
    if expanded is not record and len(canonical(expanded)) > _event_bound(expanded):
        raise Denied("Expanded work-item event exceeds byte bound")
    lifecycle.validate_transition(work, current, expanded, verify_snapshots=False,
                                  allow_missing_proof=True)
    if _retirement_pending(work, current):
        revisions = view["retirements"].setdefault(item_id, [])
        if current["rev"] not in revisions:
            revisions.append(current["rev"])
            revisions.sort()
    blocked_revision = entry[_BLOCKED_REV]
    if expanded["status"] == "open":
        blocked_revision = None
    elif expanded["status"] == "blocked":
        blocked_revision = expanded["rev"]
    _place(view, state, item_id,
           [canonical(expanded).decode(), entry[_CREATOR],
            lifecycle.doing_start(entry[_DOING], expanded), waits.blocked_since(expanded),
            blocked_revision, ordinal, row["seq"]])


# -- Receipt-wait discovery index ------------------------------------------------

# Audit repair and out-of-band fixture writes discard the rollback journal too.
DERIVED_FILES = (NAME, *closed_index.FILES, RECEIPT_WAIT_NAME, RECEIPT_WAIT_NAME + "-journal")


_WAIT_TABLE = ("CREATE TABLE waits (item TEXT PRIMARY KEY, kind TEXT, event TEXT, "
               "seq INTEGER, rev INTEGER, holder TEXT, wait_digest TEXT) WITHOUT ROWID")
_POSITION_TABLE = "CREATE TABLE checkpoint (position INTEGER, head_id TEXT, checksum TEXT)"


def _checkpoint(db, store, head):
    if {sql for sql, in db.execute("SELECT sql FROM sqlite_schema LIMIT 3")} != {_WAIT_TABLE, _POSITION_TABLE}:
        raise Denied("Malformed work receipt-wait index schema")
    rows = db.execute("SELECT * FROM checkpoint LIMIT 2").fetchall()
    if len(rows) != 1:
        raise Denied("Malformed work receipt-wait index checkpoint")
    position, event, checksum = rows[0]
    if type(position) is not int or not 0 <= position <= head:
        raise Denied("Work receipt-wait index head mismatch")
    if position:
        boundary = store._retained_row(HISTORY_QUEUE, position)
        if not isinstance(boundary, dict) or event != boundary.get("id"):
            raise Denied("Work receipt-wait index head mismatch")
    elif event is not None:
        raise Denied("Work receipt-wait index head mismatch")
    if (checksum != digest(canonical([position, event]))
            or not position and db.execute("SELECT 1 FROM waits LIMIT 1").fetchone()):
        raise Denied("Work receipt-wait index head mismatch")
    return position, event


def _receipt_previous(work, item_id, ordinal):
    previous = work._history_record(item_id, ordinal - 1)
    if previous is None:
        raise Denied("Gapped work-item history")
    if ordinal == 2:
        return creation.validate_record(item_id, previous)["work_item"]
    return previous


def _history_event(work, store, row):
    """Decode and validate one history message exactly, including compact events."""
    if not isinstance(row, dict) or "removed" in row or row.get("replaced_by") is not None:
        raise Denied("Work history row is no longer live")
    if type(row.get("seq")) is not int or not isinstance(row.get("body"), dict):
        raise Denied("Malformed work history row")
    body = _history_decl(work.queues).validate_body(row["body"])
    item_id, ordinal = body.get("item"), body.get("ordinal")
    hid = history_id(item_id, ordinal)
    if _pointer(store, hid) != row["seq"]:
        raise Denied("Broken work-item history pointer")
    body = _link(store, row, hid, row["seq"], body)
    record = _decode_history(body)
    if ordinal == 1:
        created = creation.validate_record(item_id, record)
        return item_id, ordinal, created["work_item"]
    previous = _receipt_previous(work, item_id, ordinal)
    expanded = reduce_message(record, lambda: previous, item_id, ordinal)
    if expanded is not record and len(canonical(expanded)) > _event_bound(expanded):
        raise Denied("Expanded work-item event exceeds byte bound")
    lifecycle.validate_transition(work, previous, expanded, verify_snapshots=False,
                                  allow_missing_proof=True)
    if expanded.get("rev") != ordinal:
        raise Denied("Work-item history revision does not match its ordinal")
    return item_id, ordinal, expanded


def _receipt_wait_row(work, store, row):
    item_id, ordinal, record = _history_event(work, store, row)
    if record.get("status") not in lifecycle.HOLDING:
        return item_id, None, record
    wait = record.get("wait")
    if not isinstance(wait, dict) or wait.get("kind") not in RECEIPT_WAIT_KINDS:
        return item_id, None, record
    holder = record.get("holder")
    if not isinstance(holder, str) or IDENTIFIER.fullmatch(holder) is None:
        raise Denied("Malformed active receipt-wait holder")
    candidate = {"item": item_id, "kind": wait["kind"], "event": row["id"], "seq": row["seq"],
                 "rev": ordinal, "holder": holder, "wait_digest": digest(canonical(wait))}
    return item_id, candidate, record


def _receipt_history_head(work, store, *, validate):
    head, prefix = store._history(HISTORY_QUEUE) or (0, 0)
    if prefix:
        raise Denied("Work history cannot be pruned")
    if not head:
        return 0, None
    row = store._retained_row(HISTORY_QUEUE, head)
    if not isinstance(row, dict):
        raise Denied("Work history head is missing")
    if validate:
        _history_event(work, store, row)
    return head, row["id"]


@contextmanager
def _receipt_index(work, limit, *, page=False):
    """Fold one batch and serve under the same stable queue head and transaction."""
    if type(limit) is not int or not 1 <= limit <= MAX_CATCH_UP:
        raise Denied(f"Work receipt-wait catch-up limit must be an integer in [1, {MAX_CATCH_UP}]")
    work.check_source()
    path = work.root / RECEIPT_WAIT_NAME
    with lock(work.root / "locks" / RECEIPT_WAIT_LOCK), _queue_read_stable(work.root):
        store = QueueStore(work.root, work.queues)
        head, head_id = _receipt_history_head(work, store, validate=page)
        try:
            new = not path.exists() or not path.stat().st_size
            with closing(sqlite3.connect(path, timeout=0)) as db, db:
                db.row_factory = sqlite3.Row
                db.execute("BEGIN")
                if new:
                    db.execute(_WAIT_TABLE)
                    db.execute(_POSITION_TABLE)
                    db.execute("INSERT INTO checkpoint VALUES (0, NULL, ?)",
                               (digest(canonical([0, None])),))
                start, event = _checkpoint(db, store, head)
                stop = min(head, start + limit)
                for seq in range(start + 1, stop + 1):
                    row = store._retained_row(HISTORY_QUEUE, seq)
                    if not isinstance(row, dict):
                        raise Denied("Work history sequence is missing")
                    event = row["id"]
                    item_id, candidate, _ = _receipt_wait_row(work, store, row)
                    if candidate is None:
                        db.execute("DELETE FROM waits WHERE item = ?", (item_id,))
                    else:
                        db.execute("INSERT OR REPLACE INTO waits VALUES "
                                   "(:item, :kind, :event, :seq, :rev, :holder, :wait_digest)", candidate)
                if stop > start:
                    db.execute("UPDATE checkpoint SET position=?, head_id=?, checksum=?",
                               (stop, event, digest(canonical([stop, event]))))
                yield db, store, {"position": stop, "head_id": event, "head_seq": head,
                                  "caught_up": (stop, event) == (head, head_id)}, head_id
        except sqlite3.Error as exc:
            raise Denied("Malformed work receipt-wait index") from exc


def advance_receipt_waits(work, *, limit=CATCH_UP_LIMIT) -> dict:
    """Advance the derived receipt-wait index by one bounded durable transaction.

    Each call processes at most ``limit`` contiguous history messages and
    atomically publishes the new position and rows. The index is derived only
    from ``work_history``; pruning, gaps, malformed source records and head or
    index corruption fail closed.
    """
    with _receipt_index(work, limit) as (_, _, result, _):
        return result


def _receipt_cursor(cursor):
    if cursor is None:
        return None
    if not isinstance(cursor, str) or len(cursor) > work_bounds.MAX_CURSOR_CHARS:
        raise Denied("Invalid work receipt-wait cursor")
    parts = cursor.split("|")
    if len(parts) != 4 or parts[0] != _CURSOR_PREFIX:
        raise Denied("Invalid work receipt-wait cursor")
    seq_text, head_id, after = parts[1], parts[2], parts[3]
    if not seq_text.isdigit() or str(int(seq_text)) != seq_text or int(seq_text) < 1:
        raise Denied("Invalid work receipt-wait cursor")
    if MESSAGE_ID.fullmatch(head_id) is None or after and ITEM_ID.fullmatch(after) is None:
        raise Denied("Invalid work receipt-wait cursor")
    return int(seq_text), head_id, after


def _receipt_cursor_token(head_seq, head_id, after_item):
    token = f"{_CURSOR_PREFIX}|{head_seq}|{head_id}|{after_item}"
    if len(token) > work_bounds.MAX_CURSOR_CHARS:
        raise LimitExceeded("Work receipt-wait cursor exceeds character bound")
    return token


def receipt_wait_page(work, *, cursor=None, limit=25, advance_limit=CATCH_UP_LIMIT,
                       include_records=False, allow_head_advance=False) -> dict:
    """Page current active receipt waits by item key.

    The default cursor is bound to one exact ``(head_seq, head_id)`` and a
    changed head fails closed. An internal mirror may opt into carrying the
    item-key position across a newer head, after the pinned event is verified
    still retained; it must finish the scan and schedule a fresh first-page
    pass when its input generation changed. Malformed source or index state,
    pruning and gaps fail closed. ``include_records`` returns each exact
    validated current record within the same byte-bounded page.
    """
    work_bounds.validate_page_limit(limit)
    if type(include_records) is not bool:
        raise Denied("Invalid work receipt-wait record selection")
    if type(allow_head_advance) is not bool:
        raise Denied("Invalid work receipt-wait cursor policy")
    pinned = _receipt_cursor(cursor)
    with _receipt_index(work, advance_limit, page=True) as (db, store, index, head_id):
        head = index["head_seq"]
        if pinned is not None:
            pinned_seq, pinned_head_id, _ = pinned
            if pinned_seq > head:
                raise Denied("Work receipt-wait cursor head mismatch; reopen without a cursor")
            pinned_row = store._retained_row(HISTORY_QUEUE, pinned_seq)
            if not isinstance(pinned_row, dict) or pinned_row.get("id") != pinned_head_id:
                raise Denied("Work receipt-wait cursor head mismatch; reopen without a cursor")
            _history_event(work, store, pinned_row)
            if not allow_head_advance and pinned[:2] != (head, head_id):
                raise Denied("Work receipt-wait cursor head mismatch; reopen without a cursor")
        if not index["caught_up"]:
            resume = cursor if pinned is not None else _receipt_cursor_token(head, head_id, "")
            return {"items": [], "cursor": cursor, "next_cursor": resume,
                    "head_seq": head, "head_id": head_id, "indexed_seq": index["position"],
                    "truncated": False, "ready": False}
        after = "" if pinned is None else pinned[2]
        eligible = db.execute("SELECT * FROM waits WHERE item > ? ORDER BY item LIMIT ?",
                              (after, limit + 1)).fetchall()
        selected = []
        size = 1024
        for entry in eligible[:limit]:
            seq = entry["seq"]
            if type(seq) is not int or not 1 <= seq <= head:
                raise Denied("Malformed work receipt-wait index sequence")
            item_id, row, record = _receipt_wait_row(
                work, store, store._retained_row(HISTORY_QUEUE, seq))
            if (row is None or row != dict(entry) or type(entry["rev"]) is not int
                    or _pointer(store, history_id(item_id, row["rev"] + 1)) is not None):
                raise Denied("Malformed work receipt-wait index binding")
            selected_row = {**row, "record": record} if include_records else row
            row_bytes = len(canonical(selected_row))
            if size + row_bytes + 1 > work_bounds.MAX_PAGE_BYTES:
                if not selected:
                    raise LimitExceeded("Work receipt-wait row exceeds page byte bound")
                break
            selected.append(selected_row)
            size += row_bytes + 1
    more = len(eligible) > len(selected)
    result = {"items": selected, "cursor": cursor,
              "next_cursor": (_receipt_cursor_token(head, head_id, selected[-1]["item"])
                              if more and selected else None),
              "head_seq": head, "head_id": head_id, "indexed_seq": index["position"],
              "truncated": more, "ready": True}
    if len(canonical(result)) > work_bounds.MAX_PAGE_BYTES:
        raise LimitExceeded("Work receipt-wait page exceeds byte bound")
    return result
