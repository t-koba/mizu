"""A derived view of current work items, bound to one exact history position.

The work history is append-only and every record immutable, so the current
state of every item is a function of the history position alone. Nonterminal
items are kept in one small file bound to that position; terminal items are
kept one file per item, so a page reads only the statuses it asks for and one
change writes only the entries its messages touch. The archive's size never
enters the cost of an open page.

The view serves only while the queue head equals its stored position; a later
read advances it by folding the messages appended since, and anything it
cannot fold exactly falls back to the validating replay, which replaces it.
Delivery validation depends on current snapshots rather than the log, so it
runs again on every serve: an unchanged position never serves a
snapshot-stale answer.

The view is derived state and holds no fact of its own: a missing, malformed
or mismatched view only costs a replay, and the full replay remains the audit
that proves it.

Beside it, ``work-receipt-waits.sqlite3`` is a separate fail-closed derived index
of current active receipt waits (``ci``, ``publication_ci`` and
``proposal_merged``), built sequentially from ``work_history`` in bounded
atomic catch-up transactions. Its keyset pages are pinned to an exact
``(head_seq, head_id)``; pruning, gaps, malformed source or index state and
head mismatch refuse reads instead of rebuilding or serving partial rows.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing, contextmanager

from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical, digest, lock, read_json, write_json
from mizu.kernel.queues import QueueStore
from mizu_development.work_history import (HISTORY_QUEUE, HISTORY_RETIREMENT_ORDINAL,
                             _decode_history, _event_bound, _history_decl, _link, _pointer,
                             _queue_read_stable, history_id)

from . import completion, creation, lifecycle, waits, work_bounds, work_rows
from .wait_resolutions import reduce_message
from .work_records import IDENTIFIER, ITEM_ID, MESSAGE_ID

NAME = "work-view.json"
TERMINAL = "work-view-closed"
SCHEMA = 6
#: Derived receipt-wait discovery index beside the current-item view.
RECEIPT_WAIT_NAME = "work-receipt-waits.sqlite3"
RECEIPT_WAIT_LOCK = "work-receipt-waits.lock"
RECEIPT_WAIT_KINDS = ("ci", "publication_ci", "proposal_merged")
CATCH_UP_LIMIT = 64
MAX_CATCH_UP = 256
_CURSOR_PREFIX = "wr1"
# A declared read bound, not a capacity target: a larger view is ignored and
# rebuilt from the replay, never an error.
MAX_BYTES = 64 * 1024 * 1024
_KEYS = ("schema", "position", "head_id", "terminal_digest", "terminal_seq", "items")
#: One item entry: current record, creator, doing start, blocked start,
#: latest revision and the history sequence that wrote it.
_RECORD, _CREATOR, _DOING, _BLOCKED, _REV, _SEQ = range(6)


class Unfoldable(Exception):
    """The messages since the stored position do not continue it exactly."""


def active(work):
    """Index rows of nonterminal items: the whole cost of an open page."""
    try:
        return {item_id: _row(work, entry)
                for item_id, entry in _current(work)["items"].items()}
    except (KeyError, TypeError, ValueError):
        return {entry[0]: entry for _, entry in work.ledger_entries()
                if entry[2] in lifecycle.OPEN_STATUSES}


def terminal(work):
    """Index rows of terminal items, one stored file each."""
    try:
        return {item_id: _row(work, entry) for item_id, entry in _terminal_rows(work).items()}
    except (KeyError, TypeError, ValueError):
        return {entry[0]: entry for _, entry in work.ledger_entries()
                if entry[2] in lifecycle.TERMINALS}


def _terminal_rows(work):
    """Terminal entries from the stored side, its rebuild, or the replay.

    Derived state only ever costs a replay: a view that cannot be stored or
    does not fold is replaced, never raised out of a read.
    """
    try:
        return _terminal_entries(work, _current(work))
    except Unfoldable:
        pass
    try:
        return _terminal_entries(work, _rebuild(work, work.change_head()))
    except Unfoldable:
        return {entry[0]: entry for _, entry in work.ledger_entries()
                if entry[2] in lifecycle.TERMINALS}


def terminal_keys(work):
    """(item ID, status, update order, stored name) per terminal item.

    The stored name set is proved by its digest, and each name carries the
    fields a page filters and orders by, so no record is opened. The name is
    also the handle a record read passes back, so opening one record never
    lists the set again. A view that cannot serve falls back to the
    validating replay.
    """
    try:
        view = _current(work)
        keys = []
        for name in _terminal_names(work, view):
            item_id, status, updated, _ = _terminal_key(name)
            keys.append((item_id, status, updated, name))
        return keys
    except (KeyError, TypeError, ValueError, Unfoldable):
        entries = _entries(work, {entry[0]: entry for _, entry in work.ledger_entries()})
        keys = []
        for item_id, entry in entries.items():
            item = json.loads(entry[_RECORD])
            if item["status"] in lifecycle.TERMINALS:
                keys.append((item_id, item["status"],
                             work_rows.timestamp_order(item["updated_at"]),
                             _terminal_name(entry)))
        return keys


def terminal_record(work, item_id, name=None):
    """One terminal item's stored record text, opened only when asked for.

    ``name`` is the handle ``terminal_keys`` returned for the item; without
    one the stored set is listed once.
    """
    view = _current(work)
    names = None
    if name is not None:
        try:
            names = [name] if _terminal_key(name)[0] == item_id else []
        except Unfoldable:
            names = None
    entry = _stored_terminal(work, view, item_id, names)
    if entry is None:
        entry = _stored_terminal(work, _rebuild(work, work.change_head()), item_id)
    if entry is not None:
        return entry[_RECORD]
    # The stored side is a cache: a record it cannot serve is answered from
    # the replay, never raised out of a read. The replay row is the index
    # shape, whose 11th field is the record text and 3rd the status.
    replayed = {row[0]: row for _, row in work.ledger_entries()}.get(item_id)
    if replayed is None or replayed[2] not in lifecycle.TERMINALS:
        raise Denied(f"Work item {item_id} is not terminal")
    return replayed[11]


def known(work, item_id):
    """Whether the exact view holds this identity."""
    view = _current(work)
    if item_id in view["items"]:
        return True
    if creation.ITEM_ID.fullmatch(item_id) is None:
        return False
    names = _names(work)
    if _stored_terminal(work, view, item_id, names) is not None:
        return True
    # Absence is only provable against the whole stored set.
    try:
        _proved(names, view)
    except Unfoldable:
        repaired = _rebuild(work, work.change_head())
        if item_id in repaired["items"] or _stored_terminal(work, repaired, item_id) is not None:
            return True
        try:
            _proved(_names(work), repaired)
        except Unfoldable:
            return any(entry[0] == item_id for _, entry in work.ledger_entries())
    return False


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


def positions(work, after=None):
    """Latest history sequence per item and the fence, from the exact view.

    Both sides of the view carry their sequence in cheap metadata - the open
    entries in the view itself, the terminal ones in their stored names - so
    no terminal record is opened to answer a change cursor. A cursor already
    past the terminal fence reads no terminal name at all: a terminal entry
    is immutable and can no longer be delivered.
    """
    view = _current(work)
    try:
        latest, terminal_seq = _latest_sequences(work, view, after)
    except Unfoldable:
        try:
            view = _rebuild(work, work.change_head())
            latest, terminal_seq = _latest_sequences(work, view, after)
        except Unfoldable:
            entries = _entries(work, {entry[0]: entry for _, entry in work.ledger_entries()})
            return {item_id: entry[_SEQ] for item_id, entry in entries.items()}, 0
    return latest, max(terminal_seq, max(latest.values(), default=0))


def _latest_sequences(work, view, after=None):
    latest = {item_id: entry[_SEQ] for item_id, entry in view["items"].items()}
    if after is None or after < view["terminal_seq"]:
        latest.update({key[0]: key[3] for key in map(_terminal_key, _terminal_names(work, view))})
    return latest, view["terminal_seq"]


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
    if (type(raw["terminal_seq"]) is not int or not 0 <= raw["terminal_seq"] <= raw["position"]):
        raise ValueError("work view terminal position")
    if (not isinstance(raw["terminal_digest"], str) or len(raw["terminal_digest"]) != 64
            or any(char not in "0123456789abcdef" for char in raw["terminal_digest"])):
        raise ValueError("work view terminal digest")
    items = raw["items"]
    if not isinstance(items, dict):
        raise ValueError("work view items")
    for item_id, entry in items.items():
        _checked_entry(item_id, entry)
    if raw["digest"] != digest(canonical({key: raw[key] for key in _KEYS})):
        raise ValueError("work view checksum")
    return raw


def _checked_entry(item_id, entry):
    if (not isinstance(item_id, str) or creation.ITEM_ID.fullmatch(item_id) is None
            or not isinstance(entry, list) or len(entry) != 6
            or not isinstance(entry[_RECORD], str)
            or any(value is not None and not isinstance(value, str)
                   for value in entry[_CREATOR:_REV])
            or type(entry[_REV]) is not int or not 1 <= entry[_REV] <= HISTORY_RETIREMENT_ORDINAL
            or type(entry[_SEQ]) is not int or entry[_SEQ] < 1):
        raise ValueError("work view entry")


def _terminal_name(entry):
    """Stored name of one terminal entry: status, update order, sequence, ID.

    A terminal entry is immutable, so this name is a function of the entry
    alone: every process derives the same name, and the proved name set can
    answer a page's filters and order without opening any record.
    """
    item = json.loads(entry[_RECORD])
    return (f"{item['status']}.{work_rows.timestamp_order(item['updated_at'])}"
            f".{entry[_SEQ]}.{item['id']}.json")


def _terminal_key(name):
    """(item_id, status, updated order, sequence) of one stored name."""
    parts = name[:-5].split(".") if name.endswith(".json") else []
    if (len(parts) != 4 or parts[0] not in lifecycle.TERMINALS
            or not parts[1].isdigit() or str(int(parts[1])) != parts[1]
            or not parts[2].isdigit() or str(int(parts[2])) != parts[2]
            or creation.ITEM_ID.fullmatch(parts[3]) is None):
        raise Unfoldable("terminal view name")
    return parts[3], parts[0], int(parts[1]), int(parts[2])


def _terminal_paths(work, item_id, names=None):
    """Stored files of one item; at most one, found by name only.

    ``names`` is a stored-set listing a caller already holds, so a page or a
    fold lists the directory once instead of once per item.
    """
    if creation.ITEM_ID.fullmatch(item_id) is None:
        return []
    suffix = f".{item_id}.json"
    return [work.root / TERMINAL / name
            for name in (_names(work) if names is None else names) if name.endswith(suffix)]


def _read_terminal(work, name):
    try:
        item_id, _, _, _ = _terminal_key(name)
        raw = read_json(work.root / TERMINAL / name, None, max_bytes=MAX_BYTES)
    except (Unfoldable, OSError, Denied, LimitExceeded):
        return None
    if not isinstance(raw, dict) or set(raw) != {"entry", "digest"}:
        return None
    entry = raw["entry"]
    try:
        _checked_entry(item_id, entry)
        if raw["digest"] != digest(canonical(entry)) or _terminal_name(entry) != name:
            return None
    except (ValueError, KeyError, TypeError):
        return None
    return entry


def _stored_terminal(work, view, item_id, names=None):
    """A terminal entry the stored position already covers."""
    for path in _terminal_paths(work, item_id, names):
        entry = _read_terminal(work, path.name)
        if entry is not None and entry[_SEQ] <= view["position"]:
            return entry
    return None


def _write_terminal(work, entry):
    payload = {"entry": entry, "digest": digest(canonical(entry))}
    try:
        write_json(work.root / TERMINAL / _terminal_name(entry), payload)
    except OSError:
        pass  # Derived state: a failed view write never fails the read


def _names(work):
    try:
        return sorted(path.name for path in (work.root / TERMINAL).iterdir())
    except FileNotFoundError:
        return []


def _names_digest(names):
    return digest(canonical(names))


def _terminal_names(work, view):
    """The stored item set, proved by its digest rather than by a count."""
    names = _names(work)
    _proved(names, view)
    return names


def _proved(names, view):
    if _names_digest(names) != view["terminal_digest"]:
        raise Unfoldable("terminal view set moved")
    for name in names:
        _terminal_key(name)


def _terminal_entries(work, view):
    """Every terminal entry, served only when the stored set proves exact."""
    entries = {}
    for name in _terminal_names(work, view):
        item_id = _terminal_key(name)[0]
        entry = _read_terminal(work, name)
        if entry is None:
            raise Unfoldable("terminal view entry missing")
        if entry[_SEQ] > view["position"] or item_id in view["items"]:
            # A crash may leave an entry the head has not reached, and a
            # reopened item keeps its file until the next advance: the head
            # decides what is current.
            continue
        entries[item_id] = entry
    return entries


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


def _replace_terminal(work, entries):
    directory = work.root / TERMINAL
    try:
        names = [path.name for path in directory.iterdir()]
    except FileNotFoundError:
        names = []
    wanted = {_terminal_name(entry) for entry in entries.values()}
    for name in names:
        if name not in wanted:
            try:
                (directory / name).unlink()
            except OSError:
                pass
    for entry in entries.values():
        _write_terminal(work, entry)


def _rebuild(work, position):
    """The validating replay, stored only when its exact position is known."""
    rows = {entry[0]: entry for _, entry in work.ledger_entries()}
    entries = _entries(work, rows)
    view = {"schema": SCHEMA, "position": position, "head_id": None,
            "terminal_digest": _names_digest([]), "terminal_seq": 0, "items": {}}
    closed = {}
    for item_id, entry in entries.items():
        if json.loads(entry[_RECORD])["status"] in lifecycle.OPEN_STATUS_ORDER:
            view["items"][item_id] = entry
        else:
            closed[item_id] = entry
    _replace_terminal(work, closed)
    # The intended set, not the directory: a failed write leaves a mismatch
    # that the next read detects and answers from the replay.
    view["terminal_digest"] = _names_digest(sorted(_terminal_name(entry) for entry in closed.values()))
    view["terminal_seq"] = max((entry[_SEQ] for entry in closed.values()), default=0)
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
        state = {"terminal": {}, "reopened": set(), "names": None}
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
    if state["terminal"] or state["reopened"]:
        # Derive membership from the proved predecessor and committed changes,
        # never from the files that happen to survive cache writes.
        names = _listed(work, view, state)
        for item_id in state["reopened"]:
            path = work.root / TERMINAL / names.pop(item_id)
            try:
                path.unlink()
            except OSError:
                pass  # A surviving file will mismatch the intended digest.
        for item_id, entry in state["terminal"].items():
            names[item_id] = _terminal_name(entry)
            _write_terminal(work, entry)
            view["terminal_seq"] = max(view["terminal_seq"], entry[_SEQ])
        view["terminal_digest"] = _names_digest(sorted(names.values()))
    if last is not None:
        view["head_id"] = last["id"]
        view["position"] = head


def _place(work, view, state, item_id, entry):
    """Route one folded entry to the side the head will serve it from."""
    if json.loads(entry[_RECORD])["status"] in lifecycle.OPEN_STATUS_ORDER:
        if item_id not in view["items"]:
            if item_id in _listed(work, view, state):
                state["reopened"].add(item_id)
        view["items"][item_id] = entry
        state["terminal"].pop(item_id, None)
    else:
        view["items"].pop(item_id, None)
        state["terminal"][item_id] = entry


def _listed(work, view, state):
    """The stored name set, listed at most once per fold and only if needed."""
    if state["names"] is None:
        state["names"] = {_terminal_key(name)[0]: name for name in _terminal_names(work, view)}
    return state["names"]


def _fold(work, store, view, row, state):
    if "removed" in row or row.get("replaced_by") is not None:
        raise Unfoldable("work history row is no longer live")
    body = store._body(_history_decl(work.queues), row["body"])
    item_id, ordinal = body.get("item"), body.get("ordinal")
    hid = history_id(item_id, ordinal)
    if _pointer(store, hid) != row["seq"]:
        raise Unfoldable("work history pointer does not match its sequence")
    record = _decode_history(_link(store, row, hid, row["seq"]))
    entry = view["items"].get(item_id)
    if entry is None:
        entry = state["terminal"].get(item_id)
        if entry is None and (name := _listed(work, view, state).get(item_id)):
            entry = _stored_terminal(work, view, item_id, [name])
            if entry is None:
                raise Unfoldable("terminal view entry missing")
    if ordinal == 1:
        if entry is not None:
            raise Unfoldable("work history seed repeated")
        created = creation.validate_record(item_id, record)
        item = created["work_item"]
        _place(work, view, state, item_id,
               [canonical(item).decode(), created.get("actor"),
                lifecycle.doing_start(None, item), waits.blocked_since(item),
                item["rev"], row["seq"]])
        return
    if entry is None or ordinal != entry[_REV] + 1:
        raise Unfoldable("work history does not continue the view")
    if ordinal == HISTORY_RETIREMENT_ORDINAL:
        _place(work, view, state, item_id, _retire(work, item_id, row["seq"]))
        return
    current = json.loads(entry[_RECORD])
    expanded = reduce_message(record, lambda: current, item_id, ordinal)
    if expanded is not record and len(canonical(expanded)) > _event_bound(expanded):
        raise Denied("Expanded work-item event exceeds byte bound")
    lifecycle.validate_transition(work, current, expanded, verify_snapshots=False,
                                  allow_missing_proof=True)
    _place(work, view, state, item_id,
           [canonical(expanded).decode(), entry[_CREATOR],
            lifecycle.doing_start(entry[_DOING], expanded),
            waits.blocked_since(expanded), ordinal, row["seq"]])


def _retire(work, item_id, seq):
    # One item's own chain, not the whole ledger: retirement is rare and the
    # exact row must come from the validating replay. The caller holds the
    # shared queue lock, so the locked chain walk runs directly.
    row = work._ledger_row(item_id, work._history_revisions_locked(item_id))
    return [row[11], row[7], row[9], row[10], json.loads(row[11])["rev"], seq]


# -- Receipt-wait discovery index ------------------------------------------------

# Audit repair and out-of-band fixture writes discard the rollback journal too.
DERIVED_FILES = (NAME, RECEIPT_WAIT_NAME, RECEIPT_WAIT_NAME + "-journal")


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
    body = store._body(_history_decl(work.queues), row["body"])
    item_id, ordinal = body.get("item"), body.get("ordinal")
    hid = history_id(item_id, ordinal)
    if _pointer(store, hid) != row["seq"]:
        raise Denied("Broken work-item history pointer")
    body = _link(store, row, hid, row["seq"])
    record = _decode_history(body)
    if ordinal == 1:
        created = creation.validate_record(item_id, record)
        return item_id, ordinal, created["work_item"]
    if ordinal == HISTORY_RETIREMENT_ORDINAL:
        revisions = work._history_revisions_locked(item_id)
        work._current_hold(item_id, history_revisions=revisions, verify_snapshots=False)
        return item_id, ordinal, None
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
    if record is None or record.get("status") not in lifecycle.HOLDING:
        return item_id, None
    wait = record.get("wait")
    if not isinstance(wait, dict) or wait.get("kind") not in RECEIPT_WAIT_KINDS:
        return item_id, None
    holder = record.get("holder")
    if not isinstance(holder, str) or IDENTIFIER.fullmatch(holder) is None:
        raise Denied("Malformed active receipt-wait holder")
    return item_id, {"item": item_id, "kind": wait["kind"], "event": row["id"], "seq": row["seq"],
                     "rev": ordinal, "holder": holder, "wait_digest": digest(canonical(wait))}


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
def _receipt_index(work, limit, *, page=False, pinned=None):
    """Fold one batch and serve under the same stable queue head and transaction."""
    if type(limit) is not int or not 1 <= limit <= MAX_CATCH_UP:
        raise Denied(f"Work receipt-wait catch-up limit must be an integer in [1, {MAX_CATCH_UP}]")
    work.check_source()
    path = work.root / RECEIPT_WAIT_NAME
    with lock(work.root / "locks" / RECEIPT_WAIT_LOCK), _queue_read_stable(work.root):
        store = QueueStore(work.root, work.queues)
        head, head_id = _receipt_history_head(work, store, validate=page)
        if pinned and pinned[:2] != (head, head_id):
            raise Denied("Work receipt-wait cursor head mismatch; reopen without a cursor")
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
                    item_id, candidate = _receipt_wait_row(work, store, row)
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


def receipt_wait_page(work, *, cursor=None, limit=25, advance_limit=CATCH_UP_LIMIT) -> dict:
    """Page current active receipt waits from the exact pinned history head.

    The page is keyset ordered by item ID and bound to ``(head_seq, head_id)``
    in its cursor. It returns no candidates until the index has reached that
    exact pinned head; a cursor from an older or different head fails closed
    and the caller reopens without a cursor. Malformed source or index state,
    pruning, gaps and head mismatches fail closed.
    """
    work_bounds.validate_page_limit(limit)
    pinned = _receipt_cursor(cursor)
    with _receipt_index(work, advance_limit, page=True, pinned=pinned) as (db, store, index, head_id):
        head = index["head_seq"]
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
            item_id, row = _receipt_wait_row(work, store, store._retained_row(HISTORY_QUEUE, seq))
            if (row is None or row != dict(entry) or type(entry["rev"]) is not int
                    or _pointer(store, history_id(item_id, row["rev"] + 1)) is not None):
                raise Denied("Malformed work receipt-wait index binding")
            row_bytes = len(canonical(row))
            if size + row_bytes + 1 > work_bounds.MAX_PAGE_BYTES:
                if not selected:
                    raise LimitExceeded("Work receipt-wait row exceeds page byte bound")
                break
            selected.append(row)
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
