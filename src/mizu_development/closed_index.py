"""Counted, checksum-linked ranges for the closed side of the work view.

SQLite provides atomic replacement and point reads. A plain SQL range count
would still scan every match and silently accept missing rows. Instead each
branch commits to its children's bounds, counts and content digests. A read
opens only boundary paths and the keys it returns. Record bodies are separate
so a count or change poll never needs them.
"""
from __future__ import annotations

import json
import sqlite3
import stat
from contextlib import closing, contextmanager, nullcontext

from mizu.errors import Busy
from mizu.fs import canonical, digest, lock, shared_lock
from .work_rows import timestamp_order

NAME = 'work-closed.sqlite3'
LOCK = 'work-closed.lock'
FILES = (NAME, NAME + '-journal', NAME + '-wal', NAME + '-shm')
EMPTY = digest(canonical([]))
# Layout of this disposable index, not a query or history limit.
_WIDTH = 64
MAX_BYTES = 64 * 1024 * 1024  # Derived view read ceiling; overflow costs a replay.
_TABLE = 'CREATE TABLE blocks (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID'


class Unfoldable(Exception):
    """The derived state cannot answer or advance exactly."""


class _Damaged(Unfoldable):
    """Only a schema mismatch or confirmed SQLite corruption permits removal."""


@contextmanager
def _guard(path, *, exclusive=False):
    # SQLite locks its database inode, not the name that repair may replace.
    # Cover the entire connection lifetime, including journal recovery/close.
    acquire = lock if exclusive else shared_lock
    try:
        with acquire(path.parent / 'locks' / LOCK, blocking=False):
            for name in FILES:
                try:
                    info = path.with_name(name).lstat()
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise Unfoldable('unsafe closed index')
            yield
    except (Busy, OSError) as exc:
        raise Unfoldable('closed index unavailable') from exc


def rebuild(path, entries):
    """Retry only a damaged cache, after closing it under exclusive ownership."""
    def populate():
        with _transaction(path, EMPTY, reset=True) as index:
            index.replace(entries)
            return index.root

    with _guard(path, exclusive=True):
        try:
            return populate()
        except _Damaged:
            for name in FILES:
                path.with_name(name).unlink(missing_ok=True)
        return populate()


@contextmanager
def archive(path, root=EMPTY, *, write=False):
    if root is None:
        raise Unfoldable('closed index not stored')
    if path is not None and root == EMPTY and not write:
        yield Index(None, EMPTY)
        return
    with _guard(path) if path is not None else nullcontext():
        with _transaction(path, root, write=write, reset=path is None) as index:
            yield index


@contextmanager
def _transaction(path, root, *, write=False, reset=False):
    try:
        target = ':memory:' if path is None else path.absolute().as_uri() + (
            '?mode=rwc' if write or reset else '?mode=ro')
        with closing(sqlite3.connect(target, uri=True, timeout=0)) as db, db:
            db.execute('PRAGMA trusted_schema=OFF')
            db.execute('BEGIN EXCLUSIVE' if reset else 'BEGIN IMMEDIATE' if write else 'BEGIN')
            schema = db.execute('SELECT substr(sql,1,?) FROM sqlite_schema LIMIT 2',
                                (len(_TABLE) + 1,)).fetchall()
            if not schema and (reset or root == EMPTY and write):
                db.execute(_TABLE)
            elif schema != [(_TABLE,)]:
                raise _Damaged('closed index schema')
            if reset:
                db.execute('DELETE FROM blocks')
            elif db.execute("SELECT body FROM blocks WHERE id='root' AND length(body)=64").fetchone() != (root.encode(),):
                if root != EMPTY or db.execute('SELECT 1 FROM blocks LIMIT 1').fetchone():
                    raise Unfoldable('closed index moved')
            index = Index(db, root)
            yield index
            if reset or write:
                db.execute("INSERT OR REPLACE INTO blocks VALUES ('root', ?)", (index.root.encode(),))
    except sqlite3.Error as exc:
        primary = getattr(exc, 'sqlite_errorcode', 0) & 0xff
        if primary in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):
            raise _Damaged('corrupt closed index') from exc
        raise Unfoldable('closed index unavailable') from exc


def _keys(item_id, entry, checksum):
    item = json.loads(entry[0])
    order = [item['status'], -timestamp_order(item['updated_at']), item_id, checksum]
    yield (0, item_id, checksum)
    yield (1, entry[-1], item_id)
    yield (2, '', *order)
    if item.get('origin'):
        yield (2, item['origin'], *order)


class Index:
    def __init__(self, db, root):
        self.db = db
        self.root = root

    def record(self, key):
        return json.loads(self._read(*key[-2:])[0])

    def _read(self, identity, checksum):
        row = self.db.execute('SELECT body FROM blocks WHERE id=? AND length(body)<=?',
                              (identity, MAX_BYTES)).fetchone()
        if not row or not isinstance(row[0], bytes) or digest(row[0]) != checksum:
            raise Unfoldable('missing or corrupt closed block')
        return json.loads(row[0])

    def entry(self, item_id):
        _, keys = self.page([0, item_id], [0, item_id, '~'], 1)
        return self._read(item_id, keys[0][-1]) if keys else None

    def entries(self):
        return {item: self._read(item, checksum) for _, item, checksum in self.page([0], [1])[1]}

    def page(self, lower, upper, limit=None):
        """Count [lower, upper) exactly and return its first limit keys."""
        found = []

        def full():
            return limit is not None and len(found) >= limit

        def visit(checksum):
            leaf, rows = self._read(checksum, checksum)
            total = 0
            if leaf:
                for key in rows:
                    if lower <= key < upper:
                        total += 1
                        if not full():
                            found.append(key)
                return total
            for first, last, count, child in rows:
                if last < lower or first >= upper:
                    continue
                if full() and lower <= first and last < upper:
                    total += count
                else:
                    total += visit(child)
            return total

        return (0 if self.root == EMPTY or lower >= upper else visit(self.root)), found

    def replace(self, changes):
        """Replace changed IDs only. Retire every superseded block in this transaction."""
        edits = {}
        for item_id, entry in changes.items():
            old = self.entry(item_id)
            if old is not None:
                edits.update(dict.fromkeys(_keys(item_id, old, digest(canonical(old))), False))
                self.db.execute('DELETE FROM blocks WHERE id=?', (item_id,))
            if entry is not None:
                body = canonical(entry)
                self.db.execute('INSERT INTO blocks VALUES (?, ?)', (item_id, body))
                edits.update(dict.fromkeys(_keys(item_id, entry, digest(body)), True))
        roots = self._edit(self.root, sorted(edits.items()))
        while len(roots) > 1:
            roots = self._pack(False, roots)
        self.root = roots[0][-1] if roots else EMPTY

    def _edit(self, checksum, edits):
        # Partition sorted changes at existing child maxima. Untouched links
        # survive as-is; empty nodes disappear and unary branches collapse.
        if checksum == EMPTY:
            return self._pack(True, [list(key) for key, insert in edits if insert])
        leaf, rows = self._read(checksum, checksum)
        self.db.execute('DELETE FROM blocks WHERE id=?', (checksum,))
        if leaf:
            keys = set(map(tuple, rows))
            for key, insert in edits:
                if insert:
                    keys.add(key)
                elif key in keys:
                    keys.remove(key)
                else:
                    raise Unfoldable('missing closed key')
            return self._pack(True, list(map(list, sorted(keys))))
        children = []
        start = 0
        for i, link in enumerate(rows):
            stop = start
            while stop < len(edits) and (i == len(rows) - 1 or list(edits[stop][0]) <= link[1]):
                stop += 1
            if start == stop:
                children.append(link)
            else:
                children.extend(self._edit(link[-1], edits[start:stop]))
            start = stop
        return children if len(children) < 2 else self._pack(False, children)

    def _pack(self, leaf, rows):
        links = []
        blocks = (len(rows) + _WIDTH - 1) // _WIDTH
        for i in range(blocks):
            group = rows[i * len(rows) // blocks:(i + 1) * len(rows) // blocks]
            body = canonical([leaf, group])
            checksum = digest(body)
            self.db.execute('INSERT INTO blocks VALUES (?, ?)', (checksum, body))
            if leaf:
                links.append([group[0], group[-1], len(group), checksum])
            else:
                links.append([group[0][0], group[-1][1], sum(row[2] for row in group), checksum])
        return links
