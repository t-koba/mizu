"""Transactional current-state index of one project's records.

Queue messages and record files stay the durable,
append-only history; this SQLite database (``ledger.sqlite3`` in the project
root, WAL journal) is derived from them and is the only source of
current-state reads. It is split into *domains* (work items, check jobs),
each with its own tables,
schema identity and build state. Every write runs inside :meth:`Ledger.write`
while the caller holds the project record lock:

1. an intent row naming each affected key is committed (``synchronous=FULL``,
   so it is durable before the file exists);
2. the caller commits its record file(s);
3. each named key is replayed once from its files with full validation and its
   rows, together with the intent's removal, are committed in one transaction.

Invariant: a key without an intent row has index rows equal to the replay of
its committed files. A crash between steps leaves the intent; the next locked
use replays exactly those keys, and a reader that sees one replays it into a
private in-memory copy. A missing database, an older schema or an interrupted
build is (re)built from the files by the next process holding the record
lock; readers meanwhile build a private in-memory index. One durable writer
connection stays open for the Ledger owner's lifetime, so WAL writes can group
across operations; intent commits remain FULL and durable. A writer operation
that exits with an exception discards its connection, so an open transaction
or changed synchronous mode cannot leak into a later operation. Readers keep
their independent short-lived connections. Call ``close`` when the owner ends.

A domain supplies its tables and row operations (:class:`Domain`); its source
replays files into entries (``ledger_entries`` for the whole domain,
``ledger_item`` for one key) and validates every chain it reads.
"""
from __future__ import annotations

import contextlib
import re
import secrets
import sqlite3
import stat
import threading
from pathlib import Path

from .errors import Denied
from .fs import lock_timeout

NAME = "ledger.sqlite3"
_BASE = """
CREATE TABLE meta(key TEXT PRIMARY KEY, value);
CREATE TABLE intents(domain TEXT NOT NULL, key TEXT NOT NULL, hint TEXT, PRIMARY KEY(domain, key));
"""


class Domain:
    """Tables and row operations of one index domain.

    ``schema`` is bumped when the derived rows change shape; the next locked
    use rebuilds them. ``resumable`` domains commit entry by entry and resume
    an interrupted build, skipping the keys ``done`` returns; others build in
    one transaction.
    """
    resumable = False

    def __init__(self, name: str, schema: int, tables: str):
        self.name, self.schema, self.tables = name, schema, tables
        self.table_names = re.findall(r"CREATE TABLE (\w+)", tables)

    def schema_for(self, source):
        """Bind the derived index to any source-specific replay requirements."""
        return self.schema

    def check_source(self, source) -> None:
        """Check source compatibility even on clean index hits."""

    def done(self, db) -> set:
        return set()

    def put(self, db, entry) -> None:
        raise NotImplementedError

    def replace(self, db, key: str, entries) -> None:
        raise NotImplementedError

    def finish(self, db) -> None:
        """Called inside the transaction that completes a build."""

    def snapshot(self, db):
        raise NotImplementedError


class Ledger:
    """Index owner of one project root; domains attach their sources."""

    def __init__(self, root: Path):
        self.path = Path(root) / NAME
        self.domains: dict[str, tuple[Domain, object]] = {}
        self._connection_lock = threading.RLock()
        self._connection = None
        self._connection_identity = None

    def attach(self, domain: Domain, source) -> None:
        self.domains[domain.name] = (domain, source)

    def _discard_connection(self, expected=None) -> None:
        db = self._connection
        if expected is not None and db is not expected:
            return
        self._connection = None
        self._connection_identity = None
        if db is not None:
            with contextlib.suppress(sqlite3.Error):
                db.close()

    def close(self) -> None:
        """Release the process-local handle when its Ledger owner ends."""
        with self._connection_lock:
            self._discard_connection()

    def __del__(self):
        db = getattr(self, "_connection", None)
        if db is not None:
            try:
                db.close()
            except Exception:
                pass

    def _path_info(self, *, discard=True):
        try:
            info = self.path.lstat()
        except FileNotFoundError:
            return None
        except OSError as exc:
            if discard:
                self._discard_connection()
            raise Denied("Ledger index path unavailable") from exc
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or getattr(info, "st_file_attributes", 0) & 0x400):
            if discard:
                self._discard_connection()
            raise Denied("Ledger index must be a regular, non-linked file")
        return info

    @contextlib.contextmanager
    def _connect(self, *, create: bool):
        if not create:
            # Readers keep their current independent connection lifetime; only
            # the durable writer handle stays open between operations.
            try:
                info = self._path_info(discard=False)
            except Denied:
                with self._connection_lock:
                    self._discard_connection()
                raise
            if info is None:
                with self._connection_lock:
                    self._discard_connection()
                yield None
                return
            try:
                db = sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True,
                                     timeout=lock_timeout(), isolation_level=None)
            except sqlite3.Error:
                yield None
                return
            try:
                db.execute("PRAGMA synchronous=FULL")
                yield db
            finally:
                db.close()
            return

        with self._connection_lock:
            info = self._path_info()
            identity = (info.st_dev, info.st_ino) if info is not None else None
            db = self._connection
            if db is not None and identity == self._connection_identity:
                try:
                    yield db
                except BaseException:
                    self._discard_connection(db)
                    raise
                return
            self._discard_connection()
            try:
                db = sqlite3.connect(self.path.as_uri() + "?mode=rwc", uri=True,
                                     timeout=lock_timeout(), isolation_level=None,
                                     check_same_thread=False)
            except sqlite3.Error:
                raise
            try:
                # FULL: an intent must be durable before the record file it announces.
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA journal_mode=WAL")
                info = self._path_info()
                if info is None:
                    raise Denied("Ledger index path unavailable")
                self._connection = db
                self._connection_identity = (info.st_dev, info.st_ino)
            except Exception:
                with contextlib.suppress(sqlite3.Error):
                    db.close()
                raise
            try:
                yield db
            except BaseException:
                self._discard_connection(db)
                raise

    @staticmethod
    def _state(db, domain: Domain):
        """Return (schema, complete) of one domain, or None when absent."""
        try:
            values = dict(db.execute("SELECT key, value FROM meta").fetchall())
        except sqlite3.OperationalError:
            return None
        schema = values.get(f"{domain.name}.schema")
        return None if schema is None else (schema, values.get(f"{domain.name}.complete"))

    @staticmethod
    def _generation(db, name: str):
        """Domain generation token, or None when meta is unavailable."""
        try:
            row = db.execute("SELECT value FROM meta WHERE key=?", (f"{name}.generation",)).fetchone()
        except sqlite3.OperationalError:
            return None
        return row[0] if row else None

    def _usable(self, db, domain: Domain) -> bool:
        return (self._state(db, domain) == (domain.schema_for(self.domains[domain.name][1]), 1)
                and self._generation(db, domain.name) is not None)

    def _pending(self, db, names):
        marks = ", ".join("?" * len(names))
        return db.execute(f"SELECT domain, key, hint FROM intents WHERE domain IN ({marks})",
                          tuple(names)).fetchall()

    def _replay(self, db, domain, source, key, hint, *, recover):
        """Replace one key's derived rows by a replay of its files."""
        domain.replace(db, key, source.ledger_item(key, hint, recover=recover))
        db.execute("DELETE FROM intents WHERE domain=? AND key=?", (domain.name, key))

    def _repair(self, db, names, *, recover):
        for name, key, hint in self._pending(db, names):
            domain, source = self.domains[name]
            db.execute("BEGIN IMMEDIATE")
            try:
                self._replay(db, domain, source, key, hint, recover=recover)
            except BaseException:
                db.execute("ROLLBACK")
                raise
            db.execute("COMMIT")

    def _build(self, db, name, *, recover):
        """Create or resume one domain's index; restartable when resumable."""
        domain, source = self.domains[name]
        state = self._state(db, domain)
        generation = self._generation(db, name)
        schema = domain.schema_for(source)
        if state == (schema, 1) and generation is not None:
            return
        db.execute("BEGIN IMMEDIATE")
        if "domain" not in [row[1] for row in db.execute("PRAGMA table_info(intents)")] and \
                db.execute("SELECT 1 FROM sqlite_master WHERE name='intents'").fetchone():
            # A single-domain index of an older release: discard it whole.
            for (table,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall():
                db.execute(f'DROP TABLE "{table}"')
            state = None
        if self._state(db, domain) is None and not db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='meta'").fetchone():
            for statement in filter(str.strip, _BASE.split(";")):
                db.execute(statement)
        if state is None or state[0] != schema:
            for table in domain.table_names:
                db.execute(f'DROP TABLE IF EXISTS "{table}"')
            for statement in filter(str.strip, domain.tables.split(";")):
                db.execute(statement)
            db.execute("DELETE FROM intents WHERE domain=?", (name,))
            # The generation changes in the same transaction as the tables: a
            # position captured against the old rows cannot resume here.
            db.execute("INSERT OR REPLACE INTO meta VALUES (?, ?), (?, 0), (?, ?)",
                       (f"{name}.schema", schema, f"{name}.complete",
                        f"{name}.generation", secrets.token_hex(16)))
        elif generation is None:
            # An already complete index from before generations still gets a
            # durable token, so every reader can bind a position to one.
            db.execute("INSERT OR REPLACE INTO meta VALUES (?, ?)",
                       (f"{name}.generation", secrets.token_hex(16)))
        if domain.resumable:
            db.execute("COMMIT")
            skip = domain.done(db)
            db.execute("PRAGMA synchronous=NORMAL")  # The final FULL commit flushes these.
            for entry in source.ledger_entries(recover=recover, skip=skip):
                db.execute("BEGIN IMMEDIATE")
                domain.put(db, entry)
                db.execute("COMMIT")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
        else:
            try:
                for entry in source.ledger_entries(recover=recover, skip=frozenset()):
                    domain.put(db, entry)
            except BaseException:
                db.execute("ROLLBACK")
                raise
        domain.finish(db)
        db.execute("UPDATE meta SET value=1 WHERE key=?", (f"{name}.complete",))
        db.execute("COMMIT")

    def _prepare(self, db, names):
        """Caller holds the record lock: build, then repair interrupted writes."""
        for name in names:
            self._build(db, name, recover=True)
        self._repair(db, names, recover=True)

    def rebuild(self, name: str) -> None:
        """Discard and rebuild one domain; caller holds the record lock."""
        domain, source = self.domains[name]
        domain.check_source(source)
        with self._connect(create=True) as db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='meta'").fetchone():
                db.execute("DELETE FROM meta WHERE key=?", (f"{name}.schema",))
            db.execute("COMMIT")
            self._prepare(db, [name])

    def snapshot(self, name: str):
        """Raw index contents for an audit: None, or (state label, contents)."""
        domain, source = self.domains[name]
        with self._connect(create=False) as db:
            if db is None:
                return None
            state = self._state(db, domain)
            if state is None or state[0] != domain.schema_for(source):
                return "outdated", domain.snapshot(None)
            contents = domain.snapshot(db)
            pending = self._pending(db, [name])
            label = "partial" if state[1] != 1 else "interrupted" if pending else "complete"
            return label, contents

    @contextlib.contextmanager
    def read(self, *names: str, locked: bool, durable: bool = False):
        """Yield a connection inside one read transaction of valid domains.

        ``locked`` callers hold the record lock and persist any build or
        repair. Others never write the index: a missing, older or partial one
        is built in memory from the files, and pending intents are replayed
        into an in-memory copy, so no read returns an uncommitted state.
        ``durable`` readers instead refuse these fallbacks: resumable change
        cursors must refer to persistent positions, never a private repair.
        """
        domains = [self.domains[name][0] for name in names]
        for domain in domains:
            domain.check_source(self.domains[domain.name][1])
        with self._connect(create=locked) as db:
            if locked:
                self._prepare(db, names)
                db.execute("BEGIN")
                try:
                    yield db
                finally:
                    db.execute("COMMIT")
                return
            usable = ()
            if db is not None:
                db.execute("BEGIN")
                try:
                    usable = [d.name for d in domains if self._usable(db, d)]
                    if len(usable) == len(names):
                        marks = ", ".join("?" * len(names))
                        pending = db.execute(
                            f"SELECT 1 FROM intents WHERE domain IN ({marks}) LIMIT 1", names).fetchone()
                        if not pending:
                            yield db
                            return
                finally:
                    db.execute("COMMIT")
            if durable:
                raise Denied("Work-item change index unavailable or awaiting repair; "
                             "retry after locked recovery or run work-items --audit --repair")
            with contextlib.closing(sqlite3.connect(":memory:", isolation_level=None)) as memory:
                if db is not None:
                    db.backup(memory)
                for name in names:
                    # A writer may have committed a different generation before backup.
                    if not self._usable(memory, self.domains[name][0]):
                        self._build(memory, name, recover=False)
                self._repair(memory, names, recover=False)
                memory.execute("BEGIN")
                try:
                    yield memory
                finally:
                    memory.execute("COMMIT")

    @contextlib.contextmanager
    def write(self, name: str, keys, *, hint=None):
        """Bracket the caller's record-file commit for ``keys`` of one domain.

        The caller holds the record lock. On exit, normal or not, the named
        keys are replayed from their files; a replay failure leaves the
        intents for the next locked use and propagates.
        """
        keys = list(dict.fromkeys(keys))
        if not keys:
            yield
            return
        domain, source = self.domains[name]
        domain.check_source(source)
        with self._connect(create=True) as db:
            self._prepare(db, [name])
            db.execute("BEGIN IMMEDIATE")
            db.executemany("INSERT OR REPLACE INTO intents(domain, key, hint) VALUES (?, ?, ?)",
                           [(name, key, hint) for key in keys])
            db.execute("COMMIT")
            try:
                yield
            finally:
                self._repair(db, [name], recover=True)


def generation(db, name: str) -> str:
    """One domain's generation token, or '' when the meta row is absent."""
    try:
        value = Ledger._generation(db, name)
    except sqlite3.DatabaseError as exc:
        raise Denied("Ledger index unreadable") from exc
    if value is None:
        return ''
    if not isinstance(value, str):
        raise Denied("Ledger index unreadable")
    return value


def rows(db, sql, params=()):
    """Run one bounded index query; malformed state surfaces as Denied."""
    try:
        return db.execute(sql, params).fetchall()
    except sqlite3.DatabaseError as exc:
        raise Denied("Ledger index unreadable") from exc
