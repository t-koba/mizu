"""Transactional check-job index. Job and wait files are authoritative.

Under the check-job lock, commit an intent before changing a file. Replay
that key and clear the intent in one transaction afterwards. A crash leaves
the intent for the next locked use; unlocked readers repair private copies.
A rebuild replaces all derived rows and the completion cursor generation in
one transaction. Only writers reuse connections, and never after failure.
"""
from __future__ import annotations

import contextlib
import secrets
import sqlite3
import stat
import threading

from . import check_job_index as index
from .errors import Denied
from .fs import lock_timeout

NAME = "ledger.sqlite3"


def generation(db):
    """Completion positions are meaningful only within one complete build."""
    try:
        row = db.execute("SELECT value FROM meta WHERE key='generation'").fetchone()
    except sqlite3.DatabaseError as exc:
        raise Denied("Ledger index unreadable") from exc
    if not row or not isinstance(row[0], str) or not row[0]:
        raise Denied("Ledger index unreadable")
    return row[0]


class Ledger:
    def __init__(self, project):
        self.path = project.root / NAME
        self.source = index.CheckJobSource(project)
        self._connection_lock = threading.RLock()
        self._connection = None
        self._connection_identity = None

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
    def _usable(db):
        try:
            meta = dict(db.execute("SELECT key, value FROM meta"))
        except sqlite3.OperationalError:
            return False
        return (meta.get("schema") == index.SCHEMA
                and isinstance(meta.get("generation"), str) and bool(meta["generation"]))

    def _build(self, db, *, advisory):
        db.execute("BEGIN IMMEDIATE")
        # This database contains only derived tables. Reconstruct the whole
        # schema from source, including any files left by interrupted writes.
        tables = db.execute("SELECT name FROM sqlite_master WHERE type='table' "
                            "AND name NOT GLOB 'sqlite_*'").fetchall()
        for (name,) in tables:
            db.execute('DROP TABLE "' + name.replace('"', '""') + '"')
        db.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value)")
        db.execute("CREATE TABLE intents(key TEXT PRIMARY KEY)")
        for statement in filter(str.strip, index.TABLES.split(";")):
            db.execute(statement)
        for entry in self.source.ledger_entries(advisory=advisory):
            index.put(db, entry)
        index.finish(db)
        db.execute("INSERT INTO meta VALUES ('schema', ?), ('generation', ?)",
                   (index.SCHEMA, secrets.token_hex(16)))
        db.execute("COMMIT")

    def _repair(self, db, *, advisory):
        for (key,) in db.execute("SELECT key FROM intents").fetchall():
            db.execute("BEGIN IMMEDIATE")
            index.replace(db, key, self.source.ledger_item(key, advisory=advisory))
            db.execute("DELETE FROM intents WHERE key=?", (key,))
            db.execute("COMMIT")

    def _prepare(self, db):
        if self._usable(db):
            self._repair(db, advisory=False)
        else:
            self._build(db, advisory=False)

    def rebuild(self):
        """Caller holds the check-job lock."""
        with self._connect(create=True) as db:
            self._build(db, advisory=False)

    def snapshot(self):
        """Raw index state for audit, without private repair."""
        with self._connect(create=False) as db:
            if db is None:
                return None
            db.execute("BEGIN")
            if not self._usable(db):
                return "outdated", {}
            pending = db.execute("SELECT 1 FROM intents LIMIT 1").fetchone()
            return ("interrupted" if pending else "complete"), index.snapshot(db)

    @contextlib.contextmanager
    def read(self, *, locked: bool):
        """Only readers holding the check-job lock persist builds and repairs."""
        with self._connect(create=locked) as db:
            if locked:
                self._prepare(db)
                db.execute("BEGIN")
                try:
                    yield db
                finally:
                    db.execute("COMMIT")
                return
            if db is not None:
                db.execute("BEGIN")
            usable = db is not None and self._usable(db)
            if usable and not db.execute("SELECT 1 FROM intents LIMIT 1").fetchone():
                yield db
                return
            with contextlib.closing(sqlite3.connect(":memory:", isolation_level=None)) as memory:
                if usable:
                    db.backup(memory)
                if db is not None:
                    db.execute("COMMIT")
                if usable:
                    self._repair(memory, advisory=True)
                else:
                    self._build(memory, advisory=True)
                yield memory

    @contextlib.contextmanager
    def write(self, key: str):
        """Bracket one job or wait file commit under the check-job lock."""
        with self._connect(create=True) as db:
            self._prepare(db)
            # Autocommit with synchronous=FULL before yielding to the writer.
            db.execute("INSERT INTO intents VALUES (?)", (key,))
            try:
                yield
            finally:
                self._repair(db, advisory=False)
