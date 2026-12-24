"""Ledger connection safety and durability."""
import contextlib
import os
import sqlite3
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from mizu import ledger as ledger_module
from mizu.errors import Denied


class _IndexSource:
    def __init__(self, *, yield_first=False, fail_after_first=False):
        self.yield_first = yield_first
        self.fail_after_first = fail_after_first

    def ledger_entries(self, *, recover, skip=frozenset()):
        if self.yield_first:
            yield "record"
            if self.fail_after_first:
                raise ValueError("source replay failed")

    def ledger_item(self, key, hint, *, recover):
        return ()


class _IndexDomain(ledger_module.Domain):
    def __init__(self, name, *, resumable=False, fail_put=False):
        super().__init__(name, 1, f"CREATE TABLE {name}_rows (item TEXT PRIMARY KEY);")
        self.resumable = resumable
        self.fail_put = fail_put

    def done(self, db):
        return {row[0] for row in db.execute(f"SELECT item FROM {self.name}_rows")}

    def put(self, db, entry):
        if self.fail_put:
            raise ValueError("index write failed")
        db.execute(f"INSERT OR REPLACE INTO {self.name}_rows VALUES (?)", (entry,))

    def replace(self, db, key, entries):
        db.execute(f"DELETE FROM {self.name}_rows WHERE item=?", (key,))
        for entry in entries:
            self.put(db, entry)

    def snapshot(self, db):
        if db is None:
            return ()
        return tuple(row[0] for row in db.execute(f"SELECT item FROM {self.name}_rows"))


class LedgerPathTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "project"
        self.root.mkdir()
        self.ledger = ledger_module.Ledger(self.root)
        self.addCleanup(self.ledger.close)
        self.outside = self.root.parent / "outside.sqlite3"
        with contextlib.closing(sqlite3.connect(self.outside)) as db, db:
            db.execute("CREATE TABLE original(value)")

    def assert_link_refused(self):
        before = self.outside.read_bytes()
        for create in (False, True):
            with self.subTest(create=create):
                with self.assertRaises(Denied), self.ledger._connect(create=create) as db:
                    if db is not None:
                        db.execute("CREATE TABLE probe(value)")
                self.assertEqual(self.outside.read_bytes(), before)
        self.assertEqual(sorted(p.name for p in self.outside.parent.iterdir()),
                         ["outside.sqlite3", "project"])

    def test_symlink_refused_without_changing_target(self):
        try:
            self.ledger.path.symlink_to(self.outside)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"Symlinks unavailable: {exc}")
        self.assert_link_refused()

    def test_hardlink_refused_without_changing_target(self):
        try:
            os.link(self.outside, self.ledger.path)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"Hardlinks unavailable: {exc}")
        self.assert_link_refused()

    def test_dangling_symlink_refused(self):
        self.outside.unlink()
        try:
            self.ledger.path.symlink_to(self.outside)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"Symlinks unavailable: {exc}")
        for create in (False, True):
            with self.subTest(create=create), self.assertRaises(Denied):
                with self.ledger._connect(create=create):
                    pass
        self.assertFalse(self.outside.exists())

    def test_nonregular_path_refused_before_sqlite(self):
        self.ledger.path.mkdir()
        for create in (False, True):
            with self.subTest(create=create), patch.object(ledger_module.sqlite3, "connect") as connect:
                with self.assertRaises(Denied), self.ledger._connect(create=create):
                    pass
                connect.assert_not_called()

    def test_connection_is_reused_until_owner_closes_it(self):
        with self.ledger._connect(create=True) as first:
            first.execute("CREATE TABLE sample(value)")
            self.assertEqual(first.execute("PRAGMA synchronous").fetchone()[0], 2)
            self.assertEqual(first.execute("PRAGMA journal_mode").fetchone()[0].lower(), "wal")
        with self.ledger._connect(create=True) as second:
            self.assertIs(first, second)
        with self.ledger._connect(create=False) as reader:
            self.assertIsNot(first, reader)
        self.ledger.close()
        with self.ledger._connect(create=True) as third:
            self.assertIsNot(second, third)

    def test_cached_connection_is_discarded_if_path_becomes_unsafe(self):
        with self.ledger._connect(create=True) as db:
            db.execute("CREATE TABLE sample(value)")
        cached = self.ledger._connection
        unsafe = Mock(st_mode=stat.S_IFLNK | 0o777, st_nlink=1,
                      st_file_attributes=0)
        # Model a replacement that cannot be performed portably while SQLite
        # holds the file open (notably on Windows); the path check itself is
        # still exercised and must discard the stale cached connection.
        with patch.object(Path, "lstat", return_value=unsafe):
            with self.assertRaises(Denied), self.ledger._connect(create=False):
                pass
        self.assertIsNone(self.ledger._connection)
        with self.assertRaises(sqlite3.ProgrammingError):
            cached.execute("SELECT 1")

    def test_failed_resumable_build_discards_transaction_and_durability_state(self):
        for failure in ("source", "put"):
            with self.subTest(failure=failure):
                root = self.root / failure
                root.mkdir()
                ledger = ledger_module.Ledger(root)
                self.addCleanup(ledger.close)
                broken = _IndexDomain("broken", resumable=True,
                                      fail_put=failure == "put")
                source = _IndexSource(yield_first=True, fail_after_first=failure == "source")
                ledger.attach(broken, source)
                with self.assertRaises(ValueError):
                    ledger.rebuild("broken")
                self.assertIsNone(ledger._connection)
                self.assertIsNone(ledger._connection_identity)

                healthy = _IndexDomain("healthy")
                ledger.attach(healthy, _IndexSource())
                with ledger.write("healthy", ("healthy-key",)):
                    db = ledger._connection
                    self.assertEqual(db.execute("PRAGMA synchronous").fetchone()[0], 2)
                    self.assertFalse(db.in_transaction)
                self.assertEqual(ledger._connection.execute(
                    "PRAGMA synchronous").fetchone()[0], 2)

    def test_unavailable_metadata_is_not_a_missing_index(self):
        for create in (False, True):
            with self.subTest(create=create), patch.object(Path, "lstat", side_effect=PermissionError):
                with self.assertRaises(Denied), self.ledger._connect(create=create):
                    pass


