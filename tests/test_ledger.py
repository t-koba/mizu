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


class LedgerPathTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "project"
        self.root.mkdir()
        self.ledger = ledger_module.Ledger(self)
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

    def test_failed_build_rolls_back_and_discards_writer(self):
        self.ledger.rebuild()
        with self.ledger.read(locked=True) as db:
            previous = ledger_module.generation(db)
        with patch.object(self.ledger.source, "ledger_entries", side_effect=ValueError), self.assertRaises(ValueError):
            self.ledger.rebuild()
        with self.assertRaises(sqlite3.ProgrammingError):
            db.execute("SELECT 1")
        with self.ledger.read(locked=True) as reopened:
            self.assertEqual(ledger_module.generation(reopened), previous)
            self.assertEqual(reopened.execute("PRAGMA synchronous").fetchone()[0], 2)

    def test_unavailable_metadata_is_not_a_missing_index(self):
        for create in (False, True):
            with self.subTest(create=create), patch.object(Path, "lstat", side_effect=PermissionError):
                with self.assertRaises(Denied), self.ledger._connect(create=create):
                    pass


