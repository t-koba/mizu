"""Local acquisition and ownership do not depend on kernel thread exclusion."""
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from support import ROOT  # noqa: F401 (ensures src on sys.path)
from mizu import fs, sandbox
from mizu.errors import Busy
from mizu.fs import lock


class LocalLockTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="mizu-local-lock-")
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "guard.lock"

    def test_pending_kernel_acquire_is_not_cleanup_ownership(self):
        entered = threading.Event()
        proceed = threading.Event()
        outcome = []

        def slow_lock_fd(*args, **kwargs):
            entered.set()
            if not proceed.wait(timeout=10):
                raise TimeoutError("kernel acquisition was not released")

        def acquire():
            try:
                with lock(self.path):
                    outcome.append(fs.held(self.path))
            except BaseException as exc:
                outcome.append(exc)

        with patch("mizu.fs._platform.lock_fd", side_effect=slow_lock_fd), \
             patch("mizu.fs._platform.unlock_fd"), \
             patch("mizu.sandbox._remove_containers") as remove:
            other = threading.Thread(target=acquire)
            other.start()
            try:
                self.assertTrue(entered.wait(timeout=10))
                self.assertFalse(fs.held(self.path))
                self.assertEqual(
                    sandbox.cleanup(None, Path(self.temp.name), owner=True,
                                    exclusion=self.path),
                    {"removed": 0, "skipped": "role-active"})
                remove.assert_not_called()
            finally:
                proceed.set()
                other.join(timeout=10)
            self.assertFalse(other.is_alive())
        self.assertEqual(outcome, [True])
        self.assertFalse(fs.held(self.path))

    def test_held_tracks_successful_body_and_release(self):
        with patch("mizu.fs._platform.lock_fd"), \
             patch("mizu.fs._platform.unlock_fd"):
            for error in (None, Busy("body busy"), RuntimeError("body failed")):
                with self.subTest(error=error):
                    self.assertFalse(fs.held(self.path))
                    def body():
                        with lock(self.path):
                            self.assertTrue(fs.held(self.path))
                            if error is not None:
                                raise error
                    if error is None:
                        body()
                    else:
                        with self.assertRaises(type(error)):
                            body()
                    self.assertFalse(fs.held(self.path))

    def test_failed_kernel_acquire_is_not_held(self):
        with patch("mizu.fs._platform.unlock_fd"):
            for error, expected in ((BlockingIOError(), Busy), (OSError(), OSError)):
                with self.subTest(error=error), \
                     patch("mizu.fs._platform.lock_fd", side_effect=error):
                    with self.assertRaises(expected):
                        with lock(self.path):
                            self.fail("failed kernel acquisition entered body")
                    self.assertFalse(fs.held(self.path))
            # A failed acquisition must also release the local guard.
            with patch("mizu.fs._platform.lock_fd"):
                with lock(self.path, blocking=False):
                    self.assertTrue(fs.held(self.path))
            self.assertFalse(fs.held(self.path))

    def test_successful_owner_cleanup_removes_containers(self):
        root = Path(self.temp.name)
        with patch("mizu.fs._platform.lock_fd") as acquire, \
             patch("mizu.fs._platform.unlock_fd"), \
             patch("mizu.sandbox._remove_containers",
                   return_value={"removed": 1}) as remove:
            with lock(self.path):
                self.assertEqual(
                    sandbox.cleanup(None, root, owner=True, exclusion=self.path),
                    {"removed": 1})
                remove.assert_called_once_with(None, root, None)
                acquire.assert_called_once()

    def test_second_nonblocking_acquire_refused_when_os_lock_is_per_process(self):
        # Simulate an OS primitive that never contends within one process.
        with patch("mizu.fs._platform.lock_fd", return_value=True), \
             patch("mizu.fs._platform.unlock_fd", return_value=None):
            with lock(self.path):
                with self.assertRaises(Busy):
                    with lock(self.path, blocking=False):
                        pass
                with fs.reuse_owned_locks([self.path]):
                    with lock(self.path, blocking=False):
                        pass
                    with self.assertRaises(Busy), fs.shared_lock(self.path, blocking=False):
                        self.fail("shared acquire bypassed exclusive exclusion")
                self.assertTrue(fs.held(self.path))
                with self.assertRaises(Busy), lock(self.path, blocking=False):
                    self.fail("Lock reuse escaped its scope")
            with lock(self.path, blocking=False):
                pass

    def test_thread_readers_overlap_and_last_release_ends_ownership(self):
        from concurrent.futures import ThreadPoolExecutor

        entered, release = threading.Event(), threading.Event()

        def peer():
            with fs.shared_lock(self.path, blocking=False, create=False):
                entered.set()
                return release.wait(timeout=10)

        with patch.object(fs._platform, "lock_fd"), patch.object(fs._platform, "unlock_fd"), \
                ThreadPoolExecutor(max_workers=1) as pool:
            try:
                with fs.shared_lock(self.path):
                    other = pool.submit(peer)
                    self.assertTrue(entered.wait(timeout=10))
                    with fs.reuse_owned_locks([self.path]), self.assertRaises(Busy):
                        with fs.lock(self.path, blocking=False):
                            self.fail("reader was reused as writer")
                self.assertTrue(fs.held(self.path, exclusive=False))
                self.assertFalse(fs.held(self.path))
                with self.assertRaises(Busy), fs.lock(self.path, blocking=False):
                    self.fail("writer entered before the last reader released")
            finally:
                release.set()
            self.assertTrue(other.result(timeout=10))
            self.assertFalse(fs.held(self.path, exclusive=False))
            with fs.lock(self.path, blocking=False, create=False):
                self.assertTrue(fs.held(self.path))

    def test_waiting_writer_blocks_new_readers_and_proceeds(self):
        writer_entered = threading.Event()
        release_writer = threading.Event()
        outcome = []

        def writer():
            try:
                with fs.lock(self.path):
                    writer_entered.set()
                    if not release_writer.wait(timeout=10):
                        raise TimeoutError("writer was not released")
            except BaseException as exc:
                outcome.append(exc)

        with patch.object(fs._platform, "lock_fd"), \
                patch.object(fs._platform, "unlock_fd"):
            with fs.shared_lock(self.path):
                other = threading.Thread(target=writer)
                other.start()
                key = fs._local_key(self.path)
                with fs._LOCAL_GUARD:
                    local = fs._LOCAL_LOCKS[key]
                    self.assertTrue(local.changed.wait_for(
                        lambda: local.waiting_writers == 1, timeout=10))
                with self.assertRaises(Busy), fs.shared_lock(self.path, blocking=False):
                    self.fail("new reader barged ahead of a queued writer")
            try:
                self.assertTrue(writer_entered.wait(timeout=10))
                self.assertEqual(outcome, [])
            finally:
                release_writer.set()
                other.join(timeout=10)
            self.assertFalse(other.is_alive())
            self.assertEqual(outcome, [])
            with fs.shared_lock(self.path, blocking=False):
                pass

    def test_failed_shared_acquire_does_not_drop_another_reader(self):
        with fs.shared_lock(self.path):
            with patch.object(fs._platform, "lock_fd", side_effect=BlockingIOError()), \
                    patch.object(fs._platform, "unlock_fd") as unlock:
                with self.assertRaises(Busy), fs.shared_lock(self.path, blocking=False):
                    self.fail("failed kernel acquisition entered body")
                unlock.assert_not_called()
            self.assertTrue(fs.held(self.path, exclusive=False))
        self.assertFalse(fs.held(self.path, exclusive=False))

    def test_shared_no_create_does_not_make_missing_parents_or_lock(self):
        path = self.path / "nested.lock"
        with self.assertRaises(FileNotFoundError), fs.shared_lock(path, create=False):
            self.fail("missing lock entered body")
        self.assertFalse(path.parent.exists())
        with fs.shared_lock(path):
            self.assertTrue(fs.held(path, exclusive=False))

    def test_peer_sees_busy_while_held_then_acquires_after_release(self):
        entered = threading.Event()
        proceed = threading.Event()
        outcome: list[str] = []

        def peer():
            entered.set()
            proceed.wait(timeout=10)
            try:
                with lock(self.path, blocking=False):
                    outcome.append("unexpected")
            except Busy:
                outcome.append("busy")
            proceed.clear()

        with lock(self.path):
            other = threading.Thread(target=peer)
            other.start()
            self.assertTrue(entered.wait(timeout=10))
            proceed.set()
            other.join(timeout=10)
            self.assertEqual(outcome, ["busy"])
        with lock(self.path, blocking=False):
            pass
        other.join(timeout=10)
        self.assertFalse(other.is_alive())


    def test_concurrent_budget_admission_serialized_when_os_lock_is_per_process(self):
        # Budget admission holds budget.lock across read-modify-write; with a
        # per-process OS primitive threads would race without
        # the in-process guard and exceed the limit.
        import concurrent.futures
        from mizu.budget import Budget
        from mizu.errors import LimitExceeded

        root = Path(self.temp.name) / "budget"
        root.mkdir()

        def attempt(i):
            try:
                Budget(root, 12).take(str(i))
                return 1
            except LimitExceeded:
                return 0

        with patch("mizu.fs._platform.lock_fd", return_value=True), \
             patch("mizu.fs._platform.unlock_fd", return_value=None):
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                self.assertEqual(sum(pool.map(attempt, range(40))), 12)
            self.assertEqual(Budget(root, 12).usage()["used"], 12)


    def test_aliased_paths_share_one_guard_entry(self):
        # A symlinked parent must not bypass the in-process guard: both
        # spellings address the same lock file.
        import os
        real = Path(self.temp.name) / "real"
        real.mkdir()
        link = Path(self.temp.name) / "link"
        try:
            os.symlink(real, link)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"symlinks unavailable: {exc}")
        first = real / "guard.lock"
        second = link / "guard.lock"
        with patch("mizu.fs._platform.lock_fd", return_value=True), \
             patch("mizu.fs._platform.unlock_fd", return_value=None):
            with lock(first):
                with self.assertRaises(Busy):
                    with lock(second, blocking=False):
                        pass

    def test_blocking_acquire_fails_busy_after_bound(self):
        # A blocking writer must time out while a reader owns the path.
        import time
        with patch("mizu.fs._platform.lock_fd", return_value=True), \
             patch("mizu.fs._platform.unlock_fd", return_value=None):
            with fs.shared_lock(self.path):
                with patch.object(fs, "_LOCAL_BLOCKING_TIMEOUT", 0.2):
                    start = time.monotonic()
                    with self.assertRaises(Busy):
                        with lock(self.path, blocking=True):
                            pass
                    self.assertLess(time.monotonic() - start, 10)
                # A timed-out writer releases its admission reservation.
                with fs._LOCAL_GUARD:
                    local = fs._LOCAL_LOCKS[fs._local_key(self.path)]
                    self.assertEqual(local.waiting_writers, 0)
                with fs.shared_lock(self.path, blocking=False):
                    pass


if __name__ == "__main__":
    unittest.main()
