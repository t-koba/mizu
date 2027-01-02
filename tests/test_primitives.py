import concurrent.futures
import ctypes
import dataclasses
import errno
import io
import json
import os
import stat
import struct
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from support import Fixture, ROOT, host_child_cost
from mizu.budget import Budget
from mizu.config import load
from mizu.errors import Busy, ConfigError, Denied, LimitExceeded, MizuError, PublicationUncertain
from mizu.fs import (_open_read, _rename_exclusive_posix, _replace_windows, atomic_write,
                     canonical, lock, read_json, relative_parts, safe_read, safe_write,
                     write_json)
from mizu.pi import MAX_CREDENTIAL_BYTES, credentials
from mizu.process import environment, run


class JsonTests(unittest.TestCase):
    @staticmethod
    def _ping_document(list_depth):
        # The trailing key exposes a byte scanner that ends the pad string at
        # its UTF-16BE escaped quote, then mistakes the arrays for string text.
        return ('{"jsonrpc":"2.0","id":1,"method":"ping","pad":"\\\"",'
                '"nested":' + '[' * list_depth + '0' + ']' * list_depth +
                ',"tail":0}\n')

    def test_depth_refusal_across_encodings(self):
        from mizu.fs import JSON_DEPTH_REFUSED, MAX_JSON_DEPTH, loads_finite

        document = self._ping_document(MAX_JSON_DEPTH + 1)
        with self.assertRaisesRegex(ValueError, JSON_DEPTH_REFUSED):
            loads_finite(document)
        for encoding, bom in (("utf-8", b""), ("utf-8-sig", b""),
                              ("utf-16-be", b""), ("utf-16-le", b""),
                              ("utf-32-be", b""), ("utf-32-le", b""),
                              ("utf-16-be", b"\xfe\xff"),
                              ("utf-16-le", b"\xff\xfe"),
                              ("utf-32-be", b"\x00\x00\xfe\xff"),
                              ("utf-32-le", b"\xff\xfe\x00\x00")):
            for container in (bytes, bytearray):
                with self.subTest(encoding=encoding, bom=bom, container=container):
                    with self.assertRaisesRegex(ValueError, JSON_DEPTH_REFUSED):
                        loads_finite(container(bom + document.encode(encoding)))

    def test_utf16_document_at_depth_bound(self):
        from mizu.fs import MAX_JSON_DEPTH, loads_finite

        # The outer object contributes one level in addition to the lists.
        document = self._ping_document(MAX_JSON_DEPTH - 1)
        self.assertEqual(loads_finite(document.encode("utf-16-be")), json.loads(document))

    def test_mcp_rejects_utf16_over_depth_ping(self):
        from mizu.fs import MAX_JSON_DEPTH
        from mizu.mcp_loop import serve_stdio

        frame = self._ping_document(MAX_JSON_DEPTH + 1).encode("utf-16-be")
        self.assertTrue(frame.endswith(b"\n"))
        output = io.BytesIO()
        serve_stdio(input_stream=io.BytesIO(frame), output_stream=output,
                    server_name="test", list_tools=lambda: [], call_tool=Mock())
        self.assertEqual(json.loads(output.getvalue()), {
            "jsonrpc": "2.0", "id": None,
            "error": {"code": -32700, "message": "Parse error"},
        })


class WindowsReplaceTests(unittest.TestCase):
    """Mocked Win32 ABI/failure checks, not evidence of Windows FS semantics."""

    def setUp(self):
        self.kernel = Mock()
        self.kernel.CreateFileW.return_value = 123
        self.kernel.SetFileInformationByHandle.return_value = 1
        self.error = PermissionError("native sharing/access failure")
        for target, value in (("WinDLL", Mock(return_value=self.kernel)),
                              ("get_last_error", Mock(return_value=5)),
                              ("WinError", Mock(return_value=self.error))):
            patcher = patch.object(ctypes, target, value, create=True)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_posix_rename_flags_layout_and_utf16_name(self):
        destination = Path("state-雪-\U0001f642.json")
        name = os.path.abspath(destination).encode("utf-16-le")

        def rename(handle, info_class, buffer, size):
            self.assertEqual((handle, info_class), (123, 22))
            raw = buffer.raw
            self.assertEqual(size, len(raw))
            # Independently decode FILE_RENAME_INFO's DWORD/HANDLE/DWORD/WCHAR
            # layout, including native pointer alignment and UTF-16 surrogates.
            pointer_size = ctypes.sizeof(ctypes.c_void_p)
            root_offset = pointer_size
            length_offset = root_offset + pointer_size
            name_offset = length_offset + 4
            self.assertEqual(struct.unpack_from("<I", raw)[0], 3)
            self.assertEqual(raw[root_offset:length_offset], b"\0" * pointer_size)
            self.assertEqual(struct.unpack_from("<I", raw, length_offset)[0], len(name))
            self.assertEqual(raw[name_offset:name_offset + len(name)], name)
            self.assertEqual(raw[name_offset + len(name):][:2], b"\0\0")
            return 1

        self.kernel.SetFileInformationByHandle.side_effect = rename
        _replace_windows(".new-test", destination)
        ctypes.WinDLL.assert_called_once_with("kernel32", use_last_error=True)
        self.kernel.CreateFileW.assert_called_once_with(
            ".new-test", 0x10000, 7, None, 3, 0x80, None)
        self.assertIs(self.kernel.CreateFileW.restype, ctypes.c_void_p)
        self.kernel.SetFileInformationByHandle.assert_called_once()
        self.kernel.CloseHandle.assert_called_once_with(123)
        ctypes.WinError.assert_not_called()

    def test_open_failure_does_not_rename_or_close_invalid_handle(self):
        self.kernel.CreateFileW.return_value = ctypes.c_void_p(-1).value
        with self.assertRaises(PermissionError) as raised:
            _replace_windows(".new-test", Path("state.json"))
        self.assertIs(raised.exception, self.error)
        self.kernel.CreateFileW.assert_called_once()
        self.kernel.SetFileInformationByHandle.assert_not_called()
        self.kernel.CloseHandle.assert_not_called()
        ctypes.WinError.assert_called_once_with(5)

    def test_rename_failure_closes_source_without_retry_or_fallback(self):
        self.kernel.SetFileInformationByHandle.return_value = 0
        # CloseHandle may change last-error: capture the rename error first.
        self.kernel.CloseHandle.side_effect = lambda _: setattr(
            ctypes.get_last_error, "return_value", 6)
        with patch("mizu.fs.os.replace") as fallback:
            with self.assertRaises(PermissionError) as raised:
                _replace_windows(".new-test", Path("state.json"))
        self.assertIs(raised.exception, self.error)
        self.kernel.CreateFileW.assert_called_once()
        self.kernel.SetFileInformationByHandle.assert_called_once()
        self.kernel.CloseHandle.assert_called_once_with(123)
        ctypes.WinError.assert_called_once_with(5)
        fallback.assert_not_called()


class PosixExclusiveRenameTests(unittest.TestCase):
    """Native ABI/error mapping checks; actual filesystem tests are in FileTests."""

    def test_native_abi_and_error_mapping(self):
        source, destination = "temporary", Path("receipt")
        cases = [(True, "renameat2", (-100, b"temporary", -100, b"receipt", 1),
                  [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]),
                 (False, "renamex_np", (b"temporary", b"receipt", 4),
                  [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint])]
        for linux, symbol, args, argtypes in cases:
            for code in (0, errno.EEXIST, errno.EACCES, errno.ENOTSUP):
                with self.subTest(symbol=symbol, errno=code):
                    libc = Mock()
                    native = getattr(libc, symbol)
                    native.return_value = -1 if code else 0
                    with patch("ctypes.CDLL", return_value=libc) as load, patch(
                            "ctypes.get_errno", return_value=code), patch(
                            "mizu.fs._platform.IS_LINUX", linux), patch(
                            "mizu.fs._platform.IS_MACOS", not linux), patch(
                            "mizu.fs.os.link") as link, patch("mizu.fs.os.rename") as rename:
                        if code:
                            error = FileExistsError if code == errno.EEXIST else OSError
                            with self.assertRaises(error) as caught:
                                _rename_exclusive_posix(source, destination)
                            self.assertEqual(caught.exception.errno, code)
                        else:
                            _rename_exclusive_posix(source, destination)
                        load.assert_called_once_with(None, use_errno=True)
                        native.assert_called_once_with(*args)
                        self.assertEqual(native.argtypes, argtypes)
                        self.assertIs(native.restype, ctypes.c_int)
                        link.assert_not_called()
                        rename.assert_not_called()

    def test_missing_native_symbol_fails_closed(self):
        with patch("ctypes.CDLL", return_value=Mock(spec=[])), patch(
                "mizu.fs._platform.IS_LINUX", True):
            with self.assertRaises(OSError) as caught:
                _rename_exclusive_posix("temporary", Path("receipt"))
        self.assertEqual(caught.exception.errno, errno.ENOSYS)


class FileTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_atomic_replace_and_private_mode(self):
        path = self.root / "a/b.txt"
        atomic_write(path, b"one")
        atomic_write(path, b"two")
        self.assertEqual(path.read_bytes(), b"two")
        if os.name != "nt":
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertFalse(list(path.parent.glob(".new-*")))

    def test_atomic_exclusive_rejects_embedded_nul_without_truncating_path(self):
        destination = Path(str(self.root / "target") + "\0suffix")
        with self.assertRaises(ValueError):
            atomic_write(destination, b"payload", exclusive=True)
        self.assertFalse((self.root / "target").exists())
        self.assertFalse(list(self.root.glob(".new-*")))

    def test_safe_write_zero_write_preserves_destination(self):
        from mizu import platform
        if not (platform.HAS_OPENAT and platform.HAS_DIR_FD):
            self.skipTest("openat writer is unavailable")
        target = self.root / "keep.txt"
        target.write_bytes(b"original")
        with patch("mizu.fs.os.write", return_value=0) as write:
            with self.assertRaises(Denied):
                safe_write(self.root, "keep.txt", b"new")
            write.assert_called_once()
        self.assertEqual(target.read_bytes(), b"original")
        self.assertFalse(list(self.root.glob(".new-*")))

    def test_safe_write_reports_openat_directory_sync_failure_after_rename(self):
        from mizu import platform
        if not (platform.HAS_OPENAT and platform.HAS_DIR_FD):
            self.skipTest("openat writer is unavailable")
        target = self.root / "keep.txt"
        target.write_bytes(b"old")
        syncs = 0

        def fail_directory_sync(_fd):
            nonlocal syncs
            syncs += 1
            if syncs == 2:
                raise OSError("not durable")

        with patch("mizu.fs.os.fsync", side_effect=fail_directory_sync):
            with self.assertRaises(PublicationUncertain):
                safe_write(self.root, "keep.txt", b"new")
        self.assertEqual(syncs, 2)
        self.assertEqual(target.read_bytes(), b"new")
        self.assertFalse(list(self.root.glob(".new-*")))

    def test_safe_write_reports_portable_directory_sync_failure_after_replace(self):
        from mizu import fs
        target = self.root / "keep.txt"
        target.write_bytes(b"old")
        with patch.object(fs._platform, "HAS_OPENAT", False), \
                patch.object(fs._platform, "HAS_DIR_FD", False), \
                patch("mizu.fs.sync_dir", side_effect=OSError("not durable")):
            with self.assertRaises(PublicationUncertain):
                safe_write(self.root, "keep.txt", b"new")
        self.assertEqual(target.read_bytes(), b"new")
        self.assertFalse(list(self.root.glob(".new-*")))

    def test_atomic_replace_with_retained_reader(self):
        # This same test runs on actual Windows CI: no mocked filesystem,
        # PermissionError suppression, polling, or release-before-replace.
        path = self.root / "state.json"
        old = {"generation": "A", "payload": "a" * 65536}
        new = {"generation": "B", "payload": "b" * 65536}
        write_json(path, old)
        opened = threading.Event()
        release = threading.Event()

        def retain_open(target):
            # Gate the actual handle used by read_json, not a substitute reader.
            stream = _open_read(target)
            opened.set()
            if not release.wait(10):
                stream.close()
                raise AssertionError("reader was not released")
            return stream

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            try:
                with patch("mizu.fs._open_read", side_effect=retain_open):
                    retained = pool.submit(read_json, path)
                    self.assertTrue(opened.wait(5), "reader did not open generation A")
                # Later opens use the real primitive without the retention gate.
                # B must publish and be readable *before* A's handle closes.
                write_json(path, new)
                self.assertFalse(retained.done())
                self.assertEqual(read_json(path), new)
                # Create-only publication must not replace B, even with A open.
                write_json(path, new, exclusive=True)
                with self.assertRaises(Denied):
                    write_json(path, old, exclusive=True)
                self.assertEqual(read_json(path), new)
            finally:
                release.set()
            self.assertEqual(retained.result(timeout=5), old)
        self.assertEqual(read_json(path), new)
        self.assertFalse(list(self.root.glob(".new-*")))

    def test_replace_permission_failure_is_immediate(self):
        path = self.root / "a/b.txt"
        atomic_write(path, b"one")
        primitive = "_replace_windows" if os.name == "nt" else "os.replace"
        with patch(f"mizu.fs.{primitive}", side_effect=PermissionError("locked")) as move:
            with self.assertRaises(PermissionError):
                atomic_write(path, b"two")
            move.assert_called_once()
        self.assertEqual(path.read_bytes(), b"one")
        self.assertFalse(list(path.parent.glob(".new-*")))

    def test_atomic_replace_reports_uncertain_after_directory_sync_failure(self):
        path = self.root / "a/b.txt"
        atomic_write(path, b"old")
        with patch("mizu.fs.sync_dir", side_effect=OSError("not durable")) as sync:
            with self.assertRaises(PublicationUncertain) as raised:
                atomic_write(path, b"new")
        self.assertIsInstance(raised.exception, OSError)
        self.assertIsInstance(raised.exception, MizuError)
        self.assertIsInstance(raised.exception.__cause__, OSError)
        sync.assert_called_once_with(path.parent)
        self.assertEqual(path.read_bytes(), b"new")
        self.assertFalse(list(path.parent.glob(".new-*")))

    def test_windows_replace_failure_preserves_destination_and_cleans_temporary(self):
        path = self.root / "state.json"
        atomic_write(path, b"old")
        with patch("mizu.fs._platform.IS_WINDOWS", True), \
                patch("mizu.fs._replace_windows", side_effect=PermissionError("locked")) as move, \
                patch("mizu.fs.os.replace") as fallback:
            with self.assertRaises(PermissionError):
                atomic_write(path, b"new")
            move.assert_called_once()
            self.assertEqual(Path(move.call_args.args[0]).parent, path.parent)
            self.assertEqual(move.call_args.args[1], path)
            fallback.assert_not_called()
        self.assertEqual(path.read_bytes(), b"old")
        self.assertFalse(list(self.root.glob(".new-*")))

    def test_read_json_rejects_nonfinite_numbers(self):
        path = self.root / "state.json"
        for number in (b"1e9999", b"-1e9999", b"NaN", b"Infinity", b"-Infinity"):
            with self.subTest(number=number):
                path.write_bytes(b'{"a":' + number + b'}')
                with self.assertRaises(ValueError):
                    read_json(path)
        path.write_bytes(b'{"exponent":1e2,"integer":42}')
        self.assertEqual(read_json(path), {"exponent": 100.0, "integer": 42})

    def test_read_json_rejects_deep_documents(self):
        from mizu.fs import JSON_DEPTH_REFUSED, MAX_JSON_DEPTH
        path = self.root / "state.json"
        path.write_bytes(b"[" * (MAX_JSON_DEPTH + 1) + b"0" + b"]" * (MAX_JSON_DEPTH + 1))
        with self.assertRaisesRegex(ValueError, JSON_DEPTH_REFUSED):
            read_json(path)
        path.write_bytes(b"[" * MAX_JSON_DEPTH + b"0" + b"]" * MAX_JSON_DEPTH)
        value = read_json(path)
        for _ in range(MAX_JSON_DEPTH - 1):
            value = value[0]
        self.assertEqual(value, [0])

    def test_read_json_missing_and_permission_failure(self):
        path = self.root / "state.json"
        self.assertEqual(read_json(path, {"missing": True}), {"missing": True})
        with patch("mizu.fs._open_read", side_effect=PermissionError("denied")) as read:
            with self.assertRaises(PermissionError):
                read_json(path, {})
            read.assert_called_once_with(path)

    def test_bounded_json_validates_limit_and_preserves_missing_default(self):
        path = self.root / "state.json"
        missing = object()
        self.assertIs(read_json(path, missing, max_bytes=0), missing)
        class IntSubclass(int):
            pass
        for invalid in (-1, True, 1.0, "1", IntSubclass(1)):
            with self.subTest(limit=invalid), patch("mizu.fs._open_read") as opened:
                with self.assertRaises(ValueError):
                    read_json(path, max_bytes=invalid)
                opened.assert_not_called()
        path.write_bytes(b"{}")
        self.assertEqual(read_json(path, max_bytes=2), {})
        self.assertEqual(read_json(path, max_bytes=10 ** 100), {})
        for limit in (0, 1):
            with _open_read(path) as stream, patch("mizu.fs._open_read") as opened:
                spy = Mock(wraps=stream)
                opened.return_value.__enter__.return_value = spy
                with self.assertRaises(LimitExceeded):
                    read_json(path, max_bytes=limit)
                spy.read.assert_not_called()

    def test_bounded_json_rejects_nonregular_and_hardlinked_handles(self):
        path = self.root / "state.json"
        path.write_bytes(b"{}")
        for mode, links in ((stat.S_IFIFO, 1), (stat.S_IFREG, 2)):
            with self.subTest(mode=mode, links=links), \
                    patch("mizu.fs.os.fstat", return_value=Mock(st_mode=mode, st_nlink=links)):
                with self.assertRaises(Denied):
                    read_json(path, max_bytes=2)
        # Default reads retain their existing behavior, including hardlinks.
        other = self.root / "link.json"
        os.link(path, other)
        with self.assertRaises(Denied):
            read_json(path, max_bytes=2)
        self.assertEqual(read_json(path), {})

    def test_bounded_json_retains_generation_replaced_before_first_stat(self):
        path = self.root / "state.json"
        write_json(path, {})
        def open_then_replace(target, **kwargs):
            stream = _open_read(target)
            try:
                write_json(target, {"new": True})
            except BaseException:
                stream.close()
                raise
            return stream
        with patch("mizu.fs._open_read", side_effect=open_then_replace):
            self.assertEqual(read_json(path, max_bytes=3), {})
        self.assertEqual(read_json(path), {"new": True})

    def test_bounded_json_checks_same_handle_after_read(self):
        path = self.root / "state.json"
        for change in ("grow", "shrink", "overwrite", "replace"):
            with self.subTest(change=change):
                path.write_bytes(b"{}")
                with _open_read(path) as stream, patch("mizu.fs._open_read") as opened:
                    spy = Mock(wraps=stream)
                    opened.return_value.__enter__.return_value = spy
                    def read(size):
                        data = stream.read(size)
                        if change == "replace":
                            write_json(path, {"new": True})
                        else:
                            before = os.fstat(stream.fileno())
                            path.write_bytes({"grow": b"{} ", "shrink": b"{",
                                              "overwrite": b"[]"}[change])
                            # Ensure a same-size mutation changes metadata even
                            # on filesystems with coarse write-time resolution.
                            os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns + 1000000000))
                        return data
                    spy.read.side_effect = read
                    if change == "replace":
                        self.assertEqual(read_json(path, max_bytes=2), {})
                    else:
                        with self.assertRaises(Denied):
                            read_json(path, max_bytes=2)
                    spy.read.assert_called_once_with(2)
                if change == "replace":
                    self.assertEqual(read_json(path), {"new": True})

    def test_disposable_write_is_visible_without_syncing(self):
        path = self.root / "copy"
        with patch("mizu.fs.os.fsync") as fsync, patch("mizu.fs.sync_dir") as sync:
            write_json(path, {"a": 1}, durable=False)
        fsync.assert_not_called()
        sync.assert_not_called()
        self.assertEqual(read_json(path), {"a": 1})
        self.assertFalse(list(self.root.glob(".new-*")))

    def test_immutable_retry_writes_nothing(self):
        path = self.root / "record"
        atomic_write(path, b"first", exclusive=True)
        with patch("mizu.fs.tempfile.mkstemp", side_effect=AssertionError("staged")):
            atomic_write(path, b"first", exclusive=True)
            for data in (b"other", b"fir"):
                with self.assertRaisesRegex(Denied, "Immutable object conflict"):
                    atomic_write(path, data, exclusive=True)
            with patch("mizu.fs.sync_dir", side_effect=OSError("not durable")), \
                    self.assertRaises(PublicationUncertain):
                atomic_write(path, b"first", exclusive=True)
        self.assertEqual(safe_read(self.root, "record", 5), b"first")

    def test_immutable_race_requires_a_readable_winner(self):
        path = self.root / "record"

        def publish_first(source, destination):
            destination.write_bytes(b"first")
            raise FileExistsError

        with patch("mizu.fs.rename_exclusive", side_effect=publish_first):
            atomic_write(path, b"first", exclusive=True)
            path.unlink()
            with self.assertRaisesRegex(Denied, "Immutable object conflict"):
                atomic_write(path, b"other", exclusive=True)
        self.assertEqual(safe_read(self.root, "record", 5), b"first")
        self.assertFalse(list(self.root.glob(".new-*")))
        os.link(path, self.root / "alias")
        with self.assertRaises(Denied):
            atomic_write(path, b"first", exclusive=True)

    def test_exclusive_publication_is_safe_before_cleanup(self):
        path = self.root / "record"

        def at_commit(directory):
            self.assertEqual(directory, self.root)
            self.assertEqual(path.stat().st_nlink, 1)
            self.assertEqual(safe_read(self.root, "record", 5), b"first")
            # A process death here must leave no extra name for this inode.
            self.assertFalse(list(self.root.glob(".new-*")))

        with patch("mizu.fs.sync_dir", side_effect=at_commit) as sync:
            atomic_write(path, b"first", exclusive=True)
            sync.assert_called_once_with(self.root)

    def test_exclusive_publication_does_not_replace_symlink(self):
        target = self.root / "target"
        target.write_bytes(b"first")
        path = self.root / "record"
        path.symlink_to(target)
        with self.assertRaises(Denied):
            atomic_write(path, b"first", exclusive=True)
        self.assertTrue(path.is_symlink())
        self.assertEqual(target.read_bytes(), b"first")
        target.unlink()
        with self.assertRaises(Denied):
            atomic_write(path, b"other", exclusive=True)
        self.assertTrue(path.is_symlink())
        self.assertFalse(target.exists())
        self.assertFalse(list(self.root.glob(".new-*")))

    @unittest.skipIf(os.name == "nt", "POSIX exclusive primitive failure")
    def test_exclusive_native_failure_preserves_destination_and_cleans_temporary(self):
        path = self.root / "record"
        for code in (errno.ENOSYS, errno.ENOTSUP, errno.EACCES):
            def fail(source, destination):
                destination.write_bytes(b"original")  # another writer won after staging
                raise OSError(code, "unavailable")

            with self.subTest(errno=code), patch("mizu.fs._rename_exclusive_posix", side_effect=fail):
                with self.assertRaises(OSError) as caught:
                    atomic_write(path, b"other", exclusive=True)
                self.assertEqual(caught.exception.errno, code)
                self.assertEqual(path.read_bytes(), b"original")
                self.assertFalse(list(self.root.glob(".new-*")))
                path.unlink()

    def test_bad_relative_paths(self):
        for path in ("/etc/passwd", "../x", "a/../x", "a//x", "", ".", "x\\y", "x\x00y"):
            with self.subTest(path=path), self.assertRaises(Denied):
                relative_parts(path)

    def test_relative_parts_accepts_exactly_the_documented_shapes(self):
        accepted = ("a/b", "a/b/c", ".hidden", "a b", "\u00e9/x", "\u65e5/\u672c",
                    "CONsole", "COM10", "a.nul")
        # Drive detection differs across supported Python versions; these are
        # the drive shapes refused on every one of them.
        refused = ("C:", "C:/x", "c:x", "a:b/c", "//h/s/x", "a/", "/", "",
                   ".", "..", "x/.", "x/..")
        for path in accepted:
            with self.subTest(path=path):
                self.assertEqual(relative_parts(path), tuple(path.split("/")))
        for path in refused:
            with self.subTest(path=path), self.assertRaises(Denied):
                relative_parts(path)

    def test_windows_reserved_components_are_refused_with_or_without_extension(self):
        reserved = ("CON", "con", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$",
                    *(f"COM{n}" for n in range(1, 10)),
                    *(f"LPT{n}" for n in range(1, 10)),
                    *(f"COM{d}" for d in "\u00b9\u00b2\u00b3"),
                    *(f"LPT{d}" for d in "\u00b9\u00b2\u00b3"),
                    "nul.txt", "NUL.tar.gz", "Con.fig", "dir/AUX.log",
                    "ok/com1.txt/data", "NUL .txt", "conin$.cfg", "COM\u00b9.log",
                    "dir/LPT\u00b2")
        ordinary = ("console", "COM0", "COM10", "LPT", "NULa", "nul-like",
                    "CONIN", "CONOUT", "a.nul", "dir/a.con.txt", "\u65e5/\u672c")
        with patch("mizu.fs._platform.IS_WINDOWS", True):
            for path in reserved:
                with self.subTest(path=path), self.assertRaises(Denied):
                    relative_parts(path)
            for path in ordinary:
                with self.subTest(path=path):
                    self.assertEqual(relative_parts(path), tuple(path.split("/")))
            for path in ("nul ", "nul.", "a /b", "a./b"):
                with self.subTest(path=path), self.assertRaises(Denied):
                    relative_parts(path)
        with patch("mizu.fs._platform.IS_WINDOWS", False):
            for path in reserved:
                with self.subTest(path=path):
                    self.assertEqual(relative_parts(path), tuple(path.split("/")))

    def test_safe_read_regular(self):
        (self.root / "x").write_bytes("unicode\u2028value".encode())
        self.assertEqual(safe_read(self.root, "x", 100), "unicode\u2028value".encode())

    def test_safe_read_continues_when_reported_size_understates_content(self):
        from types import SimpleNamespace
        from mizu import fs

        payload = bytes(range(256)) * 40
        (self.root / "virtual").write_bytes(payload)
        real_fstat = os.fstat

        def underreported_size(fd):
            info = real_fstat(fd)
            return SimpleNamespace(st_dev=info.st_dev, st_ino=info.st_ino,
                                   st_mode=info.st_mode, st_nlink=info.st_nlink,
                                   st_size=0, st_mtime_ns=info.st_mtime_ns,
                                   st_ctime_ns=info.st_ctime_ns)

        # Exercise the portable path on every host. The path stat remains the
        # actual fixture identity; the handle reports the synthetic virtual-file
        # size, as procfs does. Cross-API identity is deliberately mocked because
        # this test isolates read completeness, not platform stat semantics.
        with patch.object(fs._platform, "HAS_OPENAT", False), \
             patch.object(fs, "_same_file", return_value=True), \
             patch.object(fs.os, "fstat", side_effect=underreported_size):
            self.assertEqual(fs.safe_read(self.root, "virtual", len(payload)), payload)
            with self.assertRaises(LimitExceeded):
                fs.safe_read(self.root, "virtual", 1024)

        if fs._platform.HAS_OPENAT and fs._platform.HAS_DIR_FD:
            with patch.object(fs.os, "fstat", side_effect=underreported_size):
                self.assertEqual(fs._safe_read_openat(
                    self.root, "virtual", ("virtual",), len(payload))[0], payload)
                with self.assertRaises(LimitExceeded):
                    fs._safe_read_openat(self.root, "virtual", ("virtual",), 1024)

    def test_read_size_bound(self):
        (self.root / "x").write_bytes(b"12345")
        with self.assertRaises(LimitExceeded):
            safe_read(self.root, "x", 4)

    def test_symlink_file_denied(self):
        real = self.root / "real.txt"
        real.write_bytes(b"secret")
        (self.root / "x").symlink_to(real)
        with self.assertRaises(Denied):
            safe_read(self.root, "x", 100000)

    def test_symlink_parent_denied(self):
        target = self.root / "target-dir"
        target.mkdir()
        (target / "passwd").write_bytes(b"secret")
        (self.root / "link").symlink_to(target, target_is_directory=True)
        with self.assertRaises(Denied):
            safe_read(self.root, "link/passwd", 100000)

    def test_hardlink_denied(self):
        (self.root / "one").write_text("data")
        os.link(self.root / "one", self.root / "two")
        with self.assertRaises(Denied):
            safe_read(self.root, "two", 100)

    def test_hardlink_boundary_for_safe_read_backends_and_managed_state(self):
        from types import SimpleNamespace
        from mizu import fs

        source = self.root / "single"
        source.write_bytes(b"data")
        self.assertEqual(safe_read(self.root, "single", 100), b"data")
        os.link(source, self.root / "alias")

        # Exercise both the normal pinned path and the portable implementation,
        # independent of which backend this host selects by default.
        with self.assertRaises(Denied):
            safe_read(self.root, "alias", 100)
        with patch.object(fs._platform, "HAS_OPENAT", False), \
                patch.object(fs._platform, "HAS_DIR_FD", False):
            with self.assertRaises(Denied):
                safe_read(self.root, "alias", 100)
            with self.assertRaises(Denied):
                fs.safe_read_managed(self.root, "alias", 100)

        # Remove the alias so path stat passes; the mocked opened handle alone
        # supplies nlink=2 and must trigger the handle-level refusal.
        (self.root / "alias").unlink()
        real_fstat = os.fstat
        def linked_handle(fd):
            info = real_fstat(fd)
            return SimpleNamespace(st_mode=info.st_mode, st_nlink=2,
                                   st_size=info.st_size, st_dev=info.st_dev,
                                   st_ino=info.st_ino, st_mtime_ns=info.st_mtime_ns,
                                   st_ctime_ns=info.st_ctime_ns)
        with patch.object(fs._platform, "HAS_OPENAT", False), \
                patch.object(fs._platform, "HAS_DIR_FD", False), \
                patch.object(fs.os, "fstat", side_effect=linked_handle) as handle_stat:
            with self.assertRaises(Denied):
                safe_read(self.root, "single", 100)
            handle_stat.assert_called_once()
        with patch.object(fs._platform, "HAS_OPENAT", False), \
                patch.object(fs._platform, "HAS_DIR_FD", False), \
                patch.object(fs.os, "fstat", side_effect=linked_handle) as handle_stat:
            with self.assertRaises(Denied):
                fs.safe_read_managed(self.root, "single", 100)
            handle_stat.assert_called_once()

    def test_safe_write_single_link_boundary_for_backends(self):
        from mizu import fs

        for openat in (True, False):
            if openat and not (fs._platform.HAS_OPENAT and fs._platform.HAS_DIR_FD):
                continue
            with self.subTest(openat=openat), \
                    patch.object(fs._platform, "HAS_OPENAT", openat), \
                    patch.object(fs._platform, "HAS_DIR_FD", openat):
                target = self.root / ("pinned" if openat else "portable")
                with self.assertRaises(Denied):
                    safe_write(self.root, target.name, b"missing", replace_only=True)
                target.write_bytes(b"original")
                target.chmod(0o644)
                safe_write(self.root, target.name, b"updated", replace_only=True)
                if os.name == "posix":
                    self.assertEqual(target.stat().st_mode & 0o7777, 0o644)
                self.assertEqual(target.read_bytes(), b"updated")
                alias = self.root / (target.name + "-alias")
                os.link(target, alias)
                with self.assertRaises(Denied):
                    safe_write(self.root, target.name, b"refused")
                self.assertEqual(target.read_bytes(), b"updated")
                self.assertEqual(alias.read_bytes(), b"updated")
                self.assertFalse(list(self.root.glob(".new-*")))

    def test_safe_write_refuses_a_multi_link_temporary(self):
        from types import SimpleNamespace
        from mizu import fs

        if not (fs._platform.HAS_OPENAT and fs._platform.HAS_DIR_FD):
            self.skipTest("openat writer is unavailable")
        real_fstat = os.fstat
        def linked_temporary(fd):
            info = real_fstat(fd)
            return SimpleNamespace(st_mode=info.st_mode, st_nlink=2)
        with patch.object(fs.os, "fstat", side_effect=linked_temporary):
            with self.assertRaises(Denied):
                safe_write(self.root, "new-file", b"data")
        self.assertFalse((self.root / "new-file").exists())
        self.assertFalse(list(self.root.glob(".new-*")))

    def test_cross_api_identity_tolerates_handle_sourcing(self):
        # Path stat and handle stat source device/index/creation fields
        # differently on Windows; only mode/nlink/size/mtime bind across APIs.
        from types import SimpleNamespace
        from mizu.fs import _same_file
        probe = self.root / "probe"
        probe.write_bytes(b"data")
        info = probe.stat()
        twin = SimpleNamespace(st_mode=info.st_mode, st_nlink=info.st_nlink,
                               st_size=info.st_size, st_mtime_ns=info.st_mtime_ns)
        with patch("os.name", "nt"):
            self.assertTrue(_same_file(info, twin))
        self.assertTrue(_same_file(info, info))
        exact = os.stat_result((info.st_mode, 999999, 888888, info.st_nlink,
                                info.st_uid, info.st_gid, info.st_size,
                                info.st_atime, info.st_mtime, info.st_ctime))
        self.assertFalse(_same_file(info, exact))

    def test_fifo_nonblocking_denied(self):
        if not hasattr(os, "mkfifo"):
            self.skipTest("FIFOs require POSIX")
        os.mkfifo(self.root / "pipe")
        before = time.monotonic()
        with self.assertRaises(Denied):
            safe_read(self.root, "pipe", 100)
        self.assertLess(time.monotonic() - before, 1)

    def test_lock_contention_and_recovery(self):
        path = self.root / "lock"
        with lock(path):
            with self.assertRaises(Busy):
                with lock(path, blocking=False):
                    pass
        inode = path.stat().st_ino
        with lock(path, blocking=False):
            self.assertEqual(path.stat().st_ino, inode)

    def test_canonical_stable(self):
        self.assertEqual(canonical({"z": 1, "a": 2}), canonical({"a": 2, "z": 1}))
        with self.assertRaises(ValueError):
            canonical({"x": float("nan")})


class BudgetTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_unconfigured_budget_denies(self):
        with self.assertRaises(LimitExceeded):
            Budget(self.root, 0).take("one")

    def test_duplicate_admission_not_double_charged(self):
        budget = Budget(self.root, 1)
        self.assertEqual(budget.take("same"), 1)
        self.assertEqual(budget.take("same"), 1)
        with self.assertRaises(LimitExceeded):
            budget.take("different")

    def test_day_rollover(self):
        budget = Budget(self.root, 1)
        budget.take("one", day="2025-01-01")
        self.assertEqual(budget.take("two", day="2025-01-02"), 1)

    def test_concurrent_admission_never_exceeds_limit(self):
        def attempt(i):
            try:
                Budget(self.root, 12).take(str(i))
                return 1
            except LimitExceeded:
                return 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            self.assertEqual(sum(pool.map(attempt, range(40))), 12)
        self.assertEqual(Budget(self.root, 12).usage()["used"], 12)

    def test_limit_is_exact_not_plus_one(self):
        budget = Budget(self.root, 2)
        self.assertEqual(budget.take("a"), 1)
        self.assertEqual(budget.take("b"), 2)
        with self.assertRaises(LimitExceeded):
            budget.take("c")
        self.assertEqual(budget.usage()["used"], 2)

    def test_doctor_flag_match_is_token_anchored(self):
        from mizu.doctor import help_has_flag
        self.assertTrue(help_has_flag("--print-all\n  -p, --print", "-p"))
        self.assertFalse(help_has_flag("Options:\n  --print-all", "-p"))
        self.assertTrue(help_has_flag("--mcp-config PATH", "--mcp-config"))


class ConfigTests(Fixture):
    def test_strict_unknown_setting(self):
        self.file.write_text("unknown = true\n" + self.file.read_text())
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_bad_scalar_type(self):
        self.file.write_text(self.file.read_text().replace("requests_per_run = 24", "requests_per_run = true"))
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_intranet_must_be_bool(self):
        self.file.write_text(self.file.read_text().replace("intranet = false", "intranet = \"yes\""))
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_mutable_image_tag_refused(self):
        self.file.write_text(self.file.read_text().replace("sha256:" + "a" * 64, "image:latest"))
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_model_resolution_is_explicit(self):
        self.assertEqual(self.config.model("primary")["model"], "test-model")
        with self.assertRaises(ConfigError):
            self.config.model("unknown")

    def test_configuration_is_not_overwritten(self):
        from mizu.cli import configure
        before = self.file.read_bytes()
        self.assertEqual(configure(self.file, None)["status"], "unchanged")
        self.assertEqual(self.file.read_bytes(), before)

    def test_init_requires_explicit_roles_without_single_role(self):
        from mizu.cli import _resolve_role, parser
        from mizu.errors import ConfigError
        args = parser().parse_args(["init", "demo", "--source", "s", "--goal", "g"])
        self.assertIsNone(args.roles)
        self.assertFalse(args.armed)
        # No role name is hardcoded: multi-role configs require explicit
        # --roles; single-role configs resolve to that configured role.
        import dataclasses
        with self.assertRaises(ConfigError):
            _resolve_role(self.config, None)
        single = {"only": self.config.roles["consult"]}
        solo = dataclasses.replace(self.config, roles=single)
        self.assertEqual(_resolve_role(solo, None), "only")

    def test_history_and_prompt_bounds_are_validated(self):
        self.file.write_text(self.file.read_text().replace("history_index = 128", "history_index = 2"))
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_daily_requests_cap_bounds_day_file(self):
        self.file.write_text(self.file.read_text().replace("daily_requests = 100", "daily_requests = 1000001"))
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_credentials_are_literal(self):
        path = self.file.parent / "credentials.env"
        path.write_text("API_KEY='$(touch should-not-exist)'\n")
        path.chmod(0o600)
        self.assertEqual(credentials(path)["API_KEY"], "$(touch should-not-exist)")
        self.assertFalse((self.file.parent / "should-not-exist").exists())

    def test_credentials_byte_limit(self):
        path = self.file.parent / "credentials.env"
        prefix = b"API_KEY="
        bounded = prefix + b"x" * (MAX_CREDENTIAL_BYTES - len(prefix))
        path.write_bytes(bounded)
        path.chmod(0o600)
        self.assertEqual(len(credentials(path)["API_KEY"]),
                         MAX_CREDENTIAL_BYTES - len(prefix))
        path.write_bytes(bounded + b"x")
        with self.assertRaisesRegex(ConfigError, "credentials.env exceeds"):
            credentials(path)

    def test_unknown_timezone_is_refused(self):
        self.file.write_text(self.file.read_text().replace('timezone = "UTC"', 'timezone = "Mars/Olympus"'))
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_utc_needs_no_database(self):
        import datetime
        import mizu.config as config_mod
        from zoneinfo import ZoneInfoNotFoundError
        from mizu.config import resolve_timezone
        self.assertEqual(str(resolve_timezone("UTC")), "UTC")
        def no_database(name):
            raise ZoneInfoNotFoundError(name)
        with patch.object(config_mod, "ZoneInfo", side_effect=no_database):
            self.assertEqual(resolve_timezone("UTC"), datetime.timezone.utc)
            with self.assertRaises(ConfigError) as ctx:
                resolve_timezone("Mars/Olympus")
            self.assertIn("database", str(ctx.exception))
            with self.assertRaises(ConfigError) as ctx:
                resolve_timezone("America/New_York")
            self.assertIn("database", str(ctx.exception))

    def test_credentials_permissions_and_injection(self):
        from mizu import platform as _platform
        path = self.file.parent / "credentials.env"
        path.write_text("API_KEY=example\n")
        if not _platform.IS_WINDOWS:
            path.chmod(0o644)
            with self.assertRaises(ConfigError):
                credentials(path)
            path.chmod(0o600)
        path.write_text("NODE_OPTIONS=--require=malicious.js\n")
        with self.assertRaises(ConfigError):
            credentials(path)

    def test_wait_bounds_match_protocol(self):
        from mizu.config import MAX_WAIT_SECONDS
        from support import TOOL_DEFINITIONS
        self.assertEqual(TOOL_DEFINITIONS["finish"][1]["properties"]["wait_seconds"]["maximum"], MAX_WAIT_SECONDS)
        self.file.write_text(self.file.read_text().replace("maximum_wait_seconds = 86400", "maximum_wait_seconds = 86401"))
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_preview_bound_is_shared(self):
        from mizu.fs import PREVIEW_BYTES
        from mizu import __version__
        from mizu.editor import TOOLS  # noqa: F401 (capsule bound stays domain-local)
        self.assertEqual(PREVIEW_BYTES, 131072)
        self.assertRegex(__version__, r"^\d+\.\d+\.\d+$")

    def test_dependency_lock_agrees_with_manifest(self):
        import json
        from mizu import NODE_MINIMUM, __version__
        pinned_versions = set()
        for adapter in ("pi", "pi-durable"):
            package = json.loads((ROOT / f"adapters/{adapter}/package.json").read_text())
            lock = json.loads((ROOT / f"adapters/{adapter}/package-lock.json").read_text())
            self.assertEqual(package["version"], __version__)
            self.assertIn(NODE_MINIMUM, package["engines"]["node"])
            self.assertGreaterEqual(lock.get("lockfileVersion", 0), 2)
            self.assertTrue(lock.get("packages"))
            for name, declared in package['dependencies'].items():
                item = lock['packages']['node_modules/'+name]
                self.assertEqual(item['version'], declared)
                self.assertTrue(item['version'])
                self.assertTrue(item['integrity'])
            adapter_versions = set()
            for key, item in lock['packages'].items():
                installed = key.rsplit('node_modules/', 1)[-1]
                if installed.startswith('@earendil-works/') and installed.count('/') == 1:
                    self.assertTrue(item.get('integrity'))
                    adapter_versions.add(item['version'])
            self.assertEqual(len(adapter_versions), 1)
            pinned_versions.update(adapter_versions)
        self.assertEqual(len(pinned_versions), 1)
        contract=json.loads((ROOT/'adapters/pi/contract.json').read_text())
        self.assertIn('ModelRuntime',contract['exports'])
        self.assertNotIn('schema',contract)

    def test_shared_bounds_are_single_sourced(self):
        import mizu.bridge
        import mizu.editor
        import mizu.mcp_loop
        import mizu.mcp_proxy
        import mizu.protocol
        import mizu.sandbox
        from mizu import fs
        self.assertIs(mizu.bridge.MAX_FRAME, fs.MAX_FRAME)
        self.assertIs(mizu.mcp_proxy.MAX_FRAME, fs.MAX_FRAME)
        self.assertIs(mizu.protocol.SCRIPT_MAX, fs.SCRIPT_MAX)
        self.assertIs(mizu.sandbox.SCRIPT_MAX, fs.SCRIPT_MAX)
        self.assertIs(mizu.editor.MCP_VERSIONS, mizu.protocol.MCP_VERSIONS)
        self.assertIs(mizu.mcp_proxy.MCP_VERSIONS, mizu.protocol.MCP_VERSIONS)
        self.assertIs(mizu.mcp_loop.MCP_VERSIONS, mizu.protocol.MCP_VERSIONS)
        self.assertIs(mizu.mcp_loop.MAX_FRAME, fs.MAX_FRAME)
        from mizu.drivers import DIAGNOSTICS_TAIL_BYTES, EVENT_STREAM_BYTES, EVENT_RECORD_BYTES
        import mizu.engine_channel
        self.assertIs(mizu.engine_channel.DIAGNOSTICS_TAIL_BYTES, DIAGNOSTICS_TAIL_BYTES)
        self.assertIs(mizu.engine_channel.EVENT_STREAM_BYTES, EVENT_STREAM_BYTES)
        self.assertIs(mizu.engine_channel.EVENT_RECORD_BYTES, EVENT_RECORD_BYTES)

    def test_verify_commands_are_counted_and_toml_safe(self):
        from mizu.project import check_verify
        with self.assertRaises(ConfigError):
            check_verify([f"true # {n}" for n in range(33)])
        with self.assertRaises(ConfigError):
            check_verify(["echo hi\necho lo"])
        self.assertEqual(check_verify(["make check"]), ("make check",))

    def test_initialize_bounds_encoded_project_settings_before_publication(self):
        from mizu.project import initialize
        args = self.config, "bounded", self.root / "source", self.goal, ["worker"]
        command = "echo " + "\U0001f30e" * 16384
        with self.assertRaisesRegex(ConfigError, "project.toml"):
            initialize(*args, [command])
        self.assertFalse((self.project.root.parent / "bounded").exists())
        project = initialize(*args, [command[:20]])
        self.addCleanup(project.close)
        self.assertEqual(project.verify, (command[:20],))

    def test_profile_values_reject_newlines(self):
        text = self.file.read_text().replace('model = "test-model"', 'model = "a\\nb"')
        self.file.write_text(text)
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_exit_codes_distinguish_busy_and_budget(self):
        from mizu.errors import Busy, LimitExceeded, ProtocolError
        self.assertNotEqual(Busy.code, LimitExceeded.code)
        from mizu.services import render
        units = render(self.config, self.project, ROOT / "bin/mizu", system="linux")
        service = next(v for k, v in units.items() if v.startswith("[Unit]") or "Service" in v)
        for code in (Busy.code, LimitExceeded.code, ProtocolError.code):
            self.assertIn(str(code), service)


class CheckBashTests(unittest.TestCase):
    def load_check(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        try:
            import check
            return check
        finally:
            sys.path.remove(str(ROOT / "scripts"))

    def test_missing_bash_is_unavailable(self):
        check = self.load_check()
        with patch("shutil.which", return_value=None):
            self.assertFalse(check.bash_available())

    def test_broken_launcher_is_unavailable(self):
        import subprocess
        check = self.load_check()
        broken = subprocess.CompletedProcess(args=[], returncode=1, stdout=b"", stderr=b"no distributions")
        with patch("shutil.which", return_value="bash"), \
             patch("subprocess.run", return_value=broken):
            self.assertFalse(check.bash_available())

    def test_working_bash_is_available(self):
        import subprocess
        check = self.load_check()
        working = subprocess.CompletedProcess(args=[], returncode=0, stdout=b"GNU bash", stderr=b"")
        with patch("shutil.which", return_value="/bin/bash"), \
             patch("subprocess.run", return_value=working):
            self.assertTrue(check.bash_available())


class ProcessTests(unittest.TestCase):
    def test_output_and_status(self):
        result = run([sys.executable, "-c", "print('ok')"], timeout=5, maximum=100)
        self.assertEqual((result.exit_code, result.stdout, result.reason), (0, "ok\n", "exited"))

    def test_stdin_pump(self):
        text = b"x" * 200000
        result = run([sys.executable, "-c", "import sys; print(len(sys.stdin.buffer.read()))"],
                     timeout=5, maximum=100, input_data=text)
        self.assertEqual(result.stdout.strip(), "200000")

    def test_output_bound(self):
        result = run([sys.executable, "-c", "print('x'*1000000)"], timeout=5, maximum=1000)
        self.assertEqual(result.reason, "output_limit")
        self.assertLessEqual(len(result.stdout) + len(result.stderr), 1000)

    def test_timeout(self):
        cost = host_child_cost()
        start = time.monotonic()
        result = run([sys.executable, "-c", "import time; time.sleep(20)"], timeout=.15, maximum=1000)
        self.assertEqual(result.reason, "timeout")
        # The hundred-and-fifty-millisecond timeout ended the call, not the
        # child's twenty-second sleep. The bound is this host's own measured
        # cost of a child, plus that timeout, plus a one-second margin: the
        # margin stays far below the sleep, so a late enforcement still
        # fails the assertion, and a slow host does not fail it either.
        self.assertLess(time.monotonic() - start, cost+.15+1)

    def test_cancellation(self):
        result = run([sys.executable, "-c", "import time; time.sleep(20)"], timeout=5, maximum=100, cancel=lambda: True)
        self.assertEqual(result.reason, "cancelled")

    def test_environment_does_not_leak_keys_and_pins_python_pipe_encoding(self):
        with patch.dict(os.environ, {"SECRET_API_KEY": "never-forward", "NODE_OPTIONS": "evil",
                                     "PYTHONIOENCODING": "cp1252"}):
            env = environment(extra={"PYTHONIOENCODING": "latin-1"})
            self.assertNotIn("SECRET_API_KEY", env)
            self.assertNotIn("NODE_OPTIONS", env)
            self.assertEqual(env["PYTHONIOENCODING"], "utf-8")

    def test_orphan_pipe_is_bounded(self):
        if not hasattr(os, "fork"):
            self.skipTest("Orphan reparenting requires POSIX fork")
        code = "import os,time; pid=os.fork(); time.sleep(30) if pid==0 else None"
        result = run([sys.executable, "-c", code], timeout=.2, maximum=100)
        self.assertEqual(result.reason, "timeout")
