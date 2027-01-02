"""Durable local-file primitives. No database, stale PID files, or implicit shell."""
from __future__ import annotations

import contextlib
import contextvars
import datetime as dt
import errno
import hashlib
import io
import itertools
import json
import os
import re
import stat
import tempfile
import threading
import time
from pathlib import Path, PureWindowsPath
from typing import Any, BinaryIO, Iterator

from . import platform as _platform
from . import lock_diagnostics
from .errors import Busy, Denied, LimitExceeded, PublicationUncertain

ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
DIGEST = re.compile(r"[0-9a-f]{64}\Z")


def is_digest(value) -> bool:
    """True for a lowercase 64-hex digest string."""
    return isinstance(value, str) and DIGEST.fullmatch(value) is not None
#: Fixed mechanism preview bound (128 KiB): diff/editor previews and
#: canonical list framing. Not a TOML knob; file_bytes/snapshot_bytes stay policy.
PREVIEW_BYTES = 131072
#: Maximum decoded characters in one file-read page. This keeps escaped tool
#: responses well below the protocol frame bound even for control-heavy text.
READ_PAGE_CHARS = 8192
#: Reserved prefix for same-directory temporary files created by atomic_write.
ATOMIC_WRITE_TEMP_PREFIX = ".new-"
#: MCP/socket LF framing bound shared by the bridge, the MCP proxy and the
#: Editor capsule server (each rejects anything above it).
MAX_FRAME = 1024 * 1024
#: MCP carries one structured copy and one JSON text copy (at most twice
#: the compact bytes after escaping). Reserve the fourth quarter for framing.
MCP_RESULT_BYTES = MAX_FRAME // 4
#: Workspace trees the product reserves for regenerable private evidence.
#: They hold receipts that are regenerated on demand and never committed,
#: so a capture leaves them out: the evidence never enters a published
#: snapshot and never moves a tree's identity. The rule belongs to the
#: product, so no operator configuration can reintroduce them.
PRIVATE_EVIDENCE_TREES = frozenset({"private-validation"})
#: Maximum JSON nesting depth accepted by loads_finite. This is a product
#: rule, not an interpreter artifact: without it the accepted depth follows
#: the runtime's recursion limit, so the same hostile frame is refused on one
#: supported Python version and parsed on another.
MAX_JSON_DEPTH = 64
#: Refusal message for a JSON document nested deeper than MAX_JSON_DEPTH.
JSON_DEPTH_REFUSED = "JSON exceeds the nesting depth bound"
#: One JSON string or structural bracket. A string matches whole, so a bracket
#: inside a string never counts as nesting.
_JSON_STRING = re.compile(r'"(?:[^"\\]|\\.)*"')
_NOT_BRACKET = re.compile(r'[^\[\]{}]')
_DEPTH_STEP = {"[": 1, "{": 1, "]": -1, "}": -1}


def _reject_nonfinite_constant(value: str) -> object:
    raise ValueError("Non-finite JSON value")


def _reject_nonfinite_number(text: str) -> float:
    value = float(text)
    if not value == value or value in (float("inf"), float("-inf")):
        raise ValueError("Non-finite JSON number")
    return value


def _too_deep(raw: str) -> bool:
    """True when one JSON text nests deeper than the fixed bound.

    The nesting depth can never exceed the number of opening brackets, so a
    small count needs no scan at all. The exact scan matches strings whole,
    so a bracket inside a string is text, not nesting. A refused document is
    never parsed, so a hostile frame costs no allocation.
    """
    if raw.count("{") + raw.count("[") <= MAX_JSON_DEPTH:
        return False
    brackets = _NOT_BRACKET.sub("", _JSON_STRING.sub("", raw))
    return max(itertools.accumulate(map(_DEPTH_STEP.__getitem__, brackets)), default=0) > MAX_JSON_DEPTH


def loads_finite(raw: bytes | bytearray | str, *, object_pairs_hook=None) -> Any:
    """Parse one JSON document, refusing non-finite numbers and deep nesting.

    ``parse_constant`` rejects NaN/Infinity literals; ``parse_float``
    rejects valid-syntax numbers (for example ``1e9999``) that overflow
    to infinity. Finite numbers, including large integers within the
    decoder bound, keep working.

    A document nested deeper than ``MAX_JSON_DEPTH`` is refused before it is
    parsed, so the refusal is the product's own rule on every supported
    Python version instead of following that runtime's recursion limit.
    Byte frames are decoded with the same encoding detection and surrogate
    policy as ``json.loads`` before the scan, so an encoded document cannot
    hide its structure from the depth bound.
    """
    # Match json.loads byte decoding so the scan and parser see the same text.
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode(json.detect_encoding(raw), "surrogatepass")
    if _too_deep(raw):
        raise ValueError(JSON_DEPTH_REFUSED)
    return json.loads(raw, parse_constant=_reject_nonfinite_constant,
                      parse_float=_reject_nonfinite_number,
                      object_pairs_hook=object_pairs_hook)


def unique_object(pairs):
    """Reject duplicate members in a decoded JSON object (an object_pairs_hook)."""
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("Duplicate JSON object member")
        value[key] = item
    return value


#: Shell-input bound shared by the tool contract and the sandbox executor.
SCRIPT_MAX = 65536


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def canonical(value: Any) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True,
                       separators=(",", ":"), allow_nan=False) + "\n").encode()


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def identifier(value: str) -> str:
    if not isinstance(value, str) or not ID.fullmatch(value):
        raise Denied("Invalid identifier; use lowercase letters, digits, '_' or '-'")
    return value


MTIME_HINT_STEP_NS = 1_000_000_000  # exceeds coarse filesystem timestamp granularity


def path_present(path: Path) -> bool:
    """Count dangling links as present; propagate inspection errors other than absence."""
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def mkdir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)


def touch_directory(path: Path) -> None:
    """Publish a best-effort mtime hint on a real directory for wake detection.

    Never admission evidence: readers consult committed state. Refuses symlinks
    so a hint cannot point outside the project mount. Uses the portable
    default-follow_symlinks os.utime (follow_symlinks=False is unsupported for
    directories on Windows); the forward step keeps the change observable even
    with coarse filesystem timestamp granularity.
    """
    try:
        if path.is_symlink():
            return
        st = path.stat()
        target = max(time.time_ns(), st.st_mtime_ns + MTIME_HINT_STEP_NS)
        os.utime(path, ns=(st.st_atime_ns, target))
    except (OSError, NotImplementedError, ValueError):
        pass


def sync_dir(path: Path) -> None:
    """Flush a containing directory where the platform supports it.

    POSIX directory fsync is used. Windows has no portable directory fsync in
    this implementation, so it returns without one; callers must not claim
    Windows crash durability for the directory entry beyond the atomic
    replacement and staged-data flush.
    """
    # Unsupported directory sync is distinct from a real durability failure.
    if not _platform.IS_POSIX:
        return
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        if exc.errno in (errno.EINVAL, errno.ENOTSUP, errno.ENOSYS):
            return
        raise
    try:
        try:
            os.fsync(fd)
        except OSError as exc:
            if exc.errno not in (errno.EINVAL, errno.ENOTSUP, errno.ENOSYS):
                raise
    finally:
        os.close(fd)


def _verify_immutable(path: Path, data: bytes) -> None:
    """Accept a concurrent or previous publication only on exact, safely readable bytes."""
    try:
        if safe_read(path.parent, path.name, len(data)) == data:
            return
    except LimitExceeded:
        pass  # Longer than the proposed content is also a conflict.
    raise Denied(f"Immutable object conflict: {path.name}")


def _sync_published_file_directory(path: Path) -> None:
    try:
        sync_dir(path)
    except OSError as exc:
        raise PublicationUncertain(
            "File is visible, but directory durability could not be confirmed; "
            "inspect before retrying"
        ) from exc


def atomic_write(path: Path, data: bytes, *, exclusive: bool = False,
                 mode: int = 0o600, durable: bool = True,
                 sync_directory: bool = True) -> None:
    """Publish only complete files.

    Staged data is fsynced on every host and replacement is atomic. On POSIX
    the containing directory is fsynced; Windows has no directory fsync here
    and therefore makes no power-loss guarantee for the new directory entry.
    Readers opened by _open_read (including read_json) retain a complete old
    generation across replacement; subsequent opens see the complete new one.
    Other Windows readers must also allow delete sharing. Sharing/permission
    failures propagate immediately, without retrying publication.
    exclusive=True never replaces existing content. Identical retries are safe
    and write no data: an existing destination holding the same bytes is left
    untouched, with only its directory entry synced.
    Create-only publication uses a no-replace rename, never a transient hard
    link: safe_read can validate the file immediately at the commit point.
    Unsupported native operations/filesystems fail closed without a fallback.
    durable=False keeps only atomic visibility: readers see a complete file,
    but nothing is synced, so a crash may lose it. Use it only for a
    disposable copy whose source is already durable.
    sync_directory=False keeps the staged data durable but leaves the
    directory entry unsynced: a caller publishing many entries in one
    directory syncs it once afterwards, before anything refers to them.
    A failed directory sync after visibility raises PublicationUncertain,
    an OSError subtype; inspect the destination before retrying.
    """
    mkdir(path.parent)
    if exclusive and path_present(path):
        _verify_immutable(path, data)
        # A concurrent creator may not have synced its rename yet.
        if durable and sync_directory:
            _sync_published_file_directory(path.parent)
        return
    fd, temporary = tempfile.mkstemp(prefix=ATOMIC_WRITE_TEMP_PREFIX, dir=path.parent)
    try:
        with contextlib.suppress(AttributeError, OSError, NotImplementedError):
            os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            if durable:
                os.fsync(stream.fileno())
        if exclusive:
            try:
                rename_exclusive(temporary, path)
            except FileExistsError:
                _verify_immutable(path, data)
        elif _platform.IS_WINDOWS:
            _replace_windows(temporary, path)
        else:
            os.replace(temporary, path)
        if durable and sync_directory:
            _sync_published_file_directory(path.parent)
    finally:
        with contextlib.suppress(FileNotFoundError, OSError):
            os.unlink(temporary)


def rename_exclusive(source: str | Path, destination: Path) -> None:
    """Atomically rename without replacing the destination; no fallback."""
    if _platform.IS_WINDOWS:
        os.rename(source, destination)  # Windows rename fails if the target exists.
    else:
        _rename_exclusive_posix(source, destination)


def _rename_exclusive_posix(source: str | Path, destination: Path) -> None:
    """Move a complete file without replacing any destination or adding a link.

    Linux renameat2(RENAME_NOREPLACE) and macOS renamex_np(RENAME_EXCL)
    provide the atomic create-only operation absent from Python's POSIX rename.
    No link/unlink fallback: readers reject multiply-linked files, and a crash
    between those operations would leave a permanently unreadable publication.
    """
    import ctypes

    source_bytes = os.fsencode(source)
    destination_bytes = os.fsencode(destination)
    # ctypes' c_char_p truncates at NUL, unlike os.rename/os.link which reject it.
    # Preserve the path API's rejection rather than renaming to an unintended prefix.
    if b"\0" in source_bytes or b"\0" in destination_bytes:
        raise ValueError("embedded null byte")
    libc = ctypes.CDLL(None, use_errno=True)
    try:
        if _platform.IS_LINUX:
            rename = libc.renameat2
            rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int,
                               ctypes.c_char_p, ctypes.c_uint]
            args = (-100, source_bytes, -100, destination_bytes, 1)
            # AT_FDCWD = -100; RENAME_NOREPLACE = 1 (Linux UAPI).
        elif _platform.IS_MACOS:
            rename = libc.renamex_np
            rename.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
            args = (source_bytes, destination_bytes, 4)
            # RENAME_EXCL = 0x00000004 (Darwin stdio.h).
        else:
            raise OSError(errno.ENOTSUP, "Atomic exclusive rename unavailable", destination)
    except AttributeError:
        raise OSError(errno.ENOSYS, "Atomic exclusive rename unavailable", destination) from None
    rename.restype = ctypes.c_int
    if rename(*args) != 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), destination)


def _replace_windows(source: str, destination: Path) -> None:
    """Replace a name while delete-sharing readers retain the old generation.

    Win32 FileRenameInfoEx uses FILE_RENAME_INFO's Flags union member, not
    the legacy ReplaceIfExists boolean. POSIX_SEMANTICS keeps existing target
    handles usable and makes the new file available immediately. Unsupported
    filesystems/Windows versions and sharing/access failures propagate; there
    is no weaker fallback or retry.

    API/ABI references (Microsoft Learn):
    /windows/win32/api/fileapi/nf-fileapi-setfileinformationbyhandle
    /windows/win32/api/winbase/ns-winbase-file_rename_info
    /windows-hardware/drivers/ddi/ntifs/ns-ntifs-_file_rename_information
    """
    import ctypes

    # Fixed-width Win32 types also make the buffer layout testable off Windows.
    dword = ctypes.c_uint32
    handle_type = ctypes.c_void_p

    class RenameInfo(ctypes.Structure):
        _fields_ = [("Flags", dword), ("RootDirectory", handle_type),
                    ("FileNameLength", dword), ("FileName", ctypes.c_uint16 * 1)]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateFileW.argtypes = (ctypes.c_wchar_p, dword, dword, handle_type,
                                  dword, dword, handle_type)
    kernel.CreateFileW.restype = handle_type
    kernel.SetFileInformationByHandle.argtypes = (handle_type, ctypes.c_int,
                                                  handle_type, dword)
    kernel.SetFileInformationByHandle.restype = ctypes.c_int
    kernel.CloseHandle.argtypes = (handle_type,)
    kernel.CloseHandle.restype = ctypes.c_int

    # RootDirectory=NULL requires a fully qualified name; length is UTF-16
    # bytes, excluding the trailing NUL (not Python characters or wchar size).
    name = os.path.abspath(destination).encode("utf-16-le")
    buffer = ctypes.create_string_buffer(ctypes.sizeof(RenameInfo) + len(name))
    info = RenameInfo.from_buffer(buffer)
    info.Flags = 0x1 | 0x2  # REPLACE_IF_EXISTS | POSIX_SEMANTICS
    info.FileNameLength = len(name)
    ctypes.memmove(ctypes.addressof(buffer) + RenameInfo.FileName.offset,
                   name, len(name))
    # DELETE access; READ | WRITE | DELETE sharing; OPEN_EXISTING;
    # FILE_ATTRIBUTE_NORMAL. No inheritable security attributes.
    handle = kernel.CreateFileW(source, 0x00010000, 0x1 | 0x2 | 0x4,
                                None, 3, 0x80, None)
    if handle == handle_type(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        # FILE_INFO_BY_HANDLE_CLASS.FileRenameInfoEx = 22.
        if not kernel.SetFileInformationByHandle(handle, 22, buffer,
                                                 ctypes.sizeof(buffer)):
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        kernel.CloseHandle(handle)


def _open_read(path: Path, *, nonblocking: bool = False) -> BinaryIO:
    """Open one generation, allowing atomic replacement while it is retained.

    Python's Windows CRT open omits FILE_SHARE_DELETE. Use a delete-sharing
    handle there so POSIX-semantics replacement need not wait for readers.
    This is for managed state, not the untrusted-path checks in safe_read.
    On POSIX, ``nonblocking=True`` opens with ``O_NONBLOCK`` so a FIFO (or
    other special file) never blocks before the caller validates the handle
    with ``fstat``; regular files are unaffected. The Windows handle always
    keeps ``FILE_SHARE_DELETE`` semantics regardless of ``nonblocking``.
    """
    if os.name != "nt":
        if not nonblocking:
            return path.open("rb")
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0))
        try:
            return os.fdopen(fd, "rb")
        except BaseException:
            os.close(fd)
            raise

    import ctypes
    import msvcrt
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateFileW.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                                  wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD,
                                  wintypes.HANDLE)
    kernel.CreateFileW.restype = wintypes.HANDLE
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    kernel.CloseHandle.restype = wintypes.BOOL
    # GENERIC_READ; FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
    # OPEN_EXISTING; FILE_ATTRIBUTE_NORMAL. No inheritable security attributes.
    handle = kernel.CreateFileW(str(path), 0x80000000, 0x1 | 0x2 | 0x4,
                                None, 3, 0x80, None)
    if handle == wintypes.HANDLE(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        fd = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
    except BaseException:
        kernel.CloseHandle(handle)
        raise
    # open_osfhandle transfers ownership to the CRT descriptor.
    try:
        return os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise


def read_bytes(path: Path) -> bytes:
    """Read one replaceable managed file generation in full, propagating errors."""
    with _open_read(path) as stream:
        return stream.read()


def write_json(path: Path, value: Any, *, exclusive: bool = False,
               durable: bool = True) -> None:
    atomic_write(path, canonical(value), exclusive=exclusive, durable=durable)


def read_json(path: Path, default: Any = None, *, max_bytes: int | None = None) -> Any:
    """Read a complete generation of atomically published managed JSON state.

    An overlapping atomic replacement returns a complete old or new generation.
    Missing paths return default; sharing, permission and decoding errors
    propagate. No polling or retry is hidden in this primitive.
    When ``max_bytes`` is given, never materialize more than that many bytes:
    larger files raise ``LimitExceeded`` before loading. Nonregular or
    hardlinked files and in-place changes during reading raise ``Denied``.
    Checks bind to the opened handle, not the replaceable path. The read keeps
    using :func:`_open_read`, so retained readers still observe a complete old
    generation across atomic replacement (including Windows delete sharing).
    The bounded path opens POSIX files with ``O_NONBLOCK`` so a FIFO never
    blocks before the ``fstat`` type check rejects it; the unbounded path
    keeps the historical blocking open.
    """
    if max_bytes is not None and (type(max_bytes) is not int or max_bytes < 0):
        raise ValueError("max_bytes must be an exact nonnegative integer")
    try:
        reader = (_open_read(path, nonblocking=True) if max_bytes is not None
                  else _open_read(path))
        with reader as stream:
            if max_bytes is None:
                raw = stream.read()
            else:
                before = os.fstat(stream.fileno())
                # A retained generation may already be unlinked by replacement.
                if not stat.S_ISREG(before.st_mode) or before.st_nlink not in (0, 1):
                    raise Denied("Only regular, non-hardlinked files are readable")
                if before.st_size > max_bytes:
                    raise LimitExceeded("File exceeds configured byte limit")
                # Read no more than the checked size (and hence max_bytes),
                # even if another writer grows the file in place.
                raw = stream.read(before.st_size)
                after = os.fstat(stream.fileno())
                identity = lambda info: (info.st_dev, info.st_ino, info.st_mode,
                                         info.st_size, info.st_mtime_ns)
                # Replacement may unlink this generation, changing nlink and
                # ctime without changing its contents. Do not stat the path:
                # it can already name a complete, different generation.
                if (identity(before) != identity(after)
                        or after.st_nlink not in (0, 1)
                        or after.st_nlink > before.st_nlink
                        or (after.st_nlink == before.st_nlink
                            and before.st_ctime_ns != after.st_ctime_ns)
                        or len(raw) != before.st_size):
                    raise Denied("File changed while reading")
        return loads_finite(raw)
    except FileNotFoundError:
        return default


# The local guard coordinates threads separately from kernel acquisition.
# Reservations and waiters keep the entry alive; queued writers block unrelated
# local readers, while existing shared owners may nest. Only successful
# acquisitions count as owners, and each condition wakes waiters for its path.
_LOCAL_GUARD = threading.Lock()


class _SharedOwner:
    def __init__(self, fd: int):
        self.fd = fd
        self.scopes = 1


class _LocalLock:
    def __init__(self):
        self.changed = threading.Condition(_LOCAL_GUARD)
        self.users = self.readers = 0
        self.owned_readers: dict[threading.Thread, _SharedOwner] = {}
        self.waiting_writers = 0
        self.writer_reserved = False
        self.owned_writer: int | None = None

    def leave(self, key: str) -> None:
        self.users -= 1
        if not self.users:
            del _LOCAL_LOCKS[key]


_LOCAL_LOCKS: dict[str, _LocalLock] = {}
_REUSED_LOCKS = contextvars.ContextVar("reuse_owned_locks", default=frozenset())
# Execution-local policy, never set by loading a config or constructing a project.
# New threads must bind their owning Config.runtime_policy() explicitly.
_LOCAL_BLOCKING_TIMEOUT = _platform.LOCK_TIMEOUT
_lock_timeout = contextvars.ContextVar("lock_timeout_seconds", default=None)
_lock_retry_interval_ms = contextvars.ContextVar(
    "lock_retry_interval_ms", default=_platform.LOCK_RETRY_INTERVAL_MS)


@contextlib.contextmanager
def lock_policy(seconds: float, *,
                retry_interval_ms: int = _platform.LOCK_RETRY_INTERVAL_MS) -> Iterator[None]:
    """Bind validated configuration for this execution, restoring it on exit."""
    token = _lock_timeout.set(seconds)
    retry_token = _lock_retry_interval_ms.set(retry_interval_ms)
    try:
        yield
    finally:
        _lock_timeout.reset(token)
        _lock_retry_interval_ms.reset(retry_token)


def lock_timeout() -> float:
    """The execution's lock wait policy in seconds, as used by :func:`lock`."""
    timeout = _lock_timeout.get()
    return _LOCAL_BLOCKING_TIMEOUT if timeout is None else timeout


def _local_key(path: Path) -> str:
    # Canonicalize through the filesystem so aliased paths (symlinked
    # parent, `.`/`..`, case variants on Windows) share one guard entry.
    # realpath resolves existing components; the lock file itself may not
    # exist yet, but its parent does (mkdir before acquire).
    return os.path.normcase(os.path.realpath(str(path)))


def _acquire_local(key: str, *, reader: threading.Thread | None, blocking: bool,
                   timeout: float) -> tuple[_LocalLock, _SharedOwner | None]:
    with _LOCAL_GUARD:
        local = _LOCAL_LOCKS.get(key)
        if local is None:
            _LOCAL_LOCKS[key] = local = _LocalLock()
        owner = local.owned_readers.get(reader) if reader is not None else None
        local.users += 1
        if reader is None:
            local.waiting_writers += 1

        def ready():
            if local.writer_reserved:
                return False
            if reader is None:
                return not local.readers
            return owner is not None or not local.waiting_writers

        admitted = False
        try:
            if reader is None:
                local.changed.notify_all()
            if not ready() and (not blocking or timeout <= 0 or not local.changed.wait_for(ready, timeout)):
                raise BlockingIOError("Already running")
            if reader is None:
                local.writer_reserved = True
            else:
                local.readers += 1
                if owner is not None:
                    owner.scopes += 1
            admitted = True
        except BaseException:
            local.leave(key)
            raise
        finally:
            if reader is None:
                local.waiting_writers -= 1
                if not admitted:
                    # Wake readers only after removing this failed writer's
                    # reservation, otherwise they wake and immediately wait again.
                    local.changed.notify_all()
        return local, owner


@contextlib.contextmanager
def reuse_owned_locks(paths) -> Iterator[None]:
    """Let synchronous maintenance reuse specific outer exclusive locks held by this thread.

    The caller keeps the enclosing lock contexts alive. Nested scopes extend
    the reusable set until they exit. Other paths and callers still acquire
    normally; losing ownership never grants an exemption.
    """
    token = _REUSED_LOCKS.set(_REUSED_LOCKS.get() | frozenset(paths))
    try:
        yield
    finally:
        _REUSED_LOCKS.reset(token)


def lock(path: Path, *, blocking: bool = True, create: bool = True) -> contextlib.AbstractContextManager[None]:
    """Hold the advisory lock exclusively until context exit or process death.

    All callers must use the same stable lock file; never unlink or replace it.
    New local readers wait behind queued writers to prevent reader barging.
    Each half (local, then kernel) uses the execution's lock timeout policy
    (default 30 s). Contention raises Busy; nonblocking acquires do not wait.
    With create=False, a missing lock raises FileNotFoundError without writes.
    """
    return _observed_lock(path, shared=False, blocking=blocking, create=create)


def shared_lock(path: Path, *, blocking: bool = True,
                create: bool = True) -> contextlib.AbstractContextManager[None]:
    """Hold the same lock as :func:`lock`, but allow other shared holders.

    Opens the lock file read-only and uses the same creation, timeout and Busy
    contract as :func:`lock`. An exclusive holder excludes all other holders.
    New local readers wait once a writer queues, but an existing reader thread
    reuses its OS lock until its last shared scope exits. This prevents local
    reader barging without promising cross-process FIFO fairness. Diagnostics
    omit kernel acquisition timing when reusing the lock.
    """
    return _observed_lock(path, shared=True, blocking=blocking, create=create)


def can_reuse_lock(path: Path) -> bool:
    """Only a scoped, still-owned exclusive lock can protect nested work."""
    if path not in _REUSED_LOCKS.get():
        return False
    key = _local_key(path)
    with _LOCAL_GUARD:
        local = _LOCAL_LOCKS.get(key)
        return local is not None and local.owned_writer == threading.get_ident()


@contextlib.contextmanager
def _observed_lock(path: Path, *, shared: bool, blocking: bool, create: bool) -> Iterator[None]:
    if not shared and can_reuse_lock(path):
        yield
        return
    timeout = lock_timeout()
    retry_interval_ms = _lock_retry_interval_ms.get()
    observation = lock_diagnostics.begin(path.name)
    try:
        with _lock(path, shared=shared, blocking=blocking, create=create, timeout=timeout,
                   retry_interval_ms=retry_interval_ms, observation=observation):
            yield
    except BaseException as exc:
        if observation is not None and observation.row["outcome"] == "success":
            observation.row["outcome"] = "busy" if isinstance(exc, Busy) else "error"
        raise
    finally:
        if observation is not None:
            observation.finish()


@contextlib.contextmanager
def _lock(path: Path, *, shared: bool, blocking: bool, create: bool, timeout: float,
          retry_interval_ms: int, observation) -> Iterator[None]:
    if create:
        mkdir(path.parent)
    key = _local_key(path)
    if observation is not None:
        observation.advance("local-acquire")
    reader = threading.current_thread() if shared else None
    try:
        local, owner = _acquire_local(key, reader=reader, blocking=blocking, timeout=timeout)
    except BlockingIOError:
        if observation is not None:
            observation.stop()
            observation.row["outcome"] = "blocking-io-error"
        raise Busy(f"Already running: {path.stem}") from None
    fd = None
    locked = owner is not None
    try:
        if owner is None:
            if observation is not None:
                observation.advance("open")
            flags = (os.O_CREAT if create else 0) | (os.O_RDONLY if shared else os.O_RDWR)
            flags |= getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(path, flags, 0o600)
        try:
            if owner is None:
                if observation is not None:
                    observation.advance("kernel-acquire")
                _platform.lock_fd(fd, shared=shared, blocking=blocking, timeout=timeout,
                                  retry_interval_ms=retry_interval_ms)
                locked = True
                with _LOCAL_GUARD:
                    if reader is not None:
                        owner = local.owned_readers[reader] = _SharedOwner(fd)
                    else:
                        local.owned_writer = threading.get_ident()
            if observation is not None:
                observation.advance("body")
            yield
        except BlockingIOError:
            if observation is not None:
                if not locked:
                    observation.stop()
                observation.row["outcome"] = "blocking-io-error"
            raise Busy(f"Already running: {path.stem}") from None
    finally:
        try:
            if owner is not None:
                # The OS lock belongs to the reader, not the first scope.
                # Keep the local reservation until after releasing the fd.
                with _LOCAL_GUARD:
                    owner.scopes -= 1
                    if owner.scopes:
                        fd = None
                    else:
                        del local.owned_readers[reader]
                        fd = owner.fd
            elif locked and not shared:
                with _LOCAL_GUARD:
                    local.owned_writer = None
            if fd is not None:
                try:
                    if locked:
                        with contextlib.suppress(Exception):
                            _platform.unlock_fd(fd)
                finally:
                    with contextlib.suppress(Exception):
                        os.close(fd)
        finally:
            with _LOCAL_GUARD:
                if shared:
                    local.readers -= 1
                else:
                    local.writer_reserved = False
                if not local.readers:
                    local.changed.notify_all()
                local.leave(key)
            if observation is not None:
                observation.stop()


def held(path: Path, *, exclusive: bool = True) -> bool:
    """Check successful kernel ownership in this process, not reservations.

    By default require exclusive ownership, so callers checking writer
    exclusion never accept a reader. Pass exclusive=False to include shared
    holders. An unreadable path reads as not held.
    """
    try:
        key = _local_key(path)
    except (OSError, ValueError):
        return False
    with _LOCAL_GUARD:
        local = _LOCAL_LOCKS.get(key)
        return local is not None and (local.owned_writer is not None
                                      or (not exclusive and bool(local.owned_readers)))


def publish_pointer(root: Path, pointer: dict, *, name: str = "latest.json") -> None:
    """Move a latest pointer only after the entry is complete.

    A failed run must never partially replace the previous published pointer.
    """
    write_json(root / name, pointer)


#: DOS device base names Windows reserves in every directory, regardless of
#: case or extension. A format rule, not operator policy.
_WINDOWS_RESERVED_NAMES = frozenset({
    "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$",
    "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
    "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    *(f"COM{digit}" for digit in "\u00b9\u00b2\u00b3"),
    *(f"LPT{digit}" for digit in "\u00b9\u00b2\u00b3"),
})


def _windows_reserved(part: str) -> bool:
    """True when a path component names a Windows DOS device.

    Windows matches the base name before the first dot without regard to case,
    so ``NUL``, ``nul.txt`` and ``CON.config.json`` all name devices.
    """
    return part.split(".", 1)[0].rstrip(" ").upper() in _WINDOWS_RESERVED_NAMES


def relative_parts(name: str) -> tuple[str, ...]:
    if not isinstance(name, str) or not name or "\x00" in name or "\\" in name:
        raise Denied("Invalid relative path")
    parts = tuple(name.split("/"))
    # A leading "/" yields an empty first component and a Windows drive needs
    # ":" in the second position (backslashes were refused above), so pathlib
    # runs only for the one shape it can still accept.
    if (name[1:2] == ":" and PureWindowsPath(name).drive) or any(p in ("", ".", "..") for p in parts):
        raise Denied("Path must be relative, without empty, '.' or '..' components")
    if _platform.IS_WINDOWS and any(':' in p or p.endswith((' ', '.')) or
            _windows_reserved(p) for p in parts):
        raise Denied("Path is not representable on Windows")
    return parts


def safe_read(root: Path, name: str, maximum: int) -> bytes:
    """Read a pinned regular file; refuse symlinks, specials and hardlinks.

    On POSIX this pins EVERY component with openat + O_NOFOLLOW, so a swap of
    a directory for a symlink between validation and open still fails. Where
    the OS lacks openat/dir_fd (Windows), a resolve-and-check fallback keeps
    the same Denied contract without claiming TOCTOU pinning.
    """
    return safe_read_info(root, name, maximum)[0]


def safe_read_info(root: Path, name: str, maximum: int) -> tuple[bytes, os.stat_result]:
    """Return bounded bytes and metadata from the same opened regular file.

    No retries; unstable reads raise Denied. POSIX pins path components;
    portable reads check reparse points and identity without claiming pinning.
    """
    parts = relative_parts(name)
    if _platform.HAS_OPENAT and _platform.HAS_DIR_FD:
        return _safe_read_openat(root, name, parts, maximum)
    return _safe_read_portable(root, name, parts, maximum)


def safe_read_stream(root: Path, name: str, maximum: int, consume):
    """Consume a pinned binary stream, checking opened-file identity afterwards.

    The consumer must bound its reads/allocations and read to EOF to prove a
    complete scan. It may seek within the same handle. No content proof is
    cached; before/after stat checks only detect instability during this call.
    Uses the same no-follow, regular/non-hardlinked checks as safe_read_info.
    """
    parts = relative_parts(name)
    reader = _safe_read_openat if _platform.HAS_OPENAT and _platform.HAS_DIR_FD else _safe_read_portable
    return reader(root, name, parts, maximum, consume=consume)[0]


class FileChanged(Denied):
    """A strict read lost its stable file generation."""


def _check_read_file(info):
    # Atomic replacement can unlink the pinned generation even before the
    # first fstat. Deny that read as unstable, not as a hardlink violation.
    if stat.S_ISREG(info.st_mode) and info.st_nlink == 0:
        raise FileChanged("File changed during open or read")
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise Denied("Only regular, non-hardlinked files are readable")


def _safe_read_openat(root: Path, name: str, parts: tuple[str, ...], maximum: int, consume=None) -> tuple[Any, os.stat_result]:
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW)
    try:
        for part in parts[:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC |
                            os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        file_fd = os.open(parts[-1], os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW |
                          os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(file_fd, "rb") as stream:
            before = os.fstat(stream.fileno())
            _check_read_file(before)
            if before.st_size > maximum:
                raise LimitExceeded("File exceeds configured byte limit")
            data = consume(stream) if consume is not None else _read_bounded(stream, maximum, before.st_size)
            after = os.fstat(stream.fileno())
            _check_read_file(after)
            if (consume is None and len(data) > maximum) or after.st_size > maximum:
                raise LimitExceeded("File grew past configured byte limit")
            if _file_identity(before) != _file_identity(after):
                raise FileChanged("File changed while reading; retry at a stable boundary")
            return data, after
    except OSError as exc:
        raise Denied(f"Unsafe or unavailable path: {name}") from exc
    finally:
        os.close(fd)


def _read_bounded(stream: BinaryIO, maximum: int, observed_size: int) -> bytes:
    """Read to EOF or maximum-plus-one without trusting a file's reported size.

    The initial request is sized from the observed file and Python's buffer
    size, not the configured cap. A short initial read is probed once; any
    continuation is then read in bounded buffer-sized chunks until EOF. The
    extra byte makes over-limit content observable without an unbounded read.
    """
    limit = maximum + 1
    first_size = min(limit, observed_size + 1, io.DEFAULT_BUFFER_SIZE)
    first = stream.read(first_size)
    if not first:
        return first
    data = bytearray(first)
    if len(first) < first_size:
        extra = stream.read(1)
        if not extra:
            return first
        data.extend(extra)
    while len(data) < limit:
        chunk = stream.read(min(limit - len(data), io.DEFAULT_BUFFER_SIZE))
        if not chunk:
            break
        data.extend(chunk)
    return bytes(data)


def _file_identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _same_file(first, second):
    """Cross-API identity check: path stat and handle stat source device,
    index and creation fields differently on Windows (host-dependent
    mismatches observed for freshly written files), so across APIs only
    mode/nlink/size/mtime bind. Same-handle pairs stay exact."""
    if os.name == "nt":
        # Windows path stat derives execute bits from the extension; a
        # handle has no filename. Keep the path bits for tree digests.
        key = lambda info: (info.st_mode & ~0o111, info.st_nlink, info.st_size, info.st_mtime_ns)
        return key(first) == key(second)
    return _file_identity(first) == _file_identity(second)


def local_file_digest(path: Path, info: os.stat_result, maximum: int) -> str:
    """Hash a reviewed local file against its lstat, including package hardlinks.

    Unlike workspace reads the parent is trusted. Bound even a growing file
    to the observed length plus one byte and require an exact read to EOF.
    """
    if not stat.S_ISREG(info.st_mode):
        raise Denied("Expected a regular file")
    if info.st_size > maximum:
        raise LimitExceeded("File exceeds byte limit")
    remaining = info.st_size
    sha = hashlib.sha256()
    with _open_read(path, nonblocking=True) as stream:
        before = os.fstat(stream.fileno())
        if not _same_file(info, before):
            raise FileChanged("File changed before reading")
        while chunk := stream.read(min(remaining + 1, 256 * 1024)):
            remaining -= len(chunk)
            if remaining < 0:
                raise FileChanged("File grew while reading")
            sha.update(chunk)
        if remaining or _file_identity(before) != _file_identity(os.fstat(stream.fileno())):
            raise FileChanged("File changed while reading")
    return sha.hexdigest()


def _check_read_components(root: Path, name: str, parts: tuple[str, ...]) -> Path:
    """Refuse symlink/reparse components before a portable managed read."""
    target = root.joinpath(*parts)
    current = root
    for part in ('', *parts):
        current = current / part
        info = current.lstat()
        if stat.S_ISLNK(info.st_mode) or getattr(info, 'st_file_attributes', 0) & 0x400:
            raise Denied(f"Unsafe or unavailable path: {name}")
    # Containment is lexical: relative_parts already forbids '..' and
    # absolute components, and the loop above refuses link components
    # under root. A resolve()-based comparison races atomic replacement
    # of intermediate directories and is asymmetric for Windows
    # extended-length prefixes, denying contained reads intermittently.
    contained = os.path.normcase(os.path.abspath(target))
    base = os.path.normcase(os.path.abspath(root))
    if contained != base and not contained.startswith(base.rstrip(os.sep) + os.sep):
        raise Denied(f"Unsafe or unavailable path: {name}")
    return target


def _safe_read_portable(root: Path, name: str, parts: tuple[str, ...], maximum: int, consume=None) -> tuple[Any, os.stat_result]:
    try:
        target = _check_read_components(root, name, parts)
        info = target.stat()
        _check_read_file(info)
        if info.st_size > maximum:
            raise LimitExceeded("File exceeds configured byte limit")
        with target.open('rb') as stream:
            before = os.fstat(stream.fileno())
            # The handle is the truth for type/link count; path stat already
            # screened these, but the binding check must use handle values.
            _check_read_file(before)
            if not _same_file(info, before):
                raise FileChanged("File changed before reading")
            data = consume(stream) if consume is not None else _read_bounded(stream, maximum, before.st_size)
            after = os.fstat(stream.fileno())
            _check_read_file(after)
        if (consume is None and len(data) > maximum) or after.st_size > maximum:
            raise LimitExceeded("File grew past configured byte limit")
        _check_read_components(root, name, parts)
        current = target.stat()
        _check_read_file(current)
        if _file_identity(before) != _file_identity(after) or not _same_file(after, current):
            raise FileChanged("File changed while reading; retry at a stable boundary")
        return data, after
    except (Denied, LimitExceeded):
        raise
    except OSError as exc:
        raise Denied(f"Unsafe or unavailable path: {name}") from exc


def managed_directory(root: Path, name: str, *, create=False) -> bool:
    """Check local state directories before inferring absence or creating children.

    False means missing, never linked or unreadable. This is a component
    check, not a pin; use managed reads and safe writes for the file itself.
    """
    path = root
    for part in ("", *relative_parts(name)):
        path /= part
        if create and part:
            path.mkdir(mode=0o700, exist_ok=True)
        try:
            info = path.lstat()
        except FileNotFoundError:
            if not create and part:
                return False
            raise
        if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
            raise Denied(f"Unsafe state directory: {name}")
    return True


def prepare_sqlite_path(root: Path, name: str) -> Path:
    """Create managed parents and reject linked SQLite files before opening.

    SQLite owns the database and its journal/WAL sidecars; each existing entry
    must be a single-link regular file. This is a pre-open path check, not a
    pin against concurrent privileged filesystem changes.
    """
    parts = relative_parts(name)
    parent = "/".join(parts[:-1])
    root = Path(root)
    if parent:
        managed_directory(root, parent, create=True)
    else:
        try:
            info = root.lstat()
        except OSError as exc:
            raise Denied("Unsafe or unavailable SQLite directory") from exc
        if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
            raise Denied("Unsafe SQLite directory")
    path = root.joinpath(*parts)
    for candidate in (path, *(Path(str(path) + suffix) for suffix in ("-journal", "-wal", "-shm"))):
        try:
            info = candidate.lstat()
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise Denied("Unsafe or unavailable SQLite file") from exc
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or getattr(info, "st_file_attributes", 0) & 0x400):
            raise Denied("Unsafe SQLite file")
    return path


def read_managed_json(root: Path, name: str, maximum: int) -> Any:
    """Decode one bounded managed record, rejecting ambiguous object keys."""
    return loads_finite(safe_read_managed(root, name, maximum), object_pairs_hook=unique_object)


def safe_read_managed(root: Path, name: str, maximum: int) -> bytes:
    """Read managed state without forbidding an overlapping atomic replace.

    POSIX keeps the openat-pinned path. On Windows the portable branch uses
    the delete-sharing handle from :func:`_open_read`, and validates only the
    opened generation; it deliberately does not re-stat the replaceable path
    after the read, which can already name the next generation. Symlink,
    reparse and regular/hardlink checks still happen before and on the handle.
    """
    parts = relative_parts(name)
    if _platform.HAS_OPENAT and _platform.HAS_DIR_FD:
        return safe_read_info(root, name, maximum)[0]
    try:
        target = _check_read_components(root, name, parts)
        with _open_read(target, nonblocking=True) as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                raise Denied("Only regular, non-hardlinked files are readable")
            if before.st_size > maximum:
                raise LimitExceeded("File exceeds configured byte limit")
            data = _read_bounded(stream, maximum, before.st_size)
            after = os.fstat(stream.fileno())
        if len(data) > maximum or after.st_size > maximum:
            raise LimitExceeded("File grew past configured byte limit")
        identity = lambda info: (info.st_dev, info.st_ino, info.st_mode,
                                 info.st_size, info.st_mtime_ns)
        # An overlapping replacement may unlink the opened generation, changing
        # nlink/ctime without changing the bytes read from this handle. Follow
        # read_json's handle-bound rule: allow removal, refuse a new link.
        if (identity(before) != identity(after) or after.st_nlink not in (0, 1)
                or after.st_nlink > before.st_nlink
                or (after.st_nlink == before.st_nlink
                    and before.st_ctime_ns != after.st_ctime_ns)
                or len(data) != before.st_size):
            raise Denied("File changed while reading; retry at a stable boundary")
        return data
    except (Denied, LimitExceeded):
        raise
    except OSError as exc:
        raise Denied(f"Unsafe or unavailable path: {name}") from exc


def safe_write(root: Path, name: str, data: bytes, *, replace_only: bool = False) -> None:
    """Atomically create-or-replace one regular file without creating parents.

    With replace_only, require a destination and keep its POSIX rwx bits,
    never set-id or sticky bits. Otherwise stage with private permissions.
    The destination must be an exact relative path under ``root`` (see
    :func:`relative_parts`): absolute paths, traversal, backslashes and
    ``.``/``..`` components are refused. Parent directories must already
    exist and no parent is created. Symlinked parents or targets,
    hardlinked or special existing destinations, and hardlinked results
    are refused. The write stages a temporary sibling and renames it, so
    a failed validation or write never partially replaces the destination;
    only complete bytes are published, followed by the platform directory sync
    where supported (POSIX; Windows adds no directory-flush guarantee). A sync
    failure after rename raises PublicationUncertain; inspect before retrying.

    On POSIX the parent chain is pinned with ``openat``/``O_NOFOLLOW`` so
    a swapped component fails instead of following it. Where the OS lacks
    ``openat``/``dir_fd`` (Windows) a resolve-and-check fallback keeps the
    same Denied contract without claiming TOCTOU pinning.
    """
    if not isinstance(data, (bytes, bytearray)):
        raise Denied("Only bytes are writable")
    parts = relative_parts(name)
    if _platform.HAS_OPENAT and _platform.HAS_DIR_FD:
        return _safe_write_openat(root, name, parts, bytes(data), replace_only)
    return _safe_write_portable(root, name, parts, bytes(data), replace_only)


def _safe_write_openat(root: Path, name: str, parts: tuple[str, ...], data: bytes,
                         replace_only: bool) -> None:
    import uuid as _uuid
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW)
    try:
        for part in parts[:-1]:
            try:
                child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC |
                                os.O_NOFOLLOW, dir_fd=fd)
            except OSError as exc:
                raise Denied(f"Unsafe or unavailable path: {name}") from exc
            os.close(fd)
            fd = child
        try:
            existing = os.lstat(parts[-1], dir_fd=fd)
        except FileNotFoundError:
            if replace_only:
                raise Denied("Edit destination disappeared") from None
            existing = None
        except OSError as exc:
            raise Denied(f"Unsafe or unavailable path: {name}") from exc
        if existing is not None:
            if stat.S_ISLNK(existing.st_mode):
                raise Denied(f"Unsafe or unavailable path: {name}")
            if not stat.S_ISREG(existing.st_mode) or existing.st_nlink != 1:
                raise Denied("Only regular, non-hardlinked files are writable")
        temporary = None
        temp_fd = None
        try:
            for _ in range(8):
                candidate = f".new-{_uuid.uuid4().hex}"
                try:
                    temp_fd = os.open(candidate, os.O_WRONLY | os.O_CREAT | os.O_EXCL |
                                     os.O_CLOEXEC | os.O_NOFOLLOW, 0o600, dir_fd=fd)
                except FileExistsError:
                    continue
                except OSError as exc:
                    raise Denied(f"Unsafe or unavailable path: {name}") from exc
                temporary = candidate
                break
            if temporary is None or temp_fd is None:
                raise Denied(f"Unsafe or unavailable path: {name}")
            try:
                view = memoryview(data)
                while view:
                    written = os.write(temp_fd, view)
                    if written == 0:
                        raise Denied("Unable to write complete file")
                    view = view[written:]
                if replace_only:
                    os.fchmod(temp_fd, existing.st_mode & 0o777)
                os.fsync(temp_fd)
                info = os.fstat(temp_fd)
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise Denied("Only regular, non-hardlinked files are writable")
            finally:
                os.close(temp_fd)
                temp_fd = None
            try:
                os.rename(temporary, parts[-1], src_dir_fd=fd, dst_dir_fd=fd)
            except OSError as exc:
                raise Denied(f"Unsafe or unavailable path: {name}") from exc
            try:
                os.fsync(fd)
            except OSError as exc:
                if exc.errno not in (errno.EINVAL, errno.ENOTSUP, errno.ENOSYS):
                    raise PublicationUncertain(
                        "File is visible, but directory durability could not be confirmed; "
                        "inspect before retrying"
                    ) from exc
            # The rename consumed the temporary name; do not unlink it.
            temporary = None
        finally:
            if temporary is not None:
                with contextlib.suppress(OSError):
                    os.unlink(temporary, dir_fd=fd)
    except PublicationUncertain:
        raise
    except (Denied, LimitExceeded):
        raise
    except OSError as exc:
        raise Denied(f"Unsafe or unavailable path: {name}") from exc
    finally:
        with contextlib.suppress(OSError):
            os.close(fd)


def _safe_write_portable(root: Path, name: str, parts: tuple[str, ...], data: bytes,
                         replace_only: bool) -> None:
    target = root.joinpath(*parts)
    parent = target.parent
    try:
        def check_components() -> None:
            current = root
            for part in ("", *parts):
                current = current / part
                try:
                    info = current.lstat()
                except FileNotFoundError:
                    # Only the final destination may be absent; every parent
                    # must already exist (no parent creation).
                    if current != target:
                        raise Denied(f"Unsafe or unavailable path: {name}")
                    continue
                if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
                    raise Denied(f"Unsafe or unavailable path: {name}")
            try:
                if not target.resolve().is_relative_to(root.resolve()):
                    raise Denied(f"Unsafe or unavailable path: {name}")
            except OSError as exc:
                raise Denied(f"Unsafe or unavailable path: {name}") from exc
        check_components()
        try:
            existing = target.lstat()
        except FileNotFoundError:
            if replace_only:
                raise Denied("Edit destination disappeared") from None
            existing = None
        if existing is not None:
            if stat.S_ISLNK(existing.st_mode):
                raise Denied(f"Unsafe or unavailable path: {name}")
            if not stat.S_ISREG(existing.st_mode):
                raise Denied("Only regular, non-hardlinked files are writable")
            if getattr(existing, "st_nlink", 1) != 1:
                raise Denied("Only regular, non-hardlinked files are writable")
        if not parent.is_dir() or parent.is_symlink():
            raise Denied(f"Unsafe or unavailable path: {name}")
        fd, temporary = tempfile.mkstemp(prefix=".new-", dir=parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                if replace_only and not _platform.IS_WINDOWS:
                    os.fchmod(fd, existing.st_mode & 0o777)
                os.fsync(stream.fileno())
            check_components()
            os.replace(temporary, target)
            temporary = None
            _sync_published_file_directory(parent)
        finally:
            if temporary is not None:
                with contextlib.suppress(FileNotFoundError, OSError):
                    os.unlink(temporary)
    except PublicationUncertain:
        raise
    except (Denied, LimitExceeded):
        raise
    except OSError as exc:
        raise Denied(f"Unsafe or unavailable path: {name}") from exc


def page(items, offset: int = 0, limit: int = 1000, *, maximum: int = PREVIEW_BYTES) -> dict:
    """Deterministic bounded list projection, offset is an index in sorted input.

    Schema: items/offset/next_offset/truncated. Byte bound applies to canonical
    item JSON. No retry or implicit continuation; caller explicitly pages.
    """
    selected = []
    used = 0
    for item in items[offset:offset + limit]:
        size = len(canonical(item))
        if used + size > maximum:
            break
        selected.append(item)
        used += size
    end = offset + len(selected)
    return {"items": selected, "offset": offset,
            "next_offset": end if end < len(items) else None, "truncated": end < len(items)}


def text_preview(value: str, maximum: int = 8192) -> tuple[str, bool]:
    """UTF-8 byte preview with explicit truncation; full evidence stays on disk."""
    raw = value.encode('utf-8')
    return raw[:maximum].decode('utf-8', 'ignore'), len(raw) > maximum


def record_lock(root: Path, *, blocking: bool = True):
    """Serialize writes to one project's records."""
    return lock(root / "locks" / "records.lock", blocking=blocking)
