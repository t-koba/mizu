"""Single OS abstraction for Mizu. All platform differences live here.

Operation (isolated work, scheduled services) runs on Linux, macOS and
Windows through one portable mechanism each: isolated commands execute in a
Linux OCI container via the configured runtime (`podman` or `docker`), and
schedules render to the platform's own service manager (systemd user units,
launchd plists, Task Scheduler XML). The container interior is always Linux,
so in-container probes stay identical; only host-side spellings differ.

Callers query capabilities and directories here instead of branching on
sys.platform themselves. This keeps per-environment divergence to one module
plus thin per-platform text emitters in services.py.
"""
from __future__ import annotations

import contextlib
import contextvars
import errno
import os
import socketserver as _socketserver
import subprocess
import sys
import time
from pathlib import Path

SYSTEM = {"linux": "linux", "darwin": "macos"}.get(sys.platform, "windows" if os.name == "nt" else sys.platform)

IS_LINUX = SYSTEM == "linux"
IS_MACOS = SYSTEM == "macos"
IS_WINDOWS = SYSTEM == "windows" or os.name == "nt"
IS_POSIX = os.name == "posix"

try:
    import fcntl as _fcntl
except ImportError:  # Windows uses LockFileEx instead.
    _fcntl = None

try:
    import msvcrt as _msvcrt
except ImportError:  # POSIX has no msvcrt.
    _msvcrt = None

HAS_FLOCK = _fcntl is not None
HAS_MSVCRT_LOCK = _msvcrt is not None

#: Unix-socket servers exist where the interpreter serves them (POSIX).
#: Runners without them (Windows) get a loopback TCP bridge instead, with
#: the same per-run token, framing and bounds (see mizu.bridge).
HAS_UNIX_SOCKET_SERVER = hasattr(_socketserver, "UnixStreamServer")

# Strict openat-style reads need O_NOFOLLOW + O_DIRECTORY + dir_fd, which only
# POSIX provides. Windows uses a best-effort resolve-and-check fallback that
# preserves the Denied-on-symlink contract without claiming TOCTOU pinning.
HAS_OPENAT = (
    IS_POSIX
    and hasattr(os, "O_NOFOLLOW")
    and hasattr(os, "O_DIRECTORY")
    and hasattr(os, "open")  # always true; keeps the capability explicit
)

try:
    _HAS_DIR_FD = os.supports_dir_fd is not None and len(os.supports_dir_fd) > 0  # type: ignore[attr-defined]
except AttributeError:
    _HAS_DIR_FD = IS_POSIX

HAS_DIR_FD = bool(_HAS_DIR_FD) and IS_POSIX


def is_root() -> bool:
    """Portable privilege check. Windows has no geteuid; treat as non-root."""
    geteuid = getattr(os, "geteuid", None)
    if geteuid is not None:
        with contextlib.suppress(OSError, AttributeError):
            return geteuid() == 0
    return False


def uid_gid() -> tuple[int, int] | None:
    """Current (uid, gid) on POSIX, None where the concept does not exist."""
    getuid, getgid = getattr(os, "getuid", None), getattr(os, "getgid", None)
    if getuid is None or getgid is None:
        return None
    with contextlib.suppress(OSError, AttributeError):
        return (getuid(), getgid())
    return None


def config_home() -> Path:
    """Portable config base: XDG_CONFIG_HOME, then APPDATA on Windows, else ~/.config."""
    override = os.environ.get("XDG_CONFIG_HOME")
    if override:
        return Path(override)
    if IS_WINDOWS:
        appdata = os.environ.get("APPDATA")
        if appdata:
            return Path(appdata)
    return Path.home() / ".config"


def default_config_file() -> Path:
    return config_home() / "mizu" / "config.toml"


def container_user() -> str:
    """`uid:gid` for container `--user`. Windows has no uids; use a fixed
    non-root pair so the non-root probe holds on every host."""
    ids = uid_gid()
    if ids is not None:
        return f"{ids[0]}:{ids[1]}"
    return "1000:1000"


def service_dir(system: str | None = None) -> Path:
    """Default service definition directory for a platform."""
    name = system or SYSTEM
    if name == "macos":
        return Path.home() / "Library" / "LaunchAgents"
    if name == "windows":
        return config_home() / "mizu" / "tasks"
    if name != "linux":
        raise ValueError(f"Unsupported service platform: {name}")
    return config_home() / "systemd" / "user"


def set_umask() -> None:
    """Restrictive creation mask where supported; no-op on Windows."""
    umask = getattr(os, "umask", None)
    if umask is not None:
        with contextlib.suppress(OSError, AttributeError, NotImplementedError):
            umask(0o077)


def secure_chmod(path: Path, mode: int) -> None:
    """chmod on POSIX; best-effort on Windows where ACLs differ.

    Production permission guarantees (0600 credentials, 0700 dirs, 0600
    sockets) hold on Linux/macOS. On Windows the call is attempted and
    OSError is suppressed: callers must not treat Windows ACLs as equivalent.
    """
    if IS_WINDOWS:
        with contextlib.suppress(OSError, AttributeError, NotImplementedError):
            os.chmod(path, mode)
        return
    os.chmod(path, mode)


#: Default operator policy for each blocking lock-acquisition half.
#: [limits].lock_timeout_seconds owns overrides; standalone primitives use 30 s.
LOCK_TIMEOUT = 30
#: Host/load policy for kernel probes; standalone calls retain the 50-ms default.
#: [limits].lock_retry_interval_ms owns execution-local overrides.
LOCK_RETRY_INTERVAL_MS = 50


def _windows_file_lock(fd: int, *, flags: int | None) -> None:
    import ctypes
    from ctypes import wintypes

    class Overlapped(ctypes.Structure):
        _fields_ = [("Internal", ctypes.c_size_t), ("InternalHigh", ctypes.c_size_t),
                    ("Offset", ctypes.c_uint32), ("OffsetHigh", ctypes.c_uint32),
                    ("hEvent", wintypes.HANDLE)]

    # Lock the first byte in either mode, even on an empty file. LockFileEx
    # supports actual shared ranges (unlike the CRT's LK_*R* modes).
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    handle = _msvcrt.get_osfhandle(fd)
    overlapped = ctypes.byref(Overlapped())
    range_types = (wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID)
    if flags is None:
        kernel.UnlockFileEx.argtypes = (wintypes.HANDLE, wintypes.DWORD, *range_types)
        kernel.UnlockFileEx.restype = wintypes.BOOL
        if kernel.UnlockFileEx(handle, 0, 1, 0, overlapped):
            return
    else:
        kernel.LockFileEx.argtypes = (wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD, *range_types)
        kernel.LockFileEx.restype = wintypes.BOOL
        if kernel.LockFileEx(handle, flags, 0, 1, 0, overlapped):
            return
    error = ctypes.get_last_error()
    if flags is not None and error == 33:  # ERROR_LOCK_VIOLATION
        raise BlockingIOError(errno.EAGAIN, "Lock contention")
    raise ctypes.WinError(error)


def lock_fd(fd: int, *, blocking: bool = True, shared: bool = False,
            timeout: float | None = None,
            retry_interval_ms: int = LOCK_RETRY_INTERVAL_MS) -> bool:
    """Acquire an advisory lock on an open fd; return True on success.

    Uses flock on POSIX and LockFileEx at byte zero on Windows (for
    synchronous file handles). Contention raises BlockingIOError; other OS
    errors propagate, including absent support.
    Nonblocking acquires probe once without waiting. Blocking acquires probe
    immediately, even at timeout 0, then retry at the configured cadence
    (default 50 ms) until the deadline (default 30 s). Sleeps are clipped to
    the remaining time, and no retry starts at or after the deadline.
    The kernel releases the lock when the owning fd closes or the process dies.
    """
    if _fcntl is None and _msvcrt is None:
        raise OSError("No file-locking primitive on this platform")
    timeout = LOCK_TIMEOUT if timeout is None else timeout
    deadline = time.monotonic() + timeout if blocking else None
    while True:
        try:
            if _fcntl is not None:
                mode = _fcntl.LOCK_SH if shared else _fcntl.LOCK_EX
                try:
                    _fcntl.flock(fd, mode | _fcntl.LOCK_NB)
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN):
                        raise
                    raise BlockingIOError(errno.EAGAIN, "Lock contention") from exc
            else:
                # LOCKFILE_FAIL_IMMEDIATELY, plus LOCKFILE_EXCLUSIVE_LOCK for writers.
                _windows_file_lock(fd, flags=0x1 if shared else 0x3)
            return True
        except BlockingIOError:
            if deadline is None:
                raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(retry_interval_ms / 1000, remaining))
            if time.monotonic() >= deadline:
                raise


def unlock_fd(fd: int) -> None:
    with contextlib.suppress(OSError):
        if _fcntl is not None:
            _fcntl.flock(fd, _fcntl.LOCK_UN)
        elif _msvcrt is not None:
            _windows_file_lock(fd, flags=None)


def popen_kwargs() -> dict:
    """Portable detached-spawn arguments for subprocess.Popen.

    POSIX uses start_new_session (setsid) so terminate() can signal the whole
    group. Windows has no setsid; CREATE_NEW_PROCESS_GROUP detaches similarly.
    """
    if IS_POSIX:
        return {"start_new_session": True, "close_fds": True}
    flags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    kwargs: dict = {"close_fds": True}
    if flags:
        kwargs["creationflags"] = flags
    return kwargs



#: Reap bound for a process that failed secured startup: matches the
#: reap bound in terminate_process, never a knob.
_SPAWN_REAP_TIMEOUT = 5.0


def _reap_half_started(process: "subprocess.Popen") -> None:
    """Kill and reap a process that failed secured startup.

    A half-started process must never outlive its failed launch, and its
    cleanup must never mask the launch error: kill, reap under a fixed
    bound, and suppress only lookup/timeout noise. Failure: never raises.
    """
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        process.kill()
    with contextlib.suppress(subprocess.TimeoutExpired, OSError):
        process.wait(timeout=_SPAWN_REAP_TIMEOUT)


def spawn(argv, *, track_group=False, **kwargs):
    """Spawn a bounded process tree. Windows starts suspended until assigned
    to a kill-on-close Job Object; failure terminates before model code runs.
    POSIX uses the process session selected by popen_kwargs(). Set track_group
    for drivers requiring process_group_absent proof after termination.
    """
    if not IS_WINDOWS:
        return subprocess.Popen(argv, **kwargs)
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = (ctypes.c_void_p, wintypes.LPCWSTR)
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes = (wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD)
    kernel.AssignProcessToJobObject.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    class BASIC(ctypes.Structure):
        _fields_ = [("ProcessTime", ctypes.c_int64), ("JobTime", ctypes.c_int64),
                    ("Flags", wintypes.DWORD), ("Min", ctypes.c_size_t), ("Max", ctypes.c_size_t),
                    ("Active", wintypes.DWORD), ("Affinity", ctypes.c_size_t),
                    ("Priority", wintypes.DWORD), ("Scheduling", wintypes.DWORD)]
    class IO(ctypes.Structure):
        _fields_ = [(n, ctypes.c_uint64) for n in ("ReadOps", "WriteOps", "OtherOps", "ReadBytes", "WriteBytes", "OtherBytes")]
    class EXTENDED(ctypes.Structure):
        _fields_ = [("Basic", BASIC), ("IO", IO), ("ProcessMemory", ctypes.c_size_t),
                    ("JobMemory", ctypes.c_size_t), ("PeakProcess", ctypes.c_size_t), ("PeakJob", ctypes.c_size_t)]
    job = kernel.CreateJobObjectW(None, None)
    if not job:
        raise ctypes.WinError(ctypes.get_last_error())
    process = None
    try:
        info = EXTENDED()
        info.Basic.Flags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        if not kernel.SetInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info)):
            raise ctypes.WinError(ctypes.get_last_error())
        kwargs["creationflags"] = kwargs.get("creationflags", 0) | 0x4  # CREATE_SUSPENDED
        process = subprocess.Popen(argv, **kwargs)
        if not kernel.AssignProcessToJobObject(job, wintypes.HANDLE(int(process._handle))):
            raise ctypes.WinError(ctypes.get_last_error())
        # Popen closes the primary thread handle. Enumerate the suspended
        # process's threads and resume with the documented Win32 API.
        class THREADENTRY(ctypes.Structure):
            _fields_ = [("size", wintypes.DWORD), ("usage", wintypes.DWORD),
                        ("tid", wintypes.DWORD), ("pid", wintypes.DWORD),
                        ("priority", wintypes.LONG), ("delta", wintypes.LONG),
                        ("flags", wintypes.DWORD)]
        kernel.CreateToolhelp32Snapshot.argtypes = (wintypes.DWORD, wintypes.DWORD)
        kernel.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
        kernel.Thread32First.argtypes = (wintypes.HANDLE, ctypes.POINTER(THREADENTRY))
        kernel.Thread32Next.argtypes = (wintypes.HANDLE, ctypes.POINTER(THREADENTRY))
        kernel.OpenThread.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        kernel.OpenThread.restype = wintypes.HANDLE
        kernel.ResumeThread.argtypes = (wintypes.HANDLE,)
        kernel.ResumeThread.restype = wintypes.DWORD
        snapshot = kernel.CreateToolhelp32Snapshot(0x4, 0)  # TH32CS_SNAPTHREAD
        if snapshot == wintypes.HANDLE(-1).value:
            raise ctypes.WinError(ctypes.get_last_error())
        resumed = False
        try:
            entry = THREADENTRY()
            entry.size = ctypes.sizeof(entry)
            found = kernel.Thread32First(snapshot, ctypes.byref(entry))
            while found:
                if entry.pid == process.pid:
                    thread = kernel.OpenThread(0x2, False, entry.tid)  # THREAD_SUSPEND_RESUME
                    if not thread:
                        raise ctypes.WinError(ctypes.get_last_error())
                    try:
                        if kernel.ResumeThread(thread) == 0xffffffff:
                            raise ctypes.WinError(ctypes.get_last_error())
                        resumed = True
                    finally:
                        kernel.CloseHandle(thread)
                found = kernel.Thread32Next(snapshot, ctypes.byref(entry))
            if not resumed:
                raise OSError("No suspended process thread found")
        finally:
            kernel.CloseHandle(snapshot)
        if track_group:
            process._mizu_job_empty = False
        process._mizu_job = job
        return process
    except BaseException:
        if process is not None:
            _reap_half_started(process)
        kernel.CloseHandle(job)
        raise


def process_group_absent(process) -> bool:
    """Require native group evidence; leader exit alone is not handback."""
    if IS_WINDOWS:
        return getattr(process, "_mizu_job_empty", False) is True
    pid = process.pid
    if not hasattr(os, "killpg") or type(pid) is not int or pid <= 1:
        return False
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    return False


def _stop_driver_job(kernel, job, deadline):
    """Stop and observe the private Windows job before its last handle closes."""
    import ctypes
    from ctypes import wintypes

    # JOBOBJECT_BASIC_ACCOUNTING_INFORMATION (winnt.h).
    class Accounting(ctypes.Structure):
        _fields_ = [("times", ctypes.c_int64 * 4), ("faults", wintypes.DWORD),
                    ("total", wintypes.DWORD), ("active", wintypes.DWORD),
                    ("terminated", wintypes.DWORD)]

    kernel.TerminateJobObject.argtypes = (wintypes.HANDLE, wintypes.UINT)
    kernel.QueryInformationJobObject.argtypes = (wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p,
                                                 wintypes.DWORD, ctypes.POINTER(wintypes.DWORD))
    stopping = False
    info = Accounting()
    size = ctypes.sizeof(info)
    returned = wintypes.DWORD()
    while True:
        # JobObjectBasicAccountingInformation = 1. The job is unnamed, with
        # no inheritable handle or further assignments after suspended spawn.
        if not kernel.QueryInformationJobObject(job, 1, ctypes.byref(info), size, ctypes.byref(returned)):
            return False
        if returned.value != size or not info.total:
            return False
        if not info.active:
            return True
        if not stopping:
            if not kernel.TerminateJobObject(job, 1):
                return False
            stopping = True
            continue
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(.01, remaining))


def terminate_process(process: "subprocess.Popen", grace: float = 1.0, *, group: bool = True) -> None:
    """Signal a spawned group (or only its process) on POSIX, terminate/kill on Windows.

    Schema/bounds: SIGTERM, wait `grace`, SIGKILL, wait up to 5s.
    Trust: local process only. Tracked Windows jobs retain a positive
    empty-group observation only on a complete query and handle close.
    Failure: suppresses lookup/permission errors; never raises for dead PIDs.
    """
    import signal as _signal

    killpg = getattr(os, "killpg", None)
    if killpg is not None:
        send = (lambda sig: killpg(process.pid, sig)) if group else process.send_signal
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            send(_signal.SIGTERM)
        if process.poll() is None:
            try:
                process.wait(timeout=grace)
            except subprocess.TimeoutExpired:
                pass
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            send(_signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            process.wait(timeout=.2 if grace == 0 else 5)
        return
    job = getattr(process, "_mizu_job", None)
    if job is not None:
        import ctypes
        from ctypes import wintypes
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
        deadline = time.monotonic() + (.2 if grace == 0 else 5)
        tracked = hasattr(process, "_mizu_job_empty")
        try:
            empty = tracked and _stop_driver_job(kernel, job, deadline)
        finally:
            # Kill-on-close remains the fallback even on a failed query.
            if not kernel.CloseHandle(job):
                raise ctypes.WinError(ctypes.get_last_error())
            process._mizu_job = None
        if tracked:
            process._mizu_job_empty = empty
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(timeout=max(0, deadline - time.monotonic()))
        return
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        process.terminate()
    if process.poll() is None:
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            pass
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        process.kill()
    with contextlib.suppress(subprocess.TimeoutExpired, OSError):
        process.wait(timeout=.2 if grace == 0 else 5)


def credentials_owner_ok(path: Path) -> bool:
    """Strict owner/mode check on POSIX; symlink refusal plus best-effort on Windows."""
    if path.is_symlink():
        return False
    if IS_WINDOWS:
        # Windows ACLs have no uid/mode bits; refuse symlinks and accept the
        # file itself. Production secrecy still requires a Linux host.
        return True
    try:
        info = path.stat()
    except OSError:
        return False
    if info.st_mode & 0o077:
        return False
    ids = uid_gid()
    if ids is not None and info.st_uid != ids[0]:
        return False
    return True


def prepare_pipe(stream) -> None:
    """POSIX polling pipes; Windows read readiness is queried explicitly."""
    if IS_POSIX:
        os.set_blocking(stream.fileno(), False)


# Host/load policy default; Config.runtime_policy binds the operator value.
PIPE_POLL_INTERVAL_MS = 100
_PIPE_POLL_INTERVAL = contextvars.ContextVar("pipe_poll_interval", default=PIPE_POLL_INTERVAL_MS / 1000)


def current_pipe_poll_interval() -> float:
    """Current execution's POSIX idle wait, in seconds; capture before threading."""
    return _PIPE_POLL_INTERVAL.get()


@contextlib.contextmanager
def pipe_poll_policy(interval_ms: int = PIPE_POLL_INTERVAL_MS):
    """Bind an execution-local idle quantum; restore it on exit, including errors."""
    token = _PIPE_POLL_INTERVAL.set(interval_ms / 1000)
    try:
        yield
    finally:
        _PIPE_POLL_INTERVAL.reset(token)


def wait_pipe(stream, stop, timeout=None) -> bool:
    """Wait for POSIX readiness using the current policy or explicit seconds.

    The standalone default is 100 ms; configured policy trades idle wakeups
    against cancellation latency (1–500 ms). Readiness and EOF wake immediately.
    Threads must capture/pass their owner's interval: ContextVars do not flow
    into new threads. Windows retains its nonblocking PeekNamedPipe path.
    """
    if stop.is_set():
        return False
    if IS_POSIX:
        import select
        poller = select.poll()
        poller.register(stream, select.POLLIN)
        return bool(poller.poll((current_pipe_poll_interval() if timeout is None else timeout) * 1000))
    return True


def read_pipe(stream, maximum: int) -> bytes:
    """Read available raw pipe bytes, b'' on EOF, BlockingIOError if idle."""
    if IS_WINDOWS:
        import ctypes
        from ctypes import wintypes
        available = wintypes.DWORD()
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.PeekNamedPipe.argtypes = (wintypes.HANDLE, wintypes.LPVOID, wintypes.DWORD,
                                        wintypes.LPVOID, ctypes.POINTER(wintypes.DWORD), wintypes.LPVOID)
        handle = _msvcrt.get_osfhandle(stream.fileno())
        if not kernel.PeekNamedPipe(handle, None, 0, None, ctypes.byref(available), None):
            error = ctypes.get_last_error()
            if error in (109, 232):
                return b""
            raise ctypes.WinError(error)
        if not available.value:
            raise BlockingIOError("Pipe has no available data")
        maximum = min(maximum, available.value)
    return os.read(stream.fileno(), maximum)


def cancel_pipe_io(thread) -> None:
    """Cancel an owned Windows synchronous pipe operation before fd close."""
    if not IS_WINDOWS or not thread.is_alive():
        return
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenThread.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    kernel.OpenThread.restype = wintypes.HANDLE
    kernel.CancelSynchronousIo.argtypes = (wintypes.HANDLE,)
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    handle = kernel.OpenThread(0x0001, False, thread.native_id)  # THREAD_TERMINATE
    if not handle:
        # The thread can exit between is_alive and OpenThread.
        if not thread.is_alive():
            return
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        if not kernel.CancelSynchronousIo(handle) and ctypes.get_last_error() != 1168:
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        kernel.CloseHandle(handle)
