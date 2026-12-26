"""Upstream-sync trusted argv adapter plus read-only ref injection.

Schema: operator-owned ``[vcs] command`` argv receives one JSON object on
stdin (``{"op": ...}``) and must print one JSON object on stdout.
Bounds: request canonical bytes <= ``max_bytes``; stdout capped at
``max_bytes`` via ``process.run``; at most 4096 refs; ref names 1-512 chars.
Other response field/count ceilings are Mizu-local parser bounds, not inferred
upstream provider guarantees; public tool formats and locally bounded
untrusted values are validated separately.
Trust: operator-owned host program only; never model-provided argv, never run
in the sandbox. Injected refs are external-untrusted until merged and
verified. Retry/cancellation: single invocation under ``timeout_seconds``;
no shell retry. Evidence: caller binds results to receipts/digests.
Failure: ``Denied`` on unconfigured adapter, oversize request, timeout,
oversize output, nonzero exit, malformed JSON, invalid refs, or unsafe paths.

Ref injection (host side only): ``inject_refs`` writes validated refs as
read-only files under the project-local harness store
``upstream-refs/*`` (a sibling of ``workspace/``, never inside the product
working tree, so product tooling never sees harness state). The
``files``/``read`` tools in deployments declaring ``[vcs]`` serve them read-only under the virtual prefix
``refs/remotes/upstream/*``. The workspace uses the same path as a reserved
namespace: captures omit entries there and reads refuse collisions. Sync
refreshes only the host-side store; it does not import or delete a workspace
copy.
"""
from __future__ import annotations

import os
import re
import stat
from pathlib import Path

from mizu.errors import Denied
from mizu.fs import atomic_write, relative_parts, safe_read
from mizu.kernel.drivers import exchange
from mizu.process import ADAPTER_DIAGNOSTIC_BYTES_DEFAULT, run

#: Virtual tool prefix for injected upstream refs. Model ``files``/``read``
#: paths use this prefix; on disk the store lives outside the product
#: working tree (see ``REF_STORE_NAME``) so harness state never appears
#: in the product tree.
REF_PREFIX_PATH = "refs/remotes/upstream"
#: On-disk harness store for injected refs: ``<project-root>/upstream-refs``,
#: a sibling of ``workspace/``. Never inside the product working tree.
REF_STORE_NAME = "upstream-refs"
#: Maximum refs per fetch/injection (matches the adapter shape bound).
MAX_REFS = 4096
#: Ref file content bound for reads (a hex sha plus newline is far smaller).
REF_CONTENT_MAX = 4096

SHA = re.compile(r"[0-9a-f]{40}([0-9a-f]{24})?\Z")

#: Forge-controlled strings are rendered into terminals and message bodies,
#: so terminal-escape and bidi controls must fail closed at ingestion (see
#: gh GHSA-crc3-h8v6-qh57). Forge names have no legitimate need for them.
_BIDI_CONTROLS = frozenset(
    "\u200b\u200c\u200d\u200e\u200f\u202a\u202b\u202c\u202d\u202e"
    "\u2066\u2067\u2068\u2069\ufeff"
)


def _reject_terminal_controls(value: str, message: str) -> None:
    """Reject C0/DEL/C1/bidi controls in forge-controlled text."""
    for char in value:
        code = ord(char)
        if code < 0x20 or code == 0x7F or 0x80 <= code <= 0x9F or char in _BIDI_CONTROLS:
            raise Denied(message)


def invoke(settings: dict, request: dict, *, cancel=lambda: False,
           before_invoke=None) -> dict:
    """Invoke the configured adapter once and return its JSON object.

    Schema: ``request`` is a JSON object with a string ``op`` field;
    the adapter must return a JSON object. Bounds: canonical request bytes
    and adapter stdout are each capped at ``max_bytes``; the call is bounded
    by ``timeout_seconds``. Trust: ``settings`` comes from operator config,
    not model output. Failure: ``Denied`` with a short reason; adapter
    output is capped at ``max_bytes`` (combined stdout+stderr via
    ``process.run``) so adapter chatter cannot blow the frame.
    Optional ``before_invoke`` runs once after request/configuration checks,
    immediately before dispatch. Its failure prevents dispatch; no retries.
    """
    command = settings.get("command", [])
    timeout = settings.get("timeout_seconds", 20)
    maximum = settings.get("max_bytes", 524288)
    if not command:
        raise Denied("Upstream sync is not configured")
    if not isinstance(request, dict) or not isinstance(request.get("op"), str) or not request["op"]:
        raise Denied("VCS adapter request must be an object with a nonempty op string")
    return exchange(run, command, request, source="VCS", timeout=timeout,
                    maximum=maximum, cancel=cancel, before_invoke=before_invoke,
                    diagnostic_bytes=settings.get("diagnostic_bytes", ADAPTER_DIAGNOSTIC_BYTES_DEFAULT))


def validate_refs(refs) -> dict:
    """Validate a ``{name: sha}`` mapping before injection.

    Schema: names are ``refs/remotes/upstream/``-relative paths (nonempty,
    at most 512 chars, no NUL/newlines/backslashes/colons, no empty/``.``/
    ``..`` components, no leading slash); shas are 40/64 lowercase hex.
    Bounds: at most 4096 entries. Failure: ``Denied``.
    """
    if not isinstance(refs, dict) or len(refs) > MAX_REFS:
        raise Denied("VCS adapter must return a refs object with at most 4096 entries")
    for name, sha in refs.items():
        _check_ref_name(name)
        relative_parts(name)  # Refuse platform-reserved paths before pruning.
        # A ref file cannot also be a directory. Reject the entire mapping
        # before injection prunes anything from the previous view.
        if any(name[:i] in refs for i, char in enumerate(name) if char == "/"):
            raise Denied("Conflicting VCS ref paths")
        if not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise Denied("Invalid VCS ref digest")
    return dict(refs)


def _check_ref_name(name) -> None:
    if not isinstance(name, str) or not name or len(name) > 512:
        raise Denied("Invalid VCS ref name")
    if "\\" in name or ":" in name:
        raise Denied("Invalid VCS ref name")
    _reject_terminal_controls(name, "Invalid VCS ref name")
    if name.startswith("/"):
        raise Denied("Invalid VCS ref name")
    if any(part in ("", ".", "..") for part in name.split("/")):
        raise Denied("Invalid VCS ref name")


def _store_base(project_root: Path) -> Path:
    """Return the on-disk harness ref store under a project root."""
    return project_root.joinpath(REF_STORE_NAME)


def reserved_path(path: str) -> bool:
    """Reserve the entire virtual namespace, including malformed ref names."""
    return path == REF_PREFIX_PATH or path.startswith(REF_PREFIX_PATH + "/")


def virtual_paths(root: Path):
    try:
        return (REF_PREFIX_PATH + "/" + name for name in list_refs(root))
    except OSError as exc:
        raise Denied(f"Upstream refs are unavailable: {exc}") from exc


def read_virtual(root: Path, workspace: Path, path: str) -> str:
    """Read only a reserved ref with no colliding workspace entry."""
    name = path.removeprefix(REF_PREFIX_PATH + "/")
    if name == path:
        raise Denied("Not an upstream ref path")
    _check_ref_name(name)
    # A link in any component is a collision, not permission to probe
    # the link target for the remaining suffix.
    target = workspace
    try:
        for part in relative_parts(path):
            target /= part
            info = target.lstat()
            if stat.S_ISLNK(info.st_mode) or _reparse(info):
                break
    except (FileNotFoundError, NotADirectoryError):
        pass
    except OSError as exc:
        raise Denied("Cannot check upstream ref collision") from exc
    else:
        raise Denied("Path collides with the reserved virtual upstream-ref prefix; "
                     f"relocate genuine files out of {REF_PREFIX_PATH}/")
    try:
        return read_ref(root, name)
    except OSError as exc:
        raise Denied(f"Upstream refs are unavailable: {exc}") from exc


def _clear_readonly_for_windows(path: Path) -> None:
    """Clear the read-only bit so Windows can replace/remove the file.

    POSIX unlink/replace succeeds on read-only files, but Windows refuses
    with PermissionError. Injected refs stay read-only otherwise; this only
    makes the pending replace/remove writable on Windows.
    """
    if os.name == "nt":
        if path.lstat().st_nlink != 1:
            raise Denied("Refusing to chmod a hardlinked upstream ref")
        os.chmod(path, 0o600)


def _reparse(info):
    return getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT


def _ensure_host_dir(path: Path) -> None:
    """Create a host-side directory level, refusing symlinks and files."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        path.mkdir(mode=0o755)
        return
    except OSError as exc:
        raise Denied(f"Cannot inject upstream refs: {exc}") from exc
    if stat.S_ISLNK(info.st_mode) or _reparse(info):
        raise Denied("Refusing to inject refs through a symlink")
    if not stat.S_ISDIR(info.st_mode):
        raise Denied("Upstream ref path is blocked by a non-directory")


def inject_refs(project_root: Path, refs: dict) -> dict:
    """Write validated refs as read-only files outside the working tree.

    Schema: ``refs`` is a ``{name: sha}`` mapping per ``validate_refs``;
    each ref lands at ``<project-root>/upstream-refs/<name>`` holding
    ``sha`` plus a newline with mode 0o444. The model-visible virtual
    path stays ``refs/remotes/upstream/<name>``. Before writing, stale
    files and unneeded empty directories are removed bottom-up so a
    fetch can refresh refs across file/directory namespace changes.
    The store root is preserved.
    Bounds: at most 4096 refs. Trust: host side only (daemon or granted
    writer sync); content stays external-untrusted. Retry/cancellation:
    single pass, no retry. Evidence: returned receipt names the prefix
    and count. Failure: ``Denied`` on invalid refs, symlink escape, or
    blocked paths.
    """
    validated = validate_refs(refs)
    if not project_root.is_dir() or project_root.is_symlink():
        raise Denied("Upstream refs require a real project directory")
    base = _store_base(project_root)
    _ensure_host_dir(base)
    wanted = set(validated)
    _prune_stale(base, wanted)
    for name in sorted(wanted):
        parent = base
        for part in name.split("/")[:-1]:
            parent = parent / part
            _ensure_host_dir(parent)
        target = base / name
        data = (validated[name] + "\n").encode()
        try:
            info = target.lstat()
        except FileNotFoundError:
            pass
        except OSError as exc:
            raise Denied(f"Cannot inject upstream refs: {exc}") from exc
        else:
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise Denied("Refusing to overwrite an unsafe upstream ref")
            if (stat.S_IMODE(info.st_mode) == 0o444 and info.st_size == len(data)
                    and safe_read(base, name, REF_CONTENT_MAX) == data):
                continue
            _clear_readonly_for_windows(target)
        atomic_write(target, data, mode=0o444)
        if os.name == "nt":  # atomic_write's fchmod is unavailable on Windows.
            target.chmod(0o444)
    try:
        have = set(list_refs(project_root))
    except OSError as exc:
        raise Denied(f"Cannot verify injected upstream refs: {exc}") from exc
    if have != wanted:
        raise Denied("Injected upstream refs do not match the validated set")
    return {"injected": len(validated), "prefix": REF_PREFIX_PATH,
            "trust": "external-untrusted"}


def _inventory(base: Path):
    """Require complete enumeration before pruning or claiming branch absence."""
    files, directories = [], []
    pending = [base]
    while pending:
        here = pending.pop()
        with os.scandir(here) as entries:
            for entry in entries:
                path = Path(entry.path)
                # DirEntry.stat may omit the link count on Windows.
                info = path.lstat()
                if _reparse(info):
                    raise Denied("Unsafe upstream ref path")
                if stat.S_ISDIR(info.st_mode):
                    pending.append(path)
                    directories.append(path)
                elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                    files.append(path.relative_to(base).as_posix())
                    if len(files) > MAX_REFS:
                        raise Denied("Too many injected upstream refs")
                else:
                    raise Denied("Unsafe upstream ref path")
    return files, directories


def _prune_stale(base: Path, wanted: set[str]) -> None:
    """Remove stale files and empty unneeded directories without following links."""
    needed_dirs = set()
    for name in wanted:
        parts = name.split("/")
        needed_dirs.update("/".join(parts[:i]) for i in range(1, len(parts)))
    try:
        files, directories = _inventory(base)
        for name in files:
            if name not in wanted:
                target = base / name
                _clear_readonly_for_windows(target)
                target.unlink()
        for here in reversed(directories):
            if here.relative_to(base).as_posix() not in needed_dirs:
                here.rmdir()
    except OSError as exc:
        raise Denied(f"Cannot prune upstream refs: {exc}") from exc


def list_refs(project_root: Path) -> list[str]:
    """Sorted ref names. Only a missing store means an empty initial view."""
    base = _store_base(project_root)
    try:
        info = base.lstat()
    except FileNotFoundError:
        return []
    if not stat.S_ISDIR(info.st_mode) or _reparse(info):
        raise Denied("Unsafe upstream ref store")
    names, _ = _inventory(base)
    for name in names:
        _check_ref_name(name)
    names.sort()
    return names


def read_ref(project_root: Path, name: str) -> str:
    """Read one injected ref sha as text (read-only model view helper).

    Schema: ``name`` validated per ``_check_ref_name``; content must be a
    40/64 lowercase hex sha (trailing newline tolerated). Bounds: file
    capped at 4096 bytes via ``safe_read`` (no symlinks/hardlinks).
    Failure: ``Denied`` on bad names, unsafe paths, or malformed content.
    """
    _check_ref_name(name)
    data = safe_read(project_root, REF_STORE_NAME + "/" + name, REF_CONTENT_MAX)
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise Denied("Invalid upstream ref content") from exc
    if not SHA.fullmatch(text.strip()):
        raise Denied("Invalid upstream ref content")
    return text.strip()


def check_branch(branch: str) -> str:
    """Validate a publish/read branch name (same rules as ref names)."""
    _check_ref_name(branch)
    if len(branch) > 256:
        raise Denied("Invalid VCS branch name")
    return branch


def _short_branch_name(name: str) -> str:
    """Return the short branch name for a short or ``refs/heads/`` ref."""
    return name[len("refs/heads/"):] if name.startswith("refs/heads/") else name
