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
``files``/``read`` tools serve them read-only under the virtual prefix
``refs/remotes/upstream/*``. The workspace uses the same path as a reserved
namespace: captures omit entries there and reads refuse collisions. Sync
refreshes only the host-side store; it does not import or delete a workspace
copy.
"""
from __future__ import annotations

import errno
import json
import os
import re
import stat
from pathlib import Path

from .errors import Denied
from .fs import atomic_write, canonical, safe_read
from .process import (
    ADAPTER_DIAGNOSTIC_BYTES_DEFAULT, adapter_failure_diagnostic,
    run,
)

#: Virtual tool prefix for injected upstream refs. Model ``files``/``read``
#: paths use this prefix; on disk the store lives outside the product
#: working tree (see ``REF_STORE_NAME``) so harness state never appears
#: in the product tree. ``REF_PREFIX`` is kept for the virtual path and
#: the reserved-prefix rule used by snapshot capture and workspace reads.
REF_PREFIX = ("refs", "remotes", "upstream")
REF_PREFIX_PATH = "/".join(REF_PREFIX)
#: On-disk harness store for injected refs: ``<project-root>/upstream-refs``,
#: a sibling of ``workspace/``. Never inside the product working tree.
REF_STORE_NAME = "upstream-refs"
#: Maximum refs per fetch/injection (matches the adapter shape bound).
MAX_REFS = 4096
#: Ref file content bound for reads (a hex sha plus newline is far smaller).
REF_CONTENT_MAX = 4096

_SHA = re.compile(r"[0-9a-f]{40}([0-9a-f]{24})?\Z")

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
    try:
        payload = canonical(request)
    except (TypeError, ValueError) as exc:
        raise Denied("VCS adapter request is not JSON-serializable") from exc
    if len(payload) > maximum:
        raise Denied("VCS adapter request exceeds byte limit")
    if before_invoke is not None:
        if not callable(before_invoke):
            raise Denied("Invalid VCS dispatch guard")
        before_invoke()
    result = run(list(command), timeout=timeout, maximum=maximum,
                 input_data=payload + b"\n", cancel=cancel)
    if result.reason == "timeout":
        raise Denied("Configured VCS program timed out")
    if result.reason == "output_limit":
        raise Denied("VCS adapter response exceeds byte limit")
    if result.exit_code != 0 or result.reason != "exited":
        diagnostic = adapter_failure_diagnostic(
            result, source="VCS", maximum_bytes=settings.get(
                "diagnostic_bytes", ADAPTER_DIAGNOSTIC_BYTES_DEFAULT))
        raise Denied(f"Configured VCS program failed ({result.reason}){diagnostic}")
    try:
        data = json.loads(result.stdout)
    except (ValueError, RecursionError) as exc:
        raise Denied("VCS adapter must return a JSON object") from exc
    if not isinstance(data, dict):
        raise Denied("VCS adapter must return a JSON object")
    return data


def validate_refs(refs) -> dict:
    """Validate a ``{name: sha}`` mapping shared by fetch and injection.

    Schema: names are ``refs/remotes/upstream/``-relative paths (nonempty,
    at most 512 chars, no NUL/newlines/backslashes/colons, no empty/``.``/
    ``..`` components, no leading slash); shas are 40/64 lowercase hex.
    Bounds: at most 4096 entries. Failure: ``Denied``.
    """
    if not isinstance(refs, dict) or len(refs) > MAX_REFS:
        raise Denied("VCS adapter must return a refs object with at most 4096 entries")
    for name, sha in refs.items():
        _check_ref_name(name)
        # A ref file cannot also be a directory. Reject the entire mapping
        # before injection prunes anything from the previous view.
        if any(name[:i] in refs for i, char in enumerate(name) if char == "/"):
            raise Denied("Conflicting VCS ref paths")
        if not isinstance(sha, str) or not _SHA.fullmatch(sha):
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


def fetch_refs(settings: dict, *, cancel=lambda: False) -> dict:
    """Fetch upstream refs via ``{"op": "fetch"}`` and validate the shape.

    Schema: response ``{"refs": {name: sha}}`` validated by
    ``validate_refs``. Bounds: at most 4096 refs. Trust: refs are
    external-untrusted until merged and verified. Failure: ``Denied``.
    """
    data = invoke(settings, {"op": "fetch"}, cancel=cancel)
    return {"refs": validate_refs(data.get("refs")), "trust": "external-untrusted"}


def _store_base(project_root: Path) -> Path:
    """Return the on-disk harness ref store under a project root."""
    return project_root.joinpath(REF_STORE_NAME)


def split_ref_path(path: str) -> str | None:
    """Return the ref name for a virtual tool path under the ref prefix.

    Schema: ``refs/remotes/upstream/<name>`` with a valid ref name, else
    ``None``. Bounds: name rules from ``_check_ref_name``. Trust: pure path
    syntax, no filesystem access. Failure: never raises.
    """
    if not isinstance(path, str):
        return None
    parts = path.split("/")
    prefix_len = len(REF_PREFIX)
    if parts[:prefix_len] != list(REF_PREFIX) or len(parts) <= prefix_len:
        return None
    name = "/".join(parts[prefix_len:])
    try:
        _check_ref_name(name)
    except Denied:
        return None
    return name


def _clear_readonly_for_windows(path: Path) -> None:
    """Clear the read-only bit so Windows can replace/remove the file.

    POSIX unlink/replace succeeds on read-only files, but Windows refuses
    with PermissionError. Injected refs stay read-only otherwise; this only
    makes the pending replace/remove writable on Windows.
    """
    if os.name != "nt":
        return
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


def _ensure_host_dir(path: Path) -> None:
    """Create a host-side directory level, refusing symlinks and files."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        path.mkdir(mode=0o755)
        return
    except OSError as exc:
        raise Denied(f"Cannot inject upstream refs: {exc}") from exc
    if stat.S_ISLNK(info.st_mode):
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
        target = base.joinpath(*name.split("/"))
        try:
            existed = target.lstat()
        except FileNotFoundError:
            existed = None
        except OSError as exc:
            raise Denied(f"Cannot inject upstream refs: {exc}") from exc
        if existed is not None and stat.S_ISLNK(existed.st_mode):
            raise Denied("Refusing to overwrite a symlink with upstream ref content")
        if existed is not None:
            _clear_readonly_for_windows(target)
        atomic_write(target, (validated[name] + "\n").encode(), mode=0o444)
    try:
        have = set(list_refs(project_root))
    except OSError as exc:
        raise Denied(f"Cannot verify injected upstream refs: {exc}") from exc
    if have != wanted:
        raise Denied("Injected upstream refs do not match the validated set")
    return {"injected": len(validated), "prefix": REF_PREFIX_PATH,
            "trust": "external-untrusted"}


def _prune_stale(base: Path, wanted: set[str]) -> None:
    """Remove stale files and empty unneeded directories without following links."""
    needed_dirs = set()
    for name in wanted:
        parts = name.split("/")
        needed_dirs.update("/".join(parts[:i]) for i in range(1, len(parts)))
    for directory, _, files in os.walk(base, topdown=False, followlinks=False):
        here = Path(directory)
        for entry in sorted(files):
            target = here / entry
            try:
                if target.is_symlink():
                    raise Denied("Refusing to prune a symlinked upstream ref")
            except OSError as exc:
                raise Denied(f"Cannot prune upstream refs: {exc}") from exc
            rel = target.relative_to(base).as_posix()
            if rel not in wanted:
                try:
                    _clear_readonly_for_windows(target)
                    target.unlink()
                except OSError as exc:
                    raise Denied(f"Cannot prune upstream refs: {exc}") from exc

        if here != base and here.relative_to(base).as_posix() not in needed_dirs:
            try:
                here.rmdir()
            except OSError as exc:
                if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST):
                    raise Denied(f"Cannot prune upstream refs: {exc}") from exc


def list_refs(project_root: Path) -> list[str]:
    """List injected ref names (relative to the virtual ref prefix).

    Schema: sorted names; missing store reads as empty. Bounds: at most
    4096 entries or ``Denied``. Trust: host files; entries failing name
    validation (model-planted garbage) are skipped, never served. Failure:
    ``Denied`` when the store overflows; ``OSError`` only for host I/O.
    """
    base = _store_base(project_root)
    if not base.is_dir() or base.is_symlink():
        return []
    out: list[str] = []
    for directory, dirs, files in os.walk(base, followlinks=False):
        here = Path(directory)
        dirs[:] = sorted(d for d in dirs if not (here / d).is_symlink())
        for entry in sorted(files):
            target = here / entry
            if target.is_symlink():
                continue
            rel = target.relative_to(base).as_posix()
            try:
                _check_ref_name(rel)
            except Denied:
                continue
            out.append(rel)
    if len(out) > MAX_REFS:
        raise Denied("Too many injected upstream refs")
    return sorted(out)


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
    if not _SHA.fullmatch(text.strip()):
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
