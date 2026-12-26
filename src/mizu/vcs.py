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
import hashlib
import json
import os
import re
import stat
from pathlib import Path

from .config import DEFAULT_ARTIFACT_FULL_READ_CHARS, MAX_ARTIFACT_PAGE_BYTES, artifact_page_bytes
from .errors import Denied
from .fs import DIGEST, atomic_write, canonical, digest, safe_read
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
    Bounds: at most 4096 refs. Trust: host side only (the daemon/operator fetch path), never
    model-invoked; content stays external-untrusted. Retry/cancellation:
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


#: Read-only adapter operations served by ``vcs_read``. Publishing
#: operations (``push``/``pr``) are never served through this path.
#: ``artifacts`` lists CI-recorded artifact files for a branch revision;
#: ``artifact`` reads one listed text file with a digest binding.
READ_OPS = frozenset({"log", "comments",
                      "artifacts", "artifact", "changes"})


def check_branch(branch: str) -> str:
    """Validate a publish/read branch name (same rules as ref names)."""
    _check_ref_name(branch)
    if len(branch) > 256:
        raise Denied("Invalid VCS branch name")
    return branch


#: Maximum CI artifact entries per ``artifacts`` response.
MAX_ARTIFACTS = 256
#: Maximum opaque subjects per ``changes`` response.
MAX_CHANGED_SUBJECTS = 256
#: Tool-schema maximum opaque artifact-list cursor characters.
MAX_ARTIFACT_CURSOR = 256
#: Maximum CI artifact file-name chars (relative Unix path, no traversal).
MAX_ARTIFACT_NAME = 512
#: Intrinsic signed-64-bit adapter byte-position/size arithmetic range.
MAX_ARTIFACT_BYTES = (1 << 63) - 1
#: Field names disclosed in an artifact-shape denial. Only short lowercase
#: identifiers are echoed; values, arbitrary keys and response text never are.
MAX_ARTIFACT_FIELD_NAMES = 8
MAX_ARTIFACT_FIELD_NAME_CHARS = 32
_ARTIFACT_FIELD_NAME = re.compile(
    rf"[a-z][a-z0-9_]{{0,{MAX_ARTIFACT_FIELD_NAME_CHARS - 1}}}\Z")


def _artifact_field_delta(actual: set, expected: set) -> str:
    """Name bounded missing/unexpected fields without echoing values."""
    missing = sorted(expected - actual)
    extra = actual - expected
    names = sorted(name for name in extra
                   if isinstance(name, str) and _ARTIFACT_FIELD_NAME.fullmatch(name))
    parts = []
    if missing:
        parts.append("missing " + ", ".join(missing))
    if names:
        shown = names[:MAX_ARTIFACT_FIELD_NAMES]
        detail = ", ".join(shown)
        if len(extra) > len(shown):
            detail += f" (+{len(extra) - len(shown)} more)"
        parts.append("unexpected " + detail)
    elif extra:
        parts.append("unexpected field(s)")
    return "; ".join(parts)


def check_artifact_name(name: str) -> str:
    """Validate one CI artifact file name as a relative Unix path.

    Schema: 1-512 chars, ``/``-separated components, no empty/``.``/``..``
    components, no leading slash, no backslashes. Bounds: length only.
    Trust: pure path syntax, no filesystem access. Failure: ``Denied``.
    """
    if not isinstance(name, str) or not name or len(name) > MAX_ARTIFACT_NAME:
        raise Denied("Invalid VCS artifact name")
    if "\\" in name or name.startswith("/"):
        raise Denied("Invalid VCS artifact name")
    _reject_terminal_controls(name, "Invalid VCS artifact name")
    if any(part in ("", ".", "..") for part in name.split("/")):
        raise Denied("Invalid VCS artifact name")
    return name


def check_artifacts_cursor(cursor: str) -> str:
    """Validate an opaque adapter cursor without interpreting or storing it."""
    if not isinstance(cursor, str) or not cursor or len(cursor) > MAX_ARTIFACT_CURSOR:
        raise Denied("Invalid VCS artifacts cursor")
    _reject_terminal_controls(cursor, "Invalid VCS artifacts cursor")
    return cursor


def ci_status_subject(branch: str) -> str:
    """Branch-wide invalidation, including status for previously published SHAs."""
    check_branch(branch)
    return "ci-status:" + branch


def parse_ci_status_subject(subject: str) -> str | None:
    """Ignore other namespaces; reject malformed recognized subjects."""
    if not subject.startswith("ci-status:"):
        return None
    branch = subject[len("ci-status:"):]
    check_branch(branch)
    return branch


class _ChangesUnsupported(Denied):
    """The adapter explicitly reports that its optional stream is unsupported."""


def parse_changes(data: dict, *, cursor=None,
                  limit: int = MAX_CHANGED_SUBJECTS) -> dict:
    """Validate one adapter-wide change page, without interpreting subjects.

    Schema: ``{op: "changes", cursor, subjects: [str], next_cursor: str}``.
    ``cursor`` must echo the requested cursor (null on the initial read).
    Both cursors use ``check_artifacts_cursor``; next_cursor is never null.
    At most ``limit`` subjects (maximum 256), with no terminal controls;
    individual string lengths are bounded only by invoke's payload limit.
    Order and duplicates are preserved. The adapter owns detection, cursor
    validity and stream scope (the configured adapter, not a branch/forge).
    An exact ``{op: "changes", cursor, supported: false}`` response raises
    ``_ChangesUnsupported``; every other malformed shape raises ``Denied``.
    Trust: external-untrusted; no cursor state, authentication or semantics.
    """
    if not isinstance(data, dict):
        raise Denied("VCS changes must be a JSON object")
    if (data.get("op") != "changes" or "cursor" not in data
            or data["cursor"] != cursor):
        raise Denied("VCS changes must echo the requested op and cursor")
    if set(data) == {"op", "cursor", "supported"} and data["supported"] is False:
        raise _ChangesUnsupported("VCS changes are unsupported")
    if set(data) != {"op", "cursor", "subjects", "next_cursor"}:
        raise Denied("Invalid VCS changes response fields")
    next_cursor = check_artifacts_cursor(data["next_cursor"])
    subjects = data["subjects"]
    if not isinstance(subjects, list) or len(subjects) > min(limit, MAX_CHANGED_SUBJECTS):
        raise Denied("VCS changes must carry subjects within the requested limit")
    for subject in subjects:
        if not isinstance(subject, str):
            raise Denied("Invalid VCS changed subject")
        _reject_terminal_controls(subject, "Invalid VCS changed subject")
    return {"subjects": subjects, "next_cursor": next_cursor}


def read_changes_or_none(settings: dict, params: dict, *, cancel=lambda: False) -> dict | None:
    """Read optional changes, or return None so the caller can do a full read.

    Disabled by default (``change_stream_enabled``); disabled calls do no I/O.
    Unsupported means only the explicit, scope-bound response documented in
    ``parse_changes``, never a malformed response or a transport failure.
    Otherwise return ``read_via``'s external-untrusted result. No retries,
    cursor storage or evidence persistence; cancellation/timeout/byte bounds
    pass through ``invoke``. All other failures propagate as ``Denied``.
    """
    if settings.get("change_stream_enabled") is not True:
        return None
    try:
        return read_via(settings, "changes", params, cancel=cancel)
    except _ChangesUnsupported:
        return None


def parse_artifacts(data: dict, *, branch: str, sha=None,
                    limit: int = MAX_ARTIFACTS) -> dict:
    """Validate an ``artifacts`` adapter response into one normalized page.

    Schema: ``{branch, sha?, artifacts: [{artifact, size?, digest?}], next_cursor}``.
    Scope echoes must match the request; ``next_cursor`` is null only at EOF.
    Rows retain path/size/digest validation and may not exceed the requested
    limit (at most MAX_ARTIFACTS). Trust: external-untrusted adapter facts.
    Failure: ``Denied``; no legacy unpaged fallback or inferred completeness.
    """
    if not isinstance(data, dict):
        raise Denied("VCS artifacts must be a JSON object")
    response_sha = data.get("sha")
    if (data.get("branch") != branch or
            (sha is not None and response_sha != sha) or
            (sha is None and response_sha is not None)):
        raise Denied("VCS artifacts must echo the requested branch and sha scope")
    if "next_cursor" not in data:
        raise Denied("VCS artifacts must carry next_cursor")
    cursor = data["next_cursor"]
    if cursor is not None:
        check_artifacts_cursor(cursor)
    rows = data.get("artifacts")
    if not isinstance(rows, list) or len(rows) > min(limit, MAX_ARTIFACTS):
        raise Denied("VCS artifacts must carry an array within the requested limit")
    out = []
    for entry in rows:
        if not isinstance(entry, dict) or set(entry) - {"artifact", "size", "digest"}:
            raise Denied("Invalid VCS artifact entry")
        name = check_artifact_name(entry.get("artifact"))
        size = entry.get("size", None)
        if size is not None and (type(size) is not int or size < 0):
            raise Denied("Invalid VCS artifact size")
        content_digest = entry.get("digest", None)
        if content_digest is not None and (
                not isinstance(content_digest, str) or not _SHA.fullmatch(content_digest)):
            raise Denied("Invalid VCS artifact digest")
        out.append({"artifact": name, "size": size, "digest": content_digest})
    return {"artifacts": out, "next_cursor": cursor}


def check_artifact_range(params: dict, settings: dict | None = None) -> dict:
    """Validate opt-in byte paging; omitted pairs preserve whole-file reads.

    Paged limits are additionally capped by the protocol-safe intrinsic page
    ceiling (MAX_ARTIFACT_PAGE_BYTES), so a valid page always fits the Bridge
    frame even though tool_results bypasses generic paging for artifact pages.
    """
    if "offset" not in params and "limit" not in params:
        return {}
    if "offset" not in params or "limit" not in params:
        raise Denied("Artifact paging requires both offset and limit")
    offset, limit = params["offset"], params["limit"]
    effective = min(MAX_ARTIFACT_PAGE_BYTES, artifact_page_bytes(settings or {}))
    if (type(offset) is not int or not 0 <= offset <= MAX_ARTIFACT_BYTES
            or type(limit) is not int or not 1 <= limit <= effective):
        raise Denied("Invalid VCS artifact byte range")
    return {"offset": offset, "limit": limit}


def parse_artifact(data: dict, *, name: str, offset: int = 0, limit=None,
                   settings: dict | None = None) -> dict:
    """Validate an artifact response and recompute its UTF-8 page hash.

    Paged responses carry exactly {artifact, digest, content, size, offset,
    next_offset, page_digest}. Whole-file mode also accepts the established
    {artifact, digest, content} shape, normalizing it and verifying the whole
    digest locally. Sizes/positions are UTF-8 bytes; limit=None requires a
    whole file capped by configured artifact_full_read_chars. Paged mode
    bounds each page, not total file size (signed-64-bit byte arithmetic).
    The adapter must reject offsets inside codepoints.
    Partial pages carry an adapter-asserted whole digest, NOT a locally
    verified one. Callers must check consistent size/hash and verify the
    assembled bytes. Trust remains external-untrusted. Failure: Denied.
    """
    if limit is not None:
        check_artifact_range({"offset": offset, "limit": limit}, settings)
    elif type(offset) is not int or offset != 0:
        raise Denied("Whole artifact reads start at zero")
    if (limit is None and isinstance(data, dict)
            and set(data) == {"artifact", "digest", "content"}):
        # Keep the whole-file operation usable with the established adapter
        # response; page requests still require the complete byte-page shape.
        legacy = data
        content = legacy["content"]
        content_digest = legacy["digest"]
        bad = [key for key in ("content", "digest")
               if not isinstance(legacy[key], str)]
        if bad:
            raise Denied("Invalid VCS artifact content entry: " + ", ".join(bad))
        try:
            raw = content.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise Denied("Artifact content must be valid UTF-8 text") from exc
        data = {"artifact": legacy["artifact"], "digest": content_digest,
                "content": content, "size": len(raw), "offset": 0,
                "next_offset": None,
                "page_digest": hashlib.sha256(raw).hexdigest()}
    keys = {"artifact", "digest", "content", "size", "offset", "next_offset", "page_digest"}
    if not isinstance(data, dict):
        raise Denied("Invalid VCS artifact content entry: response is not an object")
    if set(data) != keys:
        raise Denied("Invalid VCS artifact content entry: "
                     + _artifact_field_delta(set(data), keys))
    if data["artifact"] != name:
        raise Denied("Artifact content must match the requested file")
    for key in ("digest", "page_digest"):
        if not isinstance(data[key], str) or not _SHA.fullmatch(data[key]):
            raise Denied("Invalid VCS artifact content digest")
    content = data["content"]
    if (not isinstance(content, str)
            or len(content) > (limit if limit is not None else (settings or {}).get(
                "artifact_full_read_chars", DEFAULT_ARTIFACT_FULL_READ_CHARS))):
        raise Denied("Invalid VCS artifact content")
    try:
        page = content.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise Denied("Artifact content must be valid UTF-8 text") from exc
    size, echoed_offset, next_offset = data["size"], data["offset"], data["next_offset"]
    if (type(size) is not int or not 0 <= size <= MAX_ARTIFACT_BYTES
            or type(echoed_offset) is not int or echoed_offset != offset
            or not 0 <= offset <= size):
        raise Denied("Invalid VCS artifact size or offset echo")
    end = offset + len(page)
    if end > size or (limit is not None and len(page) > limit):
        raise Denied("Artifact page exceeds the requested byte range")
    if end == size:
        if next_offset is not None:
            raise Denied("Artifact EOF must have null next_offset")
    elif (not page or type(next_offset) is not int or next_offset != end):
        raise Denied("Invalid VCS artifact page progress")
    complete = offset == 0 and end == size
    if limit is None and not complete:
        raise Denied("Whole artifact read must include the entire file")
    page_digest = hashlib.sha256(page).hexdigest()
    if data["page_digest"] != page_digest:
        raise Denied("Artifact page digest mismatch")
    if complete and data["digest"] != page_digest:
        raise Denied("Artifact content digest mismatch")
    return dict(data)


def check_ci_name(check) -> str:
    """Validate a CI check name: 1-256 characters without terminal controls."""
    if not isinstance(check, str) or not check or len(check) > 256:
        raise Denied("Invalid CI check name")
    _reject_terminal_controls(check, "Invalid CI check name")
    return check


def _check_repo(repo) -> str:
    if (not isinstance(repo, str) or not repo or len(repo) > 256
            or not repo.strip()):
        raise Denied("Invalid VCS proposal repo")
    _reject_terminal_controls(repo, "Invalid VCS proposal repo")
    return repo


#: Internal liveness query for a pinned revision. It is deliberately absent
#: from ``READ_OPS`` and the role ``vcs_read`` schema: only the host calls it.
CI_REACHABILITY_OP = "ci_reachable"
#: Maximum characters in an adapter reachability reason.
CI_REACHABILITY_REASON_MAX = 256


def parse_ci_reachability(data: dict, *, sha: str) -> dict:
    """Validate one bounded adapter answer about a pinned revision.

    Schema: ``{"sha", "answer", "reason"}``; ``reason`` may be absent only
    for a non-``no`` answer and always normalizes to a string. ``sha`` must
    echo the requested 40/64 lowercase hex revision exactly. ``answer`` is
    ``yes``, ``no`` or ``unknown``. A ``no`` reason is 1-256 characters;
    other answers may carry the same bounded reason or an empty one. Text
    rejects newline/NUL, C0/DEL/C1/bidi controls. Trust: external-untrusted
    adapter answer, never a local inference. Failure: ``Denied`` on any
    other shape; no fallback or inferred answer.
    """
    if not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise Denied("Invalid CI reachability revision")
    if (not isinstance(data, dict)
            or set(data) not in ({"sha", "answer", "reason"}, {"sha", "answer"})):
        raise Denied("Invalid CI reachability answer fields")
    answer = data.get("answer")
    if not isinstance(answer, str) or answer not in ("yes", "no", "unknown"):
        raise Denied("Invalid CI reachability answer")
    if data["sha"] != sha:
        raise Denied("CI reachability must echo the requested revision")
    reason = data.get("reason", "")
    if not isinstance(reason, str) or len(reason) > CI_REACHABILITY_REASON_MAX:
        raise Denied("Invalid CI reachability reason")
    if answer == "no" and not reason:
        raise Denied("Unreachable CI revision requires a reason")
    _reject_terminal_controls(reason, "Invalid CI reachability reason")
    return {"answer": answer, "reason": reason}


def ci_reachable(settings: dict, sha: str) -> dict:
    """Ask the configured adapter once whether a pinned revision is reachable.

    The adapter owns the answer: Mizu infers nothing from refs, requests or
    poll state, and the returned reason is external-untrusted text. One
    ``{"op": "ci_reachable", "sha": sha}`` request under the operator-owned
    ``timeout_seconds``/``max_bytes`` bounds; no retries. Failure: ``Denied``
    on an invalid revision, an unconfigured adapter or a malformed reply.
    """
    if not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise Denied("Invalid CI reachability revision")
    data = invoke(settings, {"op": CI_REACHABILITY_OP, "sha": sha})
    return parse_ci_reachability(data, sha=sha)


def _read_changes(settings: dict, params: dict, *, cancel) -> dict:
    if settings.get("change_stream_enabled") is not True:
        raise Denied("VCS changes are disabled")
    if set(params) - {"cursor", "limit"}:
        raise Denied("Invalid VCS changes parameters")
    limit = params.get("limit", MAX_CHANGED_SUBJECTS)
    if type(limit) is not int or not 1 <= limit <= MAX_CHANGED_SUBJECTS:
        raise Denied("Invalid VCS changes row limit")
    request = {"op": "changes", "limit": limit}
    cursor = None
    if "cursor" in params:
        request["cursor"] = cursor = check_artifacts_cursor(params["cursor"])
    page = parse_changes(invoke(settings, request, cancel=cancel), cursor=cursor, limit=limit)
    return {"op": "changes", **page, "trust": "external-untrusted"}


def _read_artifacts(settings: dict, params: dict, *, cancel) -> dict:
    if set(params) - {"branch", "sha", "limit", "cursor"}:
        raise Denied("Invalid VCS artifact listing parameters")
    if "offset" in params:
        raise Denied("offset is not valid for artifact listings")
    limit = params.get("limit", MAX_ARTIFACTS)
    if type(limit) is not int or not 1 <= limit <= MAX_ARTIFACTS:
        raise Denied("Invalid VCS artifacts row limit")
    branch = params.get("branch")
    check_branch(branch)
    sha = params.get("sha")
    if sha is not None and (not isinstance(sha, str) or not _SHA.fullmatch(sha)):
        raise Denied("Invalid VCS sha filter")
    request = {"op": "artifacts", "branch": branch}
    if sha is not None:
        request["sha"] = sha
    request["limit"] = limit
    if "cursor" in params:
        request["cursor"] = check_artifacts_cursor(params["cursor"])
    page = parse_artifacts(invoke(settings, request, cancel=cancel),
                           branch=branch, sha=sha, limit=limit)
    out = {"op": "artifacts", "branch": branch, **page, "trust": "external-untrusted"}
    if sha is not None:
        out["sha"] = sha
    return out


def _read_artifact(settings: dict, params: dict, *, cancel) -> dict:
    branch = params.get("branch")
    check_branch(branch)
    name = params.get("artifact")
    check_artifact_name(name)
    sha = params.get("sha")
    if sha is not None and (not isinstance(sha, str) or not _SHA.fullmatch(sha)):
        raise Denied("Invalid VCS sha filter")
    request = {"op": "artifact", "branch": branch, "artifact": name}
    if sha is not None:
        request["sha"] = sha
    byte_range = check_artifact_range(params, settings)
    request.update(byte_range)
    got = parse_artifact(invoke(settings, request, cancel=cancel),
                         name=name, settings=settings, **byte_range)
    out = {"op": "artifact", "branch": branch, **got, "trust": "external-untrusted"}
    if sha is not None:
        out["sha"] = sha
    return out


def read_via(settings: dict, op: str, params: dict, *, cancel=lambda: False) -> dict:
    """Invoke a generic read-only adapter operation from ``READ_OPS``.

    ``artifacts`` lists CI-recorded files for a
    branch revision with optional ``sha``, row ``limit`` (default/max
    MAX_ARTIFACTS) and opaque ``cursor``. Each page requires exact scope
    echoes, ``artifacts`` and ``next_cursor`` (null at EOF); no row count
    implies completeness. Adapter cursor refusals propagate. ``changes`` is
    opt-in via ``change_stream_enabled``: adapter-wide opaque subjects with
    optional ``cursor`` and row ``limit`` (default/max MAX_CHANGED_SUBJECTS).
    Responses echo op and cursor; see ``parse_changes`` for the schema and
    ``read_changes_or_none`` for explicit disabled/unsupported fallback.
    ``artifact`` reads one listed text file (``{"branch", "artifact",
    optional "sha"}``) or a UTF-8 byte page with paired ``offset``/``limit``.
    Page hashes are recomputed locally; the whole-file hash is checked only for
    complete content (see ``parse_artifact``), using raw UTF-8 rather than
    canonical JSON. ``log``/``comments`` require ``branch`` and accept an
    optional ``sha``; an exact log ``check`` selector per ``check_ci_name``
    requires that SHA and the response must echo both, which are stripped.
    Bounds: same ``max_bytes``/timeout contract as ``invoke``. Trust:
    operator-owned adapter; results are external-untrusted. Failure: ``Denied``
    on publish ops, bad params, a moved head or base (echo mismatch), a scope
    or name mismatch, a digest mismatch, or any adapter contract violation.
    Never publishes.
    """
    if op in {"status", "proposals"}:
        raise Denied("VCS status and proposal reads are owned by development policy")
    if op not in READ_OPS:
        raise Denied("vcs_read cannot publish; unknown or mutating operation")
    if not isinstance(params, dict):
        raise Denied("Invalid VCS read parameters")
    if "check" in params and op != "log":
        raise Denied("check is only valid for log reads")
    if op == "changes":
        return _read_changes(settings, params, cancel=cancel)
    if op == "artifacts":
        return _read_artifacts(settings, params, cancel=cancel)
    if op == "artifact":
        return _read_artifact(settings, params, cancel=cancel)
    branch = params.get("branch")
    request = {"op": op}
    if not isinstance(branch, str) or not branch:
        raise Denied(f"VCS {op} read requires a branch")
    check_branch(branch)
    request["branch"] = branch
    sha = params.get("sha")
    if sha is not None:
        if not isinstance(sha, str) or not _SHA.fullmatch(sha):
            raise Denied("Invalid VCS sha filter")
        request["sha"] = sha
    if op == "log" and "check" in params:
        if sha is None:
            raise Denied("Log check selection needs an exact VCS sha")
        request["check"] = check_ci_name(params["check"])
    data = invoke(settings, request, cancel=cancel)
    if op == "log" and "check" in request:
        if data.get("check") != request["check"] or data.get("sha") != sha:
            raise Denied("Log response must match the requested check and sha")
        data = {key: value for key, value in data.items() if key not in {"check", "sha"}}
    return {**data, "trust": "external-untrusted"}


def _short_branch_name(name: str) -> str:
    """Return the short branch name for a short or ``refs/heads/`` ref."""
    return name[len("refs/heads/"):] if name.startswith("refs/heads/") else name
