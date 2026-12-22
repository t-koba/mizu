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

import datetime as dt
import errno
import hashlib
import json
import os
import re
import stat
from pathlib import Path

from .config import DEFAULT_ARTIFACT_FULL_READ_CHARS, MAX_ARTIFACT_PAGE_BYTES, artifact_page_bytes
from .errors import Denied
from . import lineage
from .fs import DIGEST, atomic_write, canonical, digest, safe_read
from .process import (
    ADAPTER_DIAGNOSTIC_BYTES_DEFAULT, adapter_failure_diagnostic,
    adapter_text_diagnostic, run,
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
#: ``acquire`` materializes exact-revision external content for assessment;
#: it mutates nothing, so it reads like any other observation.
#: ``artifacts`` lists CI-recorded artifact files for a branch revision;
#: ``artifact`` reads one listed text file with a digest binding.
READ_OPS = frozenset({"status", "log", "comments", "proposals", "acquire",
                      "artifacts", "artifact", "changes"})
#: Mutating adapter operations served by ``vcs_publish`` behind a recorded
#: human ``GO <branch>`` approval bound to branch and code digest.
PUBLISH_OPS = frozenset({"push", "pr"})

#: Approval body line binding an approval to the exact pushed tree.
#: Example body line: ``digest: <64 lowercase hex>``.
GO_DIGEST_RE = re.compile(r"^digest:\s*([0-9a-f]{64})\s*$", re.M)

#: Approval body lines binding a merge approval to the assessed destination
#: and proposal endpoints. Example lines: ``target: main``,
#: ``proposal: forge:owner/repo#1``, ``sha: <40/64 hex>``, ``base: <40/64 hex>``.
GO_TARGET_RE = re.compile(r"^target:\s*(\S+)\s*$", re.M)
GO_PROPOSAL_RE = re.compile(r"^proposal:\s*(\S+)\s*$", re.M)
GO_HEAD_RE = re.compile(r"^sha:\s*([0-9a-f]{40}([0-9a-f]{24})?)\s*$", re.M)
GO_BASE_RE = re.compile(r"^base:\s*([0-9a-f]{40}([0-9a-f]{24})?)\s*$", re.M)


def parse_go_endpoints(body: str) -> dict | None:
    """Return the merge endpoint lines from an approval body, else ``None``.

    Schema: ``target`` is the destination branch the merge may aim at;
    ``proposal`` names the assessed proposal; ``sha``/``base`` are its
    assessed head and base. Trust: operator-written ``GO`` bodies only;
    the caller compares the result against the live merge arguments.
    Failure: ``None`` when any line is missing (never a partial binding).
    """
    if not isinstance(body, str):
        return None
    target = GO_TARGET_RE.search(body)
    proposal = GO_PROPOSAL_RE.search(body)
    head = GO_HEAD_RE.search(body)
    base = GO_BASE_RE.search(body)
    if target is None or proposal is None or head is None or base is None:
        return None
    return {"target": target.group(1), "proposal": proposal.group(1),
            "sha": head.group(1), "base": base.group(1)}


def go_line(branch: str) -> str:
    """Return the approval line that names a branch: ``GO <branch>``."""
    return "GO " + branch


def parse_go_digest(body: str) -> str | None:
    """Return the ``digest:`` line from an approval body, else ``None``."""
    if not isinstance(body, str):
        return None
    match = GO_DIGEST_RE.search(body)
    return match.group(1) if match else None


def check_branch(branch: str) -> str:
    """Validate a publish/read branch name (same rules as ref names)."""
    _check_ref_name(branch)
    if len(branch) > 256:
        raise Denied("Invalid VCS branch name")
    return branch


#: Most recent approval-queue messages examined for one approval check.
MAX_APPROVAL_SCAN = 512


def _approval_text(body) -> str | None:
    """The approval text of a message body: its title and body strings."""
    if not isinstance(body, dict) or not isinstance(body.get("body", ""), str):
        return None
    title = body.get("title")
    if title is not None and not isinstance(title, str):
        return None
    return "\n".join(part for part in (title, body.get("body")) if part)


def require_go_approval(project, branch: str, code_digest: str,
                        endpoints: dict | None = None, *, queue: str | None) -> dict:
    """Require an operator ``GO <branch>`` approval message for this digest.

    Schema: ``branch`` per ``check_branch``; ``code_digest`` 64 hex of the
    exact tree being published (workspace capture, not model supplied).
    ``endpoints`` is None for publication (destination and content are the
    branch and digest themselves) or ``{"target", "id", "sha", "base"}``
    for a proposal merge: the destination and assessed proposal endpoints
    the merge will act on.
    Trust: a message in ``queue`` (the configured ``vcs.approval_queue``) whose
    author the kernel bound as ``operator`` (``mizu queue PROJECT write``).
    Its ``title`` and ``body`` strings together must hold the line
    ``GO <branch>`` and a ``digest: <code digest>`` line; a merge approval
    also needs ``target:``, ``proposal:``, ``sha:`` and ``base:`` lines that
    match the merge. Messages from any other principal never approve.
    Bounds: the newest ``MAX_APPROVAL_SCAN`` messages. Retry/cancellation:
    pure local reads. Evidence: returned ``{"approval": <message id>,
    "branch", "code_digest"}``. Failure: ``Denied`` when no approval queue
    is configured, when no matching operator message exists, when the
    digest is stale, or -- for merges -- when the endpoint binding is
    missing or differs; a digest-only approval never authorizes a merge.
    """
    from .fs import DIGEST as _DIGEST
    check_branch(branch)
    if not isinstance(code_digest, str) or not _DIGEST.fullmatch(code_digest):
        raise Denied("Invalid code digest for publication approval")
    if endpoints is not None:
        if not isinstance(endpoints, dict):
            raise Denied("Invalid merge endpoints for publication approval")
        check_branch(endpoints.get("target"))
        proposal_id = endpoints.get("id")
        if (not isinstance(proposal_id, str) or not proposal_id
                or len(proposal_id) > 128):
            raise Denied("Invalid merge proposal id for publication approval")
        _reject_terminal_controls(
            proposal_id, "Invalid merge proposal id for publication approval")
        for _key in ("sha", "base"):
            if (not isinstance(endpoints.get(_key), str)
                    or not _SHA.fullmatch(endpoints[_key])):
                raise Denied(f"Invalid merge proposal {_key} for publication approval")
    if not queue:
        raise Denied("Publication approval requires vcs.approval_queue")
    store = project.kernel_queues
    want = go_line(branch)
    saw_line = saw_stale = saw_unbound = saw_foreign = False
    head = store._head(queue)
    for seq in range(head, max(0, head - MAX_APPROVAL_SCAN), -1):
        message = store._message(queue, seq)
        if message is None:
            continue
        text = _approval_text(message.get("body"))
        if text is None or want not in text.splitlines():
            continue
        saw_line = True
        if message.get("author") != "operator":
            saw_foreign = True
            continue
        if parse_go_digest(text) != code_digest:
            saw_stale = True
            continue
        if endpoints is not None:
            bound = parse_go_endpoints(text)
            if (bound is None or bound["target"] != endpoints["target"]
                    or bound["proposal"] != endpoints["id"]
                    or bound["sha"] != endpoints["sha"]
                    or bound["base"] != endpoints["base"]):
                saw_unbound = True
                continue
        return {"approval": message["id"], "branch": branch, "code_digest": code_digest}
    if saw_unbound:
        raise Denied("Recorded human approval does not cover this merge "
                     "destination and proposal endpoints")
    if saw_stale:
        raise Denied("Recorded human approval is stale for this code digest")
    if saw_foreign:
        raise Denied("Publication approval must come from the operator")
    if saw_line:
        raise Denied("Publication approval is not recorded for this code digest")
    raise Denied(f"No recorded human approval {want!r} from the operator in queue {queue}")


MAX_ACQUIRE_CONTENT = 524288


#: Content scopes for ``acquire``. ``head`` materializes the head commit
#: only: immutable for the sha but omits earlier proposal commits, so it
#: must never be treated as the whole proposal. ``full`` materializes
#: the base revision through the head (every proposal commit) and binds
#: the base revision it was computed against.
ACQUIRE_SCOPES = frozenset({"head", "full"})

#: Maximum CI artifact entries per ``artifacts`` response.
MAX_ARTIFACTS = 256
#: Maximum opaque subjects per ``changes`` response.
MAX_CHANGED_SUBJECTS = 256
#: Tool-schema maximum opaque artifact-list cursor characters.
MAX_ARTIFACT_CURSOR = 256
#: Tool-schema maximum opaque proposal-pagination cursor characters.
MAX_PROPOSAL_CURSOR = 256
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


def acquire_digest(content: str) -> str:
    """Bind acquired content to its digest (recomputed locally, never trusted).

    Schema: ``content`` is text; the digest is sha256 over
    ``fs.canonical(content)``. Adapters must echo this digest; the caller
    recomputes and compares instead of trusting the echo.
    """
    from .fs import digest as _digest, canonical as _canonical
    if not isinstance(content, str):
        raise Denied("Invalid VCS acquired content")
    return _digest(_canonical(content))


def parse_acquired(data: dict, *, scope: str, base_sha=None) -> dict:
    """Validate an ``acquire`` adapter response into a normalized receipt.

    Schema: ``{"id", "sha", "scope", "digest", "content"}`` plus
    ``"base_sha"`` exactly when ``scope`` is ``"full"``; ``id`` 1-128
    chars without newline/NUL, ``sha``/``base_sha`` 40/64 lowercase hex,
    ``digest`` 64 lowercase hex, ``content`` text at most 524288 chars.
    The echo must name the requested scope, and a pinned ``base_sha``
    must echo back unchanged; an unpinned ``full`` acquisition binds
    whatever base the adapter served. Trust: shape only; echo and
    digest binding are checked by the caller against the request.
    Failure: ``Denied``.
    """
    keys = {"id", "sha", "scope", "digest", "content"}
    if scope == "full":
        keys.add("base_sha")
    if not isinstance(data, dict) or set(data) != keys:
        raise Denied("Invalid VCS acquired content entry")
    identity = data.get("id")
    if (not isinstance(identity, str) or not identity or len(identity) > 128):
        raise Denied("Invalid VCS proposal id for acquisition")
    _reject_terminal_controls(identity, "Invalid VCS proposal id for acquisition")
    sha = data.get("sha")
    if not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise Denied("Invalid VCS sha for acquisition")
    if data.get("scope") != scope:
        raise Denied("Acquired content scope must match the request")
    bound = data.get("base_sha")
    if scope == "full":
        if not isinstance(bound, str) or not _SHA.fullmatch(bound):
            raise Denied("Invalid VCS base sha for acquisition")
        if base_sha is not None and bound != base_sha:
            raise Denied("Acquired base revision must match the request")
    else:
        bound = None
    content_digest = data.get("digest")
    if not isinstance(content_digest, str) or len(content_digest) != 64 or not _SHA.fullmatch(content_digest):
        raise Denied("Invalid VCS acquired content digest")
    content = data.get("content")
    if not isinstance(content, str) or len(content) > MAX_ACQUIRE_CONTENT:
        raise Denied("Invalid VCS acquired content")
    return {"id": identity, "sha": sha, "scope": scope, "base_sha": bound,
            "digest": content_digest, "content": content}


def check_ci_name(check) -> str:
    """Validate a CI check name: 1-256 characters without terminal controls."""
    if not isinstance(check, str) or not check or len(check) > 256:
        raise Denied("Invalid CI check name")
    _reject_terminal_controls(check, "Invalid CI check name")
    return check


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


def _read_acquire(settings: dict, params: dict, *, cancel) -> dict:
    # Exact-revision acquisition: the adapter materializes the
    # (id, sha, scope) content named here and echoes the bound
    # revisions plus the content digest. A moved head fails closed
    # here (echo mismatch), so the caller re-observes proposals and
    # retries with the fresh sha; a moved base fails the same way,
    # so the caller re-acquires at the fresh base revision.
    # Identical repeats re-acquire identical content.
    proposal_id = params.get("id")
    if (not isinstance(proposal_id, str) or not proposal_id or len(proposal_id) > 128):
        raise Denied("Invalid VCS proposal id for acquisition")
    _reject_terminal_controls(proposal_id, "Invalid VCS proposal id for acquisition")
    acquire_sha = params.get("sha")
    if not isinstance(acquire_sha, str) or not _SHA.fullmatch(acquire_sha):
        raise Denied("Invalid VCS sha for acquisition")
    scope = params.get("scope")
    if scope not in ACQUIRE_SCOPES:
        raise Denied("Acquisition needs an explicit content scope")
    base_sha = params.get("base_sha")
    if scope == "head":
        if base_sha is not None:
            raise Denied("Head acquisition binds no base revision")
    elif base_sha is not None and (not isinstance(base_sha, str) or not _SHA.fullmatch(base_sha)):
        raise Denied("Invalid VCS base sha for acquisition")
    request = {"op": "acquire", "id": proposal_id, "sha": acquire_sha, "scope": scope}
    if base_sha is not None:
        request["base_sha"] = base_sha
    acquired = parse_acquired(invoke(settings, request, cancel=cancel), scope=scope, base_sha=base_sha)
    if acquired["id"] != proposal_id or acquired["sha"] != acquire_sha:
        raise Denied("Acquired content must match the requested proposal revision")
    if acquired["digest"] != acquire_digest(acquired["content"]):
        raise Denied("Acquired content digest mismatch")
    return {"op": "acquire", "id": proposal_id, "sha": acquire_sha,
            "scope": scope, "base_sha": acquired["base_sha"],
            "digest": acquired["digest"], "content": acquired["content"],
            "trust": "external-untrusted"}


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


def read_via(settings: dict, op: str, params: dict, *, cancel=lambda: False,
             preserve_status_rows: bool = False, defer_run_validation: bool = False) -> dict:
    """Invoke a read-only adapter operation from ``READ_OPS``.

    Schema: ``params`` must include ``branch`` for addressed reads
    (``status``/``log``/``comments``/``artifacts``/``artifact``);
    optional ``sha`` passes through when given, and status rows for other
    SHAs are filtered out by default. Log reads retain their existing optional
    SHA; an exact ``check`` selector per ``check_ci_name`` requires that SHA.
    Selected log responses echo the exact top-level ``check`` and ``sha``;
    these transport bindings are validated and stripped before returning.
    Omitting ``check`` retains the existing full-log request and response.
    Host-only ``preserve_status_rows`` keeps
    mismatched rows and supplied branch/SHA/completeness metadata for strict
    declared-set wait evaluation (not a tool argument). Only the CI poller
    defers run validation to each exact request sharing the response.
    ``proposals`` enumerates
    with an optional ``branch`` filter. ``acquire`` takes ``id``
    (proposal id), the exact head ``sha``, and the explicit content
    ``scope`` (``"head"`` for the head commit only, ``"full"`` for the
    base revision through the head), plus an optional ``base_sha`` pin
    with ``"full"``; it needs no branch: the endpoint travels in the
    proposal record, so fork heads acquire by id and sha alone. A pinned
    base must echo back unchanged; an unpinned ``"full"`` acquisition
    binds whatever base the adapter served, so review evidence always
    names both revisions. ``artifacts`` lists CI-recorded files for a
    branch revision with optional ``sha``, row ``limit`` (default/max
    MAX_ARTIFACTS) and opaque ``cursor``. Each page requires exact scope
    echoes, ``artifacts`` and ``next_cursor`` (null at EOF); no row count
    implies completeness. Adapter cursor refusals propagate. ``changes`` is
    opt-in via ``change_stream_enabled``: adapter-wide opaque subjects with
    optional ``cursor`` and row ``limit`` (default/max MAX_CHANGED_SUBJECTS).
    Responses echo op and cursor; see ``parse_changes`` for the schema and
    ``read_changes_or_none`` for explicit disabled/unsupported fallback.
    ``artifact`` reads
    one listed text file (``{"branch", "artifact", optional "sha"}``)
    or a UTF-8 byte page with paired ``offset``/``limit``. Page hashes are
    recomputed locally; the whole-file hash is checked only for complete
    content (see ``parse_artifact``), using raw UTF-8 rather than canonical JSON. Bounds: same
    ``max_bytes``/timeout contract as ``invoke``. Trust: operator-owned
    adapter; results are external-untrusted. Failure: ``Denied`` on
    publish ops, bad params, a moved head or base (echo mismatch), a
    scope or name mismatch, a digest mismatch, or any adapter contract
    violation. Never publishes.
    """
    if op not in READ_OPS:
        raise Denied("vcs_read cannot publish; unknown or mutating operation")
    if not isinstance(params, dict):
        raise Denied("Invalid VCS read parameters")
    if "check" in params and op != "log":
        raise Denied("check is only valid for log reads")
    if op == "changes":
        return _read_changes(settings, params, cancel=cancel)
    if op == "acquire":
        return _read_acquire(settings, params, cancel=cancel)
    if op == "artifacts":
        return _read_artifacts(settings, params, cancel=cancel)
    if op == "artifact":
        return _read_artifact(settings, params, cancel=cancel)
    branch = params.get("branch")
    request = {"op": op}
    if op == "proposals":
        # Proposals are enumerated, not addressed: an optional branch only
        # filters the adapter query, so head/base movement is observable.
        # An optional cursor resumes a truncated enumeration; the response
        # reports completeness, never inferred from row counts.
        if branch is not None:
            check_branch(branch)
            request["branch"] = branch
        cursor = params.get("cursor")
        if cursor is not None:
            if (not isinstance(cursor, str) or not cursor
                    or len(cursor) > MAX_PROPOSAL_CURSOR):
                raise Denied("Invalid VCS proposals cursor")
            _reject_terminal_controls(cursor, "Invalid VCS proposals cursor")
            request["cursor"] = cursor
    else:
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
    expected = None
    if op == "status" and "publication_id" in params:
        # This is a host-only signal to validate an optional lineage response;
        # keep the established adapter request shape (branch + exact SHA).
        # When a promotion target is configured, carry its versioned identity
        # so the adapter observes the expected remote ref; the product still
        # compares the response independently and binds the descriptor.
        publication_id = params["publication_id"]
        if (not isinstance(publication_id, str) or not DIGEST.fullmatch(publication_id)
                or sha is None):
            raise Denied("Invalid publication status binding")
        expected = lineage.check_target(settings.get("lineage_target"))
        if expected is not None:
            request["lineage_target"] = expected
    started = dt.datetime.now(dt.timezone.utc)
    data = invoke(settings, request, cancel=cancel)
    ended = dt.datetime.now(dt.timezone.utc)
    if op == "status":
        checks = parse_status_checks(data)
        runs = _status_runs(data) if defer_run_validation else parse_status_runs(data)
        if sha is not None and not preserve_status_rows:
            # An adapter may return a branch rollup with checks for other
            # commits; never let those rows satisfy an exact-SHA query.
            checks = [row for row in checks if row["sha"] == sha]
        result = {"op": op, "branch": branch, "checks": checks,
                  "trust": "external-untrusted"}
        if preserve_status_rows:
            if "runs" in data:
                result["runs"] = runs
            # Host CI wait consumers can refuse partial or mismatched evidence;
            # ordinary VCS reads retain their existing public response shape.
            result.update({key: data[key] for key in
                           ("branch", "sha", "complete", "truncated", "scan_stopped", "cursor",
                            "ci_inventory")
                           if key in data})
        if "publication_id" in params:
            raw = data.get("lineage")
            result["lineage_observation"] = lineage.observe(raw, sha, started, ended, expected)
            result["lineage_reason"] = ('observation_missing' if raw is None
                                        else 'observation_invalid')
        return result
    if op == "proposals":
        complete = data.get("complete", None)
        if complete is not None and not isinstance(complete, bool):
            raise Denied("Invalid VCS proposals completeness flag")
        cursor_out = data.get("cursor", None)
        if cursor_out is not None and (
                not isinstance(cursor_out, str) or not cursor_out
                or len(cursor_out) > MAX_PROPOSAL_CURSOR):
            raise Denied("Invalid VCS proposals cursor")
        if isinstance(cursor_out, str) and cursor_out:
            _reject_terminal_controls(cursor_out, "Invalid VCS proposals cursor")
        return {"op": op, "branch": branch, "proposals": parse_proposals(data),
                "complete": complete, "cursor": cursor_out,
                "trust": "external-untrusted"}
    if op == "log" and "check" in request:
        if data.get("check") != request["check"] or data.get("sha") != sha:
            raise Denied("Log response must match the requested check and sha")
        data = {key: value for key, value in data.items() if key not in {"check", "sha"}}
    return {**data, "trust": "external-untrusted"}


#: Maximum CI checks per status response (adapter payload already capped).
MAX_CHECKS = 1024


def _ci_timestamp(value, label: str) -> dt.datetime:
    """Validate one CI check timestamp: a bounded timezone-aware ISO 8601 text.

    A provider that reports when a check started or completed lets every role
    derive the job time of a run without a project-specific reporter. The
    value stays external-untrusted: only its shape is checked here. The
    parsed instant is returned so a completion can be compared with its start.
    """
    if not isinstance(value, str) or not value or len(value) > 64:
        raise Denied(f"Invalid CI {label} time")
    try:
        parsed = dt.datetime.fromisoformat(value)
    except ValueError as exc:
        raise Denied(f"Invalid CI {label} time") from exc
    if parsed.tzinfo is None:
        raise Denied(f"Invalid CI {label} time")
    return parsed


def _status_runs(data):
    runs = data.get("runs", [])
    if not isinstance(runs, list) or len(runs) > MAX_CHECKS:
        raise Denied("VCS status runs must be an array with at most 1024 entries")
    return runs


def parse_status_runs(data: dict, *, expected=None) -> list:
    """Validate only the requested identities, including any duplicate rows."""
    seen = set()
    out = []
    for row in _status_runs(data):
        if expected is not None and (not isinstance(row, dict)
                                     or not isinstance(row.get("run_id"), str)
                                     or row["run_id"] not in expected):
            continue
        if not isinstance(row, dict) or set(row) != {"run_id", "sha", "status", "conclusion"}:
            raise Denied("Invalid CI run observation")
        run = row["run_id"]
        if not isinstance(run, str) or not 1 <= len(run) <= 128 or run in seen:
            raise Denied("Invalid or duplicate CI run identity")
        _reject_terminal_controls(run, "Invalid CI run identity")
        _validate_ci_utf8(run)
        seen.add(run)
        sha = row["sha"]
        if not isinstance(sha, str) or not _SHA.fullmatch(sha):
            raise Denied("Invalid CI run sha")
        status = row["status"]
        if status not in ("queued", "in_progress", "completed"):
            raise Denied("Invalid CI run status")
        conclusion = row["conclusion"]
        if status == "completed":
            if not isinstance(conclusion, str) or not 1 <= len(conclusion) <= 64:
                raise Denied("Invalid CI run conclusion")
            _reject_terminal_controls(conclusion, "Invalid CI run conclusion")
            _validate_ci_utf8(conclusion)
            # A CI gate is green only on explicit success; provider-specific
            # terminal alternatives (cancelled, skipped, timed out, etc.) fail.
            conclusion = "success" if conclusion == "success" else "failure"
        elif conclusion is not None:
            raise Denied("Nonterminal CI run cannot carry a conclusion")
        out.append({"run_id": run, "sha": sha, "status": status, "conclusion": conclusion})
    return out


def parse_status_checks(data: dict) -> list:
    """Validate a ``status`` adapter response into normalized check rows.

    Schema: ``{"checks": [{check, state, sha, url?, run?, started_at?,
    completed_at?, job_seconds?, group?, namespace?, attempt?, terminal?}]}``; ``check`` 1-256
    chars without newline/NUL, ``state`` 1-64 chars without newline/NUL,
    ``sha`` 40/64 lowercase hex, optional ``url`` at most 4096 chars
    without newline/NUL, optional ``run`` 1-128 chars without
    newline/NUL (opaque adapter run identity, stable per CI run across
    polls), optional ``started_at``/``completed_at`` timezone-aware ISO 8601
    timestamps of at most 64 chars (the check's start and completion, so the
    job time of a run is derivable from the rows). When both times are
    present the completion must not precede the start; the comparison is on
    the parsed instants, so the same instants in another offset are accepted.
    A row then carries the derived ``job_seconds`` (at most seven days),
    which this function recomputes: a supplied value is only accepted when
    it matches the recomputed one. Bounds: at most 1024
    checks. Optional typed execution identity is all-or-nothing:
    run plus group (1-128 chars), namespace (1-256 chars), and attempt
    (integer in [1, 1073741824]). Text identities are opaque and reject
    terminal controls; group need not equal run. The adapter attests its fixed
    namespace; legacy rows without the bundle stay unattributed.
    Optional ``terminal`` is a boolean the adapter sets when it knows
    whether the check has concluded (its state vocabulary is the provider's):
    ``true`` settles the row for exact waits, ``false`` keeps it unresolved,
    and an absent value leaves the product's legacy conclusion vocabulary in
    charge. Partial/malformed bundles deny the whole response. Trust: adapter
    facts stay external-untrusted; this only validates shape. Failure:
    ``Denied`` on missing/malformed shapes, on a completion that precedes
    its start, on a job longer than seven days, and on a supplied
    ``job_seconds`` that does not match the recomputed one. The refusal
    covers the whole response: a row that cannot be trusted denies the
    status call, never a silently dropped row.
    """
    if not isinstance(data, dict):
        raise Denied("VCS status must be a JSON object")
    checks = data.get("checks")
    if not isinstance(checks, list) or len(checks) > MAX_CHECKS:
        raise Denied("VCS status must carry a checks array with at most 1024 entries")
    out = []
    for entry in checks:
        if not isinstance(entry, dict) or set(entry) - {"check", "state", "sha", "url", "run",
                                                       "started_at", "completed_at", "job_seconds",
                                                       "group", "namespace", "attempt",
                                                       "terminal"}:
            raise Denied("Invalid VCS status check entry")
        check = check_ci_name(entry.get("check"))
        state = entry.get("state")
        sha = entry.get("sha")
        url = entry.get("url", "")
        if (not isinstance(state, str) or not state or len(state) > 64):
            raise Denied("Invalid CI check state")
        _reject_terminal_controls(state, "Invalid CI check state")
        if not isinstance(sha, str) or not _SHA.fullmatch(sha):
            raise Denied("Invalid VCS sha for CI check")
        if not isinstance(url, str) or len(url) > 4096:
            raise Denied("Invalid CI log URL")
        _reject_terminal_controls(url, "Invalid CI log URL")
        row = {"check": check, "state": state, "sha": sha, "url": url}
        if "run" in entry:
            run = entry.get("run")
            if (not isinstance(run, str) or not run or len(run) > 128
                    or "\n" in run or "\x00" in run):
                raise Denied("Invalid CI run identity")
            _reject_terminal_controls(run, "Invalid CI run identity")
            row["run"] = run
        identity = {"group", "namespace", "attempt"}
        if identity & set(entry):
            if not (identity | {"run"}) <= set(entry):
                raise Denied("Incomplete CI execution identity")
            for key, maximum in (("group", 128), ("namespace", 256)):
                value = entry[key]
                if not isinstance(value, str) or not value or len(value) > maximum:
                    raise Denied("Invalid CI execution identity")
                _reject_terminal_controls(value, "Invalid CI execution identity")
            if type(entry["attempt"]) is not int or not 1 <= entry["attempt"] <= 1073741824:
                raise Denied("Invalid CI run attempt")
            row.update({key: entry[key] for key in identity})
        started = completed = None
        for key, label in (("started_at", "start"), ("completed_at", "completion")):
            if key in entry:
                moment = _ci_timestamp(entry.get(key), label)
                row[key] = entry.get(key)
                if key == "started_at":
                    started = moment
                else:
                    completed = moment
        if started is not None and completed is not None:
            if completed < started:
                # A check cannot finish before it started: a negative job time
                # would make the cost of the run unreadable.
                raise Denied("CI check completion precedes its start")
            job_seconds = int((completed - started).total_seconds())
            if job_seconds > MAX_CI_JOB_SECONDS:
                raise Denied("CI check job time exceeds the seven-day bound")
            if "job_seconds" in entry and entry["job_seconds"] != job_seconds:
                # The derived value is recomputed here; a supplied one is only
                # accepted when it agrees.
                raise Denied("CI check job time does not match the reported times")
            row["job_seconds"] = job_seconds
        elif "job_seconds" in entry:
            raise Denied("CI check job time needs both a start and a completion")
        if "terminal" in entry:
            terminal = entry["terminal"]
            if type(terminal) is not bool:
                raise Denied("Invalid CI check terminal declaration")
            row["terminal"] = terminal
        out.append(row)
    return out


#: Maximum external proposals per ``proposals`` response.
MAX_PROPOSALS = 256
#: Generated observation titles stay within 200 characters.
MAX_PROPOSAL_TITLE_CHARS = 200
#: Closed-form proposal states; ``draft`` rides alongside ``open``.
PROPOSAL_STATES = frozenset({"open", "closed", "merged"})


def _check_repo(repo) -> str:
    if (not isinstance(repo, str) or not repo or len(repo) > 256
            or not repo.strip()):
        raise Denied("Invalid VCS proposal repo")
    _reject_terminal_controls(repo, "Invalid VCS proposal repo")
    return repo


def _check_endpoint(value) -> dict:
    # Either a live ``{"repo", "ref", "sha"}`` endpoint or an explicit
    # tombstone ``{"deleted": true, "repo", "ref"}`` for a removed fork:
    # positive deletion evidence, never inferred from a missing row.
    # Tombstoned endpoints carry no sha, so no revision can be assessed,
    # acquired, or disposed from them.
    if not isinstance(value, dict):
        raise Denied("Invalid VCS proposal endpoint")
    if set(value) == {"deleted", "repo", "ref"} and value.get("deleted") is True:
        repo = _check_repo(value.get("repo"))
        check_branch(value.get("ref"))
        return {"deleted": True, "repo": repo, "ref": value["ref"]}
    if set(value) != {"repo", "ref", "sha"}:
        raise Denied("Invalid VCS proposal endpoint")
    repo = _check_repo(value.get("repo"))
    check_branch(value.get("ref"))
    sha = value.get("sha")
    if not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise Denied("Invalid VCS sha for proposal endpoint")
    return {"repo": repo, "ref": value["ref"], "sha": sha}


#: Maximum independent reviews per proposal row.
MAX_REVIEWS = 64
#: Fixed UTF-8 budget for individual check facts retained in one observation.
#: Oversized sets keep a deterministic digest and bounded detail preview.
MAX_PROPOSAL_CHECK_DETAIL_BYTES = 16 * 1024
#: Closed-form review verdicts; a dismissed approval no longer approves.
REVIEW_VERDICTS = frozenset({"approved", "changes_requested", "dismissed"})


def _check_review(value) -> dict:
    # One revision-bound review: who decided, what the verdict was, and
    # the exact revision reviewed. The reviewed sha stays put even when it
    # differs from the current head: stale approvals never reattach.
    if not isinstance(value, dict) or set(value) != {"reviewer", "verdict", "sha"}:
        raise Denied("Invalid VCS proposal review")
    reviewer = value.get("reviewer")
    if (not isinstance(reviewer, str) or not reviewer or len(reviewer) > 128):
        raise Denied("Invalid VCS proposal reviewer")
    _reject_terminal_controls(reviewer, "Invalid VCS proposal reviewer")
    verdict = value.get("verdict")
    if verdict not in REVIEW_VERDICTS:
        raise Denied("Invalid VCS proposal review verdict")
    sha = value.get("sha")
    if not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise Denied("Invalid VCS sha for proposal review")
    return {"reviewer": reviewer, "verdict": verdict, "sha": sha}


def parse_proposals(data: dict) -> list:
    """Validate a ``proposals`` adapter response into normalized rows.

    Schema: ``{"proposals": [{id, state, head, base, draft, mergeable?,
    checks?, reviews?, url?}]}``; ``id`` 1-128 chars without newline/NUL,
    ``state`` one of ``open``/``closed``/``merged``, ``head``/``base``
    are live ``{repo, ref, sha}`` endpoints (repo 1-256 chars, ref per
    ``check_branch``, sha 40/64 hex) or explicit tombstones
    ``{deleted: true, repo, ref}`` for removed forks, ``draft`` a bool,
    ``mergeable`` a bool or absent/null (unknown), ``checks`` CI rows per
    ``parse_status_checks`` (each row carries its own tested sha, which
    may differ from the head sha for merge-commit rollups), ``reviews``
    revision-bound review rows or absent/null (unknown), ``url`` at most
    4096 chars without newline/NUL. Bounds: at most 256 proposals, at
    most 64 reviews each. Trust: adapter facts stay external-untrusted;
    this only validates shape. Failure: ``Denied``.
    """
    if not isinstance(data, dict):
        raise Denied("VCS proposals must be a JSON object")
    proposals = data.get("proposals")
    if not isinstance(proposals, list) or len(proposals) > MAX_PROPOSALS:
        raise Denied("VCS proposals must carry an array with at most 256 entries")
    out = []
    for entry in proposals:
        if not isinstance(entry, dict) or set(entry) - {
                "id", "state", "head", "base", "draft", "mergeable",
                "checks", "reviews", "url"}:
            raise Denied("Invalid VCS proposal entry")
        identity = entry.get("id")
        if (not isinstance(identity, str) or not identity or len(identity) > 128):
            raise Denied("Invalid VCS proposal id")
        _reject_terminal_controls(identity, "Invalid VCS proposal id")
        state = entry.get("state")
        if state not in PROPOSAL_STATES:
            raise Denied("Invalid VCS proposal state")
        head = _check_endpoint(entry.get("head"))
        base = _check_endpoint(entry.get("base"))
        draft = entry.get("draft")
        if not isinstance(draft, bool):
            raise Denied("Invalid VCS proposal draft flag")
        mergeable = entry.get("mergeable", None)
        if mergeable is not None and not isinstance(mergeable, bool):
            raise Denied("Invalid VCS proposal mergeable flag")
        raw_checks = entry.get("checks", [])
        if not isinstance(raw_checks, list):
            raise Denied("Invalid VCS proposal checks")
        checks = parse_status_checks({"checks": raw_checks})
        raw_reviews = entry.get("reviews", None)
        if raw_reviews is None:
            reviews = None
        else:
            if not isinstance(raw_reviews, list) or len(raw_reviews) > MAX_REVIEWS:
                raise Denied("Invalid VCS proposal reviews")
            reviews = [_check_review(item) for item in raw_reviews]
        url = entry.get("url", "")
        if not isinstance(url, str) or len(url) > 4096:
            raise Denied("Invalid VCS proposal URL")
        _reject_terminal_controls(url, "Invalid VCS proposal URL")
        out.append({"id": identity, "state": state, "head": head,
                    "base": base, "draft": draft, "mergeable": mergeable,
                    "checks": checks, "reviews": reviews, "url": url})
    return out


def proposal_facts(proposal: dict, *, enumeration_complete: bool = False) -> tuple[str, str]:
    """Render stable, bounded facts for an external proposal observation.

    Identity, state, draft/mergeable flags, endpoints, check rows and
    revision-bound reviews are durable facts; per-run log URLs are omitted.
    When check-detail UTF-8 bytes exceed the fixed budget, retain a
    failure-first preview plus a digest over all normalized check name/state/
    sha tuples, so omitted changes still change the facts. The full current
    check result remains available through ``vcs_read`` ``proposals``.
    """
    row = parse_proposals({"proposals": [proposal]})[0]
    title = f"Proposal {row['id']} {row['state']}"
    if len(title) > MAX_PROPOSAL_TITLE_CHARS:
        title = title[:MAX_PROPOSAL_TITLE_CHARS]
    lines = [f"id: {row['id']}", f"state: {row['state']}",
             f"draft: {row['draft']}",
             f"mergeable: {row['mergeable'] if row['mergeable'] is not None else 'unknown'}",
             _format_endpoint("head", row["head"]),
             _format_endpoint("base", row["base"])]
    checks = [{"check": item["check"], "state": item["state"],
               "sha": item["sha"]} for item in row["checks"]]
    check_lines = [f"check: {item['check']} {item['state']} {item['sha']}"
                   for item in checks]
    check_bytes = sum(len((line + "\n").encode("utf-8")) for line in check_lines)
    if check_bytes <= MAX_PROPOSAL_CHECK_DETAIL_BYTES:
        lines.extend(check_lines)
    elif checks:
        stable_checks = sorted(checks,
                               key=lambda item: (item["check"], item["state"], item["sha"]))
        check_digest = digest(canonical(stable_checks))
        preview = sorted(checks, key=lambda item: (
            item["state"] != "failure", item["check"], item["state"], item["sha"]))
        details = []
        used = 0
        for item in preview:
            line = f"check: {item['check']} {item['state']} {item['sha']}"
            size = len((line + "\n").encode("utf-8"))
            if used + size <= MAX_PROPOSAL_CHECK_DETAIL_BYTES:
                details.append(line)
                used += size
        lines.append(f"checks: total={len(checks)} sha256={check_digest} "
                     f"shown={len(details)} omitted={len(checks) - len(details)}")
        lines.extend(details)
    if row["reviews"] is None:
        lines.append("reviews: unknown")
    elif not row["reviews"]:
        lines.append("reviews: none")
    for review in row["reviews"] or []:
        lines.append(f"review: {review['reviewer']} {review['verdict']} {review['sha']}")
    lines.append("trust: external-untrusted")
    if enumeration_complete:
        lines.append("enumeration: complete")
    return title, "\n".join(lines) + "\n"


def _format_endpoint(role: str, endpoint: dict) -> str:
    """Render one endpoint fact line, tombstones included."""
    if endpoint.get("deleted") is True:
        return f"{role}: {endpoint['repo']} {endpoint['ref']} deleted"
    return f"{role}: {endpoint['repo']} {endpoint['ref']} {endpoint['sha']}"


def proposal_refs(row: dict) -> list | None:
    """Branches an open proposal still references, or None once it is terminal."""
    if row["state"] in TERMINAL_STATES:
        return None
    return sorted({_short_branch_name(endpoint["ref"]) for endpoint in (row["head"], row["base"])
                   if endpoint.get("deleted") is not True})


def _proposal_message_id(proposal_id: str, title: str, body: str) -> str:
    from .fs import canonical, digest
    return digest(canonical({"proposal": proposal_id, "title": title, "body": body}))[:32]


def proposal_message_id(proposal: dict, *, enumeration_complete: bool = False) -> str:
    """Fact-derived queue message id one complete enumeration would record."""
    row = parse_proposals({"proposals": [proposal]})[0]
    title, body = proposal_facts(row, enumeration_complete=enumeration_complete)
    return _proposal_message_id(row["id"], title, body)


def record_proposal_state(project, proposal: dict, *, enumeration_complete: bool = False) -> dict:
    """Append one external proposal observation to the configured queue.

    Schema: ``proposal`` is one validated ``parse_proposals`` row; the
    message body is ``{"title", "body"}`` with the rendered facts, written by
    the ``host`` principal into ``vcs.observation_queue``. The message id is
    derived from the proposal id and its facts, so identical facts append
    nothing and wake nobody; changed facts are a new message. Trust:
    adapter-derived facts labeled external-untrusted in the body.
    Evidence: returned ``{"id": <message id>, "changed": bool}``. Failure:
    ``Denied`` on bad proposals or a body the queue declaration refuses.
    """
    row = parse_proposals({"proposals": [proposal]})[0]
    title, body = proposal_facts(row, enumeration_complete=enumeration_complete)
    message_id = _proposal_message_id(row["id"], title, body)
    store = project.kernel_queues
    queue = project.config.vcs["observation_queue"]
    try:
        existing = store._message_by_id(message_id)
    except Denied:
        existing = None
    if existing is not None:
        return {"id": message_id, "changed": False}
    try:
        store.append(queue, {"title": title, "body": body}, "host", id=message_id)
    except Denied:
        if store._id_pointer(message_id) is not None:
            return {"id": message_id, "changed": False}  # removed by retention
        raise
    return {"id": message_id, "changed": True}


def live_proposal_refs(project, branch: str) -> list:
    """Return sorted proposal ids still openly referencing a branch.

    Schema: reads the host-only ``proposal_refs`` map (open proposal id ->
    referenced short branch names) that proposal polling keeps in the VCS
    poll state. Both the queried branch and recorded refs normalize through
    ``_short_branch_name``, so full ``refs/heads/`` spellings block exactly
    like short names. Trust: recorded local observations only, no adapter
    call. Failure: an unreadable map raises ``Denied`` (fail closed toward
    preservation); ``Denied`` on a bad branch name.
    """
    from .ci_observation import POLL_STATE_FILE
    from .fs import read_json
    check_branch(branch)
    want = _short_branch_name(branch)
    shared = read_json(project.root / POLL_STATE_FILE, {})
    refs = shared.get("proposal_refs", {}) if isinstance(shared, dict) else None
    if not isinstance(refs, dict):
        raise Denied("Recorded proposal references are unreadable")
    return sorted(proposal_id for proposal_id, names in refs.items()
                  if isinstance(names, list) and want in names)


def publish_via(settings: dict, op: str, params: dict, *, cancel=lambda: False,
                before_invoke=None) -> dict:
    """Invoke a mutating adapter operation (``push``/``pr``) after approval.

    Schema: ``params`` includes ``branch``, ``code_digest`` (64 lowercase
    hex, always the whole capture), the versioned public-source projection
    (``projection_schema`` int, ``projection_algorithm`` label,
    ``projection_digest`` 64 hex), ``publication_id`` (64 lowercase hex),
    and ``source_commit`` (full 40/64 lowercase hex). The request carries the
    approved whole-capture digest as ``digest`` plus the explicit projection
    identity; neither side calls the projection an exact whole-snapshot
    match. Before any external mutation the adapter must establish the
    whole-capture identity against approved capture/export material, not by
    hashing the filtered Git tree as if it were the capture. Independently it
    recomputes the public-source manifest from the Git publication tree (same
    curated inventory, private-name policy and algorithm as
    ``mizu.distribution``) and compares its digest to ``projection_digest``.
    Missing capture material or a mismatch must refuse publication, not mint
    an exact-match claim. It echoes ``digest``, the projection identity, and
    ``publication_id`` plus the exact ``published_sha`` (40/64 lowercase hex).
    These echo checks acknowledge the requested identities; they are not
    independent proof of the adapter's verification. The product cannot
    attest to whole-capture validation by an integration that cannot do it.
    Bounds: same as ``invoke``. Trust: operator-owned adapter only; caller
    must pass ``require_go_approval`` and durably record publication intent
    first. Failure: ``Denied`` for invalid pins, operations or response;
    dispatched failures remain unresolved in the caller's durable store.
    Optional ``before_invoke`` has the validation/dispatch contract of ``invoke``.
    """
    from .fs import DIGEST as _DIGEST
    from .publication import _check_projection
    if op not in PUBLISH_OPS:
        raise Denied("vcs_publish cannot publish this operation")
    if not isinstance(params, dict):
        raise Denied("Invalid VCS publish parameters")
    branch = params.get("branch")
    check_branch(branch)
    code_digest = params.get("code_digest")
    if not isinstance(code_digest, str) or not _DIGEST.fullmatch(code_digest):
        raise Denied("Invalid code digest for publication")
    _check_projection(params.get("projection_schema"), params.get("projection_algorithm"),
                      params.get("projection_digest"))
    projection_schema = params["projection_schema"]
    projection_algorithm = params["projection_algorithm"]
    projection_digest = params["projection_digest"]
    publication_id = params.get("publication_id")
    if not isinstance(publication_id, str) or not _DIGEST.fullmatch(publication_id):
        raise Denied("Invalid publication ID")
    source_commit = params.get("source_commit")
    if not isinstance(source_commit, str) or not _SHA.fullmatch(source_commit):
        raise Denied("Invalid source commit for publication")
    expected = lineage.check_target(settings.get("lineage_target"))
    lineage_request = {"op": op, "branch": branch, "digest": code_digest,
                       "projection_schema": projection_schema,
                       "projection_algorithm": projection_algorithm,
                       "projection_digest": projection_digest,
                       "publication_id": publication_id,
                       "source_commit": source_commit}
    if expected is not None:
        lineage_request["lineage_target"] = expected
    started = dt.datetime.now(dt.timezone.utc)
    data = invoke(settings, lineage_request,
                     cancel=cancel, before_invoke=before_invoke)
    if not isinstance(data, dict):
        raise Denied("VCS adapter must return a JSON object")
    if data.get("digest") != code_digest:
        raise Denied("VCS adapter must acknowledge the whole-capture digest")
    if (type(data.get("projection_schema")) is not int
            or data.get("projection_schema") != projection_schema
            or data.get("projection_algorithm") != projection_algorithm
            or data.get("projection_digest") != projection_digest):
        raise Denied("VCS adapter must confirm the pushed projection identity")
    if data.get("publication_id") != publication_id:
        raise Denied("VCS adapter must confirm the publication ID")
    published_sha = data.get("published_sha")
    if not isinstance(published_sha, str) or not _SHA.fullmatch(published_sha):
        raise Denied("VCS adapter must return an exact published_sha")
    observed = lineage.observe(data.get("lineage"), published_sha, started,
                               dt.datetime.now(dt.timezone.utc), expected)
    return {**data, "lineage": observed, "trust": "external-untrusted"}


#: Branch lifecycle classes for the retire path. Only ``owned`` temporary
#: integration branches are retire-eligible; every other class is
#: preserved: ``protected`` long-lived development/release refs,
#: ``external`` fork/pull namespaces outside local heads, ``tracking``
#: remote-tracking refs, and ``other`` active work of unknown ownership.
BRANCH_CLASSES = frozenset({"owned", "protected", "external", "tracking", "other"})


def _check_prefix(prefix) -> str:
    if (not isinstance(prefix, str) or not prefix or len(prefix) > 256
            or any(char.isspace() or char in "\x00\\:" for char in prefix)
            or prefix.startswith("/")):
        raise Denied("Invalid VCS owned prefix")
    parts = prefix.split("/")
    if any(part in (".", "..") for part in parts):
        raise Denied("Invalid VCS owned prefix")
    if any(part == "" for part in parts[:-1]) or (parts[-1] == "" and len(parts) < 2):
        raise Denied("Invalid VCS owned prefix")
    return prefix


def _prefix_match(short: str, prefix: str) -> bool:
    if prefix.endswith("/"):
        return short.startswith(prefix)
    return short == prefix or short.startswith(prefix + "/")


def _short_branch_name(name: str) -> str:
    """Return the short branch name for a short or ``refs/heads/`` ref."""
    return name[len("refs/heads/"):] if name.startswith("refs/heads/") else name


def classify_branch(ref, *, owned_prefixes=(), protected_refs=()) -> str:
    """Classify a branch/ref into its lifecycle class (pure, no I/O).

    Schema: ``ref`` is a short branch name or a full ref path
    (``refs/heads/<name>``); ``owned_prefixes`` is a list of literal
    namespace prefixes (``"mizu/"``), ``protected_refs`` a list of exact
    protected names in either short or ``refs/heads/`` form. Order:
    ``refs/remotes/*`` reads as ``tracking``, other non-heads ``refs/``
    namespaces (pull/fork) read as ``external``, then exact ``protected``
    wins over ``owned`` prefix match, and anything else is ``other``
    active work. Bounds: names per ``_check_ref_name``. Trust: pure local
    syntax plus operator namespaces; never consults the network. Failure:
    ``Denied`` on bad refs or malformed namespace policy.
    """
    _check_ref_name(ref)
    if (not isinstance(owned_prefixes, (list, tuple))
            or not isinstance(protected_refs, (list, tuple))):
        raise Denied("Invalid VCS branch namespace policy")
    owned = [_check_prefix(entry) for entry in owned_prefixes]
    for entry in protected_refs:
        check_branch(entry)
    if ref.startswith("refs/remotes/"):
        return "tracking"
    if ref.startswith("refs/") and not ref.startswith("refs/heads/"):
        return "external"
    short = _short_branch_name(ref)
    # Protected entries match in either spelling: a full ``refs/heads/``
    # entry protects the short branch and vice versa, so an owned-prefix
    # match can never retire a branch the operator meant to protect.
    protected = {_short_branch_name(entry) for entry in protected_refs}
    if short in protected:
        return "protected"
    if any(_prefix_match(short, prefix) for prefix in owned):
        return "owned"
    return "other"


def retire_via(settings: dict, branch, expected_sha, *, cancel=lambda: False,
               before_invoke=None) -> dict:
    """Delete an owned temporary integration branch with expected-SHA protection.

    Schema: ``settings`` carries the operator grant (``retire_grant``
    true), the namespace policy (``owned_prefixes``/``protected_refs``),
    and the adapter contract. ``branch`` per ``check_branch`` must
    classify ``owned``; ``expected_sha`` is the 40/64 hex head the caller
    observed. The adapter request sends ``{"op": "retire", "branch",
    "expected_sha"}; the adapter must delete only when its current head
    still equals ``expected_sha`` AND no live (non-terminal) proposal
    still references the branch (revalidation immediately before
    action, compare-and-delete with no live refs, one atomic provider
    step, never a separate observe-then-delete round trip) and echo
    ``branch``/``sha`` with ``deleted`` true plus ``live_refs`` naming
    the blocking proposal ids the provider checked (empty on success).
    The caller's own recorded observations are only an early refusal
    before dispatch and may be stale; the provider affirmation is the
    fresh authoritative check. A provider that cannot enforce the atomic
    check must answer ``deleted`` false instead of pretending: the
    limitation surfaces as a refusal, never as an unchecked delete.
    Bounds: same contract as ``invoke``. Trust: operator-owned adapter
    only; results stay external-untrusted. Evidence: returned receipt
    names branch, sha, classification, and the empty live_refs
    affirmation. Failure: ``Denied`` without the configured grant, on
    non-owned branches (protected/external/tracking/other are
    preserved), on bad shas, on a missing/mismatched confirmation echo,
    on a missing or malformed ``live_refs`` affirmation, or naming the
    blockers when the provider reports any. A failed call implies
    nothing about the remote ref; reconcile by re-observing.
    Optional ``before_invoke`` has the validation/dispatch contract of ``invoke``.
    """
    if not isinstance(settings, dict) or settings.get("retire_grant") is not True:
        raise Denied("Branch retirement is not granted in VCS configuration")
    check_branch(branch)
    if not isinstance(expected_sha, str) or not _SHA.fullmatch(expected_sha):
        raise Denied("Invalid expected branch sha")
    classification = classify_branch(
        branch, owned_prefixes=settings.get("owned_prefixes", ()),
        protected_refs=settings.get("protected_refs", ()))
    if classification != "owned":
        raise Denied(f"Only owned integration branches retire; '{branch}' is {classification}")
    data = invoke(settings, {"op": "retire", "branch": branch,
                             "expected_sha": expected_sha},
                    cancel=cancel, before_invoke=before_invoke)
    if not isinstance(data, dict):
        raise Denied("VCS adapter must return a JSON object")
    if (data.get("branch") != branch or data.get("sha") != expected_sha
            or data.get("deleted") is not True):
        raise Denied("VCS adapter must confirm the retired branch at the expected sha")
    refs = data.get("live_refs")
    if (not isinstance(refs, list)
            or any(not isinstance(ref, str) or not ref or len(ref) > 128
                   or chr(10) in ref or chr(0) in ref for ref in refs)):
        raise Denied("VCS adapter must confirm live proposal references")
    if refs:
        raise Denied("Branch retirement is blocked by live proposal "
                     f"reference(s) {', '.join(sorted(refs))}; dispose the "
                     "proposal to a terminal state and re-observe before "
                     "retiring")
    return {"branch": branch, "sha": expected_sha, "deleted": True,
            "live_refs": [], "classification": classification,
            "trust": "external-untrusted"}


#: Mutating adapter operations that resolve an external proposal to a
#: terminal state. Served by ``vcs_dispose`` behind a configured grant
#: plus a recorded human ``GO <branch>`` approval for the integrated
#: tree: disposition is explicit per action, never automatic. The main
#: promotion flow is untouched; this only resolves the external record
#: after approved integration.
DISPOSE_OPS = frozenset({"close", "merge"})

#: Predicate named by the operator-reported conditional-close adapter path.
CLOSE_IF_ADOPTED_PREDICATE = "changed-path-tree-entries/v1"
#: Exact observed proposal and target pins required for conditional close.
CLOSE_IF_ADOPTED_PINS = ("id", "head_sha", "base_sha", "target_repo",
                          "target_ref", "target_sha")
MAX_CLOSE_IF_ADOPTED_REASON = 4096
MAX_CLOSE_IF_ADOPTED_MISMATCHES = 50
MAX_CLOSE_IF_ADOPTED_PATH = 4096
MAX_CLOSE_IF_ADOPTED_CHANGED_PATHS = 2000

#: Terminal proposal states; only these confirm a final disposition.
TERMINAL_STATES = frozenset({"closed", "merged"})


def close_if_adopted_via(settings: dict, pins: dict, *, cancel=lambda: False,
                           before_invoke=None) -> dict:
    """Ask the trusted adapter to close only when its adoption predicate holds.

    Schema: requires ``settings.close_grant is True`` and exactly the pins
    ``{id, head_sha, base_sha, target_repo, target_ref, target_sha}``; the
    adapter receives those values unchanged with ``op=close_if_adopted``.
    Its response must echo every pin exactly, name predicate
    ``changed-path-tree-entries/v1``, provide a strict boolean ``closed``,
    and a nonblank ``reason`` of at most 4096 characters. Only the optional
    paired ``mismatched_paths``/``mismatched_count`` fields are accepted:
    count is an integer in 0..2000, with 0..min(count, 50) distinct,
    nonempty paths of at most 4096 characters each. A closed receipt cannot
    report mismatches. Reason and paths reject terminal controls.
    Bounds: these field limits plus the single ``invoke`` timeout and byte
    limits. Trust:
    operator-owned adapter only; its receipt remains external-untrusted and
    is preserved verbatim. Retry/cancellation: one invocation, no refetch,
    retry, or merge; a valid ``closed: false`` is a retained refusal, not an
    error. Evidence: returned ``adapter_receipt`` contains the complete
    response. Failure: ``Denied`` without the grant, on malformed pins,
    missing/mismatched echoes, a different predicate, or malformed response.
    If supplied, ``before_invoke`` runs after local validation and immediately
    before the one adapter dispatch; it can reserve this run's one-shot action.

    The host adapter's own ``[vcs] close_adopted`` gate is separate; this
    function neither configures nor independently verifies that policy or
    the adapter's adoption calculation.
    """
    if not isinstance(settings, dict) or settings.get("close_grant") is not True:
        raise Denied("Proposal close is not granted in VCS configuration")
    if not isinstance(pins, dict) or set(pins) != set(CLOSE_IF_ADOPTED_PINS):
        raise Denied("Conditional close requires the exact proposal and target pins")
    identity = pins.get("id")
    if not isinstance(identity, str) or not identity or len(identity) > 128:
        raise Denied("Invalid VCS proposal id for conditional close")
    _reject_terminal_controls(identity, "Invalid VCS proposal id for conditional close")
    for key in ("head_sha", "base_sha", "target_sha"):
        if not isinstance(pins.get(key), str) or not _SHA.fullmatch(pins[key]):
            raise Denied(f"Invalid {key} for conditional close")
    _check_repo(pins.get("target_repo"))
    check_branch(pins.get("target_ref"))

    request = {"op": "close_if_adopted", **pins}
    data = invoke(settings, request, cancel=cancel, before_invoke=before_invoke)
    if not isinstance(data, dict):
        raise Denied("VCS adapter must return a conditional-close receipt")
    required = set(CLOSE_IF_ADOPTED_PINS) | {"predicate", "closed", "reason"}
    optional = {"mismatched_paths", "mismatched_count"}
    if not required <= set(data) or set(data) - required - optional:
        raise Denied("VCS adapter returned an invalid conditional-close receipt shape")
    for key in CLOSE_IF_ADOPTED_PINS:
        if data[key] != pins[key]:
            raise Denied(f"VCS adapter must confirm conditional-close pin '{key}'")
    if data["predicate"] != CLOSE_IF_ADOPTED_PREDICATE:
        raise Denied("VCS adapter must confirm the changed-path-tree-entries/v1 predicate")
    if type(data["closed"]) is not bool:
        raise Denied("VCS adapter must return a boolean conditional-close result")
    reason = data["reason"]
    if (not isinstance(reason, str) or not reason.strip()
            or len(reason) > MAX_CLOSE_IF_ADOPTED_REASON):
        raise Denied("VCS adapter must return a bounded conditional-close reason")
    _reject_terminal_controls(reason, "Invalid conditional-close reason")
    has_paths = "mismatched_paths" in data
    has_count = "mismatched_count" in data
    if has_paths != has_count:
        raise Denied("VCS adapter mismatch evidence must include paths and count together")
    if has_paths:
        paths, count = data["mismatched_paths"], data["mismatched_count"]
        if (not isinstance(paths, list) or len(paths) > MAX_CLOSE_IF_ADOPTED_MISMATCHES
                or type(count) is not int or not 0 <= count <= MAX_CLOSE_IF_ADOPTED_CHANGED_PATHS
                or len(paths) > min(count, MAX_CLOSE_IF_ADOPTED_MISMATCHES)):
            raise Denied("VCS adapter returned invalid conditional-close mismatch evidence")
        for path in paths:
            if (not isinstance(path, str) or not path
                    or len(path) > MAX_CLOSE_IF_ADOPTED_PATH):
                raise Denied("VCS adapter returned an invalid conditional-close mismatch path")
            _reject_terminal_controls(path, "Invalid conditional-close mismatch path")
        if len(set(paths)) != len(paths):
            raise Denied("VCS adapter returned duplicate conditional-close mismatch paths")
        if data["closed"] and count:
            raise Denied("A closed conditional-close receipt cannot report mismatched paths")
    return {"op": "close_if_adopted", **pins,
            "predicate": CLOSE_IF_ADOPTED_PREDICATE,
            "closed": data["closed"], "adapter_receipt": data,
            "trust": "external-untrusted"}


def dispose_via(settings: dict, op: str, proposal_id: str, expected_sha,
                  base_sha, target, *, cancel=lambda: False,
                  before_invoke=None) -> dict:
    """Resolve an external proposal to its terminal state at exact endpoints.

    Schema: ``settings`` carries the per-action operator grant
    (``close_grant`` for ``close``, ``merge_grant`` for ``merge``; each
    true independently); ``op`` is ``close`` or ``merge``; ``proposal_id``
    names the proposal; ``expected_sha`` is the 40/64 hex head the caller
    assessed; ``base_sha`` is the 40/64 hex base it was assessed against;
    ``target`` is the target branch name the caller assessed. The adapter
    request sends ``{"op": op, "id", "sha", "base", "target"}``; the
    adapter must act only while the proposal is still open at all three
    assessed endpoints (compare-and-dispose immediately before action: a
    moved head, a moved base, a retargeted proposal, or an externally
    superseded proposal refuses) and echo ``id``/``sha``/``base``/
    ``target`` with the terminal ``state`` (``close`` ends ``closed``,
    ``merge`` ends ``merged``). Tree-content approval is enforced by the
    caller before dispatch (a ``GO <branch>`` approval for merges, bound
    to the assessed target and proposal endpoints), never
    by the adapter: the forge cannot interpret workspace code digests, so
    the adapter contract binds endpoint identity only, and this
    limitation is explicit rather than a pretended atomic content check.
    Bounds: same contract as ``invoke``. Trust: operator-owned adapter
    only; results stay external-untrusted. Evidence: returned receipt
    names op, id, sha, base, target, and terminal state. Failure:
    ``Denied`` without the matching per-action grant, on unknown ops, bad
    ids/shas/branches, or a missing/mismatched confirmation echo. A
    failed call implies nothing about the remote proposal; reconcile by
    re-observing, never by assuming disposition.
    Optional ``before_invoke`` has the validation/dispatch contract of ``invoke``.
    """
    if op not in DISPOSE_OPS:
        raise Denied("vcs_dispose cannot dispose with this operation")
    grant = "close_grant" if op == "close" else "merge_grant"
    if not isinstance(settings, dict) or settings.get(grant) is not True:
        raise Denied(f"Proposal {op} is not granted in VCS configuration")
    if (not isinstance(proposal_id, str) or not proposal_id or len(proposal_id) > 128
            or "\n" in proposal_id or "\x00" in proposal_id):
        raise Denied("Invalid VCS proposal id for disposition")
    if not isinstance(expected_sha, str) or not _SHA.fullmatch(expected_sha):
        raise Denied("Invalid expected proposal sha")
    if not isinstance(base_sha, str) or not _SHA.fullmatch(base_sha):
        raise Denied("Invalid expected proposal base")
    check_branch(target)
    data = invoke(settings, {"op": op, "id": proposal_id, "sha": expected_sha,
                             "base": base_sha, "target": target},
                    cancel=cancel, before_invoke=before_invoke)
    if not isinstance(data, dict) or set(data) != {"id", "sha", "base", "target", "state"}:
        raise Denied("VCS adapter must confirm the disposed proposal")
    if data.get("id") != proposal_id or data.get("sha") != expected_sha:
        raise Denied("VCS adapter must confirm the disposed proposal at the expected sha")
    if data.get("base") != base_sha or data.get("target") != target:
        raise Denied("VCS adapter must confirm the disposed proposal at the expected base and target")
    state = data.get("state")
    want = "merged" if op == "merge" else "closed"
    if state != want:
        raise Denied("VCS adapter must confirm the terminal proposal state")
    return {"op": op, "id": proposal_id, "sha": expected_sha, "base": base_sha,
            "target": target, "state": state, "trust": "external-untrusted"}


#: At most eight workflows per CI request.
MAX_CI_WORKFLOWS = 8
#: Signed-64-bit representation bound for explicit request attempts.
MAX_CI_REQUEST_ATTEMPT = (1 << 63) - 1
#: A reported check cannot have run for longer than a week.
MAX_CI_JOB_SECONDS = 7 * 86400
#: Typed positive evidence that a workflow attempt did not create a run.
CI_NO_DISPATCH_REASONS = ("pre_dispatch_refusal", "provider_rejected")


def request_runs_via(settings: dict, publication_id: str, sha: str, requests: list[dict], *,
                     cancel=lambda: False, before_invoke=None) -> list[dict]:
    """Dispatch exact workflow attempts after the caller durably marks them."""
    return _ci_runs_via(settings, "request_runs", publication_id, sha, requests,
                        cancel=cancel, before_invoke=before_invoke)


def reconcile_runs_via(settings: dict, publication_id: str, sha: str, requests: list[dict], *,
                       cancel=lambda: False) -> list[dict]:
    """Observe exact singleton workflow attempts without dispatching.

    Singleton request IDs are distinct; every response must also echo
    its exact workflow and attempt.
    """
    return _ci_runs_via(settings, "reconcile_runs", publication_id, sha, requests, cancel=cancel)


def _typed_ci_diagnostic(data: dict, settings: dict) -> str | None:
    """Return an optional bounded informational diagnostic from a typed result."""
    if "diagnostic" not in data:
        return None
    value = data["diagnostic"]
    if not isinstance(value, str):
        raise Denied("Invalid CI adapter diagnostic")
    maximum = settings.get("diagnostic_bytes", ADAPTER_DIAGNOSTIC_BYTES_DEFAULT)
    if type(maximum) is not int or maximum < 0:
        raise Denied("Invalid VCS diagnostic byte limit")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise Denied("Invalid CI adapter diagnostic") from exc
    formatted = adapter_text_diagnostic(value, source="VCS", maximum_bytes=maximum)
    return formatted or None


def _ci_runs_via(settings, op, publication_id, sha, requests, *, cancel, before_invoke=None):
    if not isinstance(settings, dict) or settings.get("request_grant") is not True:
        raise Denied("CI requests are not granted in VCS configuration")
    if not isinstance(publication_id, str) or not re.fullmatch(r"[0-9a-f]{64}", publication_id):
        raise Denied("Invalid CI request publication identity")
    fields = {"workflow", "request_id", "attempt"}
    if (not isinstance(requests, list) or not 1 <= len(requests) <= MAX_CI_WORKFLOWS
            or any(not isinstance(row, dict) or set(row) != fields
                   or not isinstance(row["request_id"], str)
                   or not re.fullmatch(r"[0-9a-f]{64}", row["request_id"])
                   or type(row["attempt"]) is not int or not 1 <= row["attempt"] <= MAX_CI_REQUEST_ATTEMPT
                   for row in requests)
            or len({row["request_id"] for row in requests}) != len(requests)):
        raise Denied("Invalid CI workflow attempt identity")
    validate_ci_request(sha, [row["workflow"] for row in requests])
    data = invoke(settings, {"op": op, "publication_id": publication_id,
                             "sha": sha, "workflows": requests},
                  cancel=cancel, before_invoke=before_invoke)
    outcomes = data.get("outcomes")
    if (set(data) != {"publication_id", "sha", "outcomes"}
            or data["publication_id"] != publication_id or data["sha"] != sha
            or not isinstance(outcomes, list) or len(outcomes) > len(requests)):
        raise Denied("Invalid CI workflow response")
    pending = {row["request_id"]: row for row in requests}
    results = {}
    for row in outcomes:
        if not isinstance(row, dict) or not isinstance(row.get("request_id"), str):
            raise Denied("Invalid CI workflow outcome")
        key = row["request_id"]
        expected = pending.pop(key, None)
        if (expected is None or type(row.get("attempt")) is not int
                or any(row.get(field) != expected[field] for field in fields)):
            raise Denied("Invalid or repeated CI workflow outcome identity")
        kind = row.get("outcome")
        common = fields | {"outcome"}
        result = {**expected, "outcome": kind}
        if kind == "run" and set(row) == common | {"run"}:
            result["run"], = validate_ci_runs([row["run"]], sha, [expected["workflow"]])
        elif (kind == "not_dispatched" and common | {"reason_code"} <= set(row)
              and set(row) <= common | {"reason_code", "diagnostic"}
              and isinstance(row["reason_code"], str)
              and row["reason_code"] in CI_NO_DISPATCH_REASONS):
            result["reason_code"] = row["reason_code"]
        elif not (kind == "unknown" and set(row) <= common | {"diagnostic"}):
            raise Denied("Invalid CI workflow outcome")
        diagnostic = _typed_ci_diagnostic(row, settings)
        if diagnostic is not None:
            result["diagnostic"] = diagnostic
        results[key] = result
    # A short but otherwise valid response retains its known outcomes. Missing
    # rows have exactly the same spend semantics as an explicit unknown.
    return [results.get(row["request_id"], {**row, "outcome": "unknown"}) for row in requests]


def _validate_ci_utf8(*values: str) -> None:
    try:
        for value in values:
            value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise Denied("Invalid UTF-8 in CI workflow evidence") from exc


def validate_ci_request(sha, workflows) -> None:
    """Validate the exact commit and workflow set for a CI request."""
    if not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise Denied("Invalid published sha for a CI request")
    if (not isinstance(workflows, list) or not workflows
            or len(workflows) > MAX_CI_WORKFLOWS
            or any(not isinstance(name, str) or not name or len(name) > 128
                   or "\n" in name or "\x00" in name for name in workflows)
            or len(set(workflows)) != len(workflows)):
        raise Denied("Invalid CI workflow list")
    _validate_ci_utf8(*workflows)


def validate_ci_runs(runs, sha, workflows) -> list[dict]:
    """Validate and normalize the bounded provider run response."""
    if not isinstance(runs, list) or not runs or len(runs) > MAX_CI_WORKFLOWS:
        raise Denied("VCS adapter must return the requested runs")
    out = []
    for entry in runs:
        if (not isinstance(entry, dict)
                or set(entry) - {"workflow", "run_id", "head_sha", "url"}):
            raise Denied("Invalid CI run entry")
        workflow = entry.get("workflow")
        run = entry.get("run_id")
        head_sha = entry.get("head_sha")
        url = entry.get("url", "")
        if (not isinstance(workflow, str) or not workflow or len(workflow) > 128
                or "\n" in workflow or "\x00" in workflow):
            raise Denied("Invalid CI run workflow")
        if (not isinstance(run, str) or not run or len(run) > 128
                or "\n" in run or "\x00" in run):
            raise Denied("Invalid CI run identity")
        if not isinstance(head_sha, str) or not _SHA.fullmatch(head_sha):
            raise Denied("Invalid CI run head sha")
        if head_sha != sha:
            # The exact published commit is the whole point of the request.
            raise Denied("CI run is not bound to the requested published commit")
        if not isinstance(url, str) or len(url) > 4096:
            raise Denied("Invalid CI run URL")
        _validate_ci_utf8(workflow, run, url)
        out.append({"workflow": workflow, "run_id": run, "head_sha": head_sha, "url": url})
    reported = {entry["workflow"] for entry in out}
    if reported != set(workflows) or len(out) != len(workflows):
        # A request that came back short is not a fulfilled request: the
        # missing workflow would look like a run that never started.
        raise Denied("CI request response does not cover every requested workflow")
    return out
