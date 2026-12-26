"""Durable sandbox checks on frozen inputs, independent of model work units.

Only explicitly granted check jobs use this queue. They never execute on the
host or mutate the live workspace. A separate runner owns compute slots; a model
can continue work or finish while its job runs. Results are not acceptance until
claimed against the current source and execution configuration.
"""
from __future__ import annotations
import contextlib
import hashlib
import json
import stat
import os
import re
import dataclasses
import datetime as dt
import shutil
import time
import math
from pathlib import Path
from .admission import check_slot_exclusion
from .config import MEBIBYTE_BYTES, outcome_effects
from .errors import Busy, CaptureLimitExceeded, Denied, LimitExceeded
from .fs import text_preview, canonical, digest, lock, mkdir, now, read_json, safe_read, safe_read_managed, write_json, loads_finite, DIGEST, MTIME_HINT_STEP_NS, SCRIPT_MAX
from .ledger import generation as _domain_generation
from .sandbox import Sandbox, cleanup, cleanup_refused, scratch_selection
from .acceptance import MAX_CHECK_REQUEST_SEQUENCE, valid_environment_bounds, validate_request, validate_result, write_job


class _SharedCheckCaptureRefused(Exception):
    """The optional prompt projection could not inspect the live workspace."""


def execution_key(config):
    sandbox = dataclasses.asdict(config.sandbox)
    # Sharing controls do not change command execution or compiler artifacts.
    # Keep pre-sharing queued jobs and evidence valid across feature activation.
    for key in ('check_reuse', 'check_input_files', 'check_input_bytes'):
        sandbox.pop(key, None)
    return digest(canonical({'sandbox': sandbox,
                             'command_seconds': config.limits.command_seconds,
                             'output_bytes': config.limits.output_bytes}))


def root(project):
    return project.root / 'check-jobs'


def _positive_finite_deadline(value):
    """Normalize a recorded epoch bound, refusing overflow and non-finite values."""
    if type(value) not in (int, float):
        return None
    try:
        deadline = float(value)
    except (OverflowError, ValueError):
        return None
    if not math.isfinite(deadline) or deadline <= 0:
        return None
    return deadline


def job_role(job_id):
    """The container role a job owns.

    The role names the job's own containers, so ordinary role cleanup never
    touches them and one job's cleanup never touches another's.
    """
    return 'check-' + job_id[:MAX_CHECK_JOB_ROLE_ID_SUFFIX_CHARS]


#: A purpose is a short opaque label: it names a demand, never a path.
PURPOSE_MAX = 64
#: Preserve the existing check-container role identity suffix format.
MAX_CHECK_JOB_ROLE_ID_SUFFIX_CHARS = 24
#: Bound each public check-job summary projection.
MAX_CHECK_JOB_PROJECTION_ROWS = 32
#: Bound one in-unit steer batch, independent of the model-visible job page.
MAX_CHECK_STEER_NOTIFICATIONS = 8
#: Bound one incremental completion-change read and the carried candidate set.
MAX_CHECK_STEER_CHANGE_ROWS = 32
#: Bound each host-owned steer notification, including its fixed framing.
MAX_CHECK_STEER_MESSAGE_BYTES = 1024
MAX_CHECK_STEER_JOB_ID_CHARS = 128
#: Keep each per-job command preview small and useful.
MAX_CHECK_JOB_COMMAND_PREVIEW_ITEMS = 4
#: Fixed short text excerpt for commands and prior-run identities.
MAX_CHECK_JOB_SHORT_PREVIEW_CHARS = 128
#: Short digest fingerprint shown only in safe input-refusal diagnostics.
MAX_CHECK_JOB_INPUT_FINGERPRINT_CHARS = 12
#: Fixed check-job diagnostic and execution-result excerpt.
MAX_CHECK_JOB_TEXT_PREVIEW_CHARS = 512
#: Bound the encoded shared-check capture error before decoding it for display.
MAX_CHECK_CAPTURE_ERROR_BYTES = 256
#: Command-evidence IDs use 32 lower-case hexadecimal characters.
MAX_COMMAND_EVIDENCE_ID_HEX_CHARS = 32
#: Bound command-evidence IDs returned by one logs listing.
MAX_COMMAND_EVIDENCE_LIST_ROWS = 32
_COMMAND_EVIDENCE_ID = re.compile(
    rf'[a-f0-9]{{{MAX_COMMAND_EVIDENCE_ID_HEX_CHARS}}}\Z')
#: Bound transient memory while hashing one frozen check input.
CHECK_INPUT_HASH_CHUNK_BYTES = MEBIBYTE_BYTES
#: Canonical JSON escapes control characters; allow expansion plus a record envelope.
COMMAND_EVIDENCE_OUTPUT_MULTIPLIER = 8
COMMAND_EVIDENCE_ENVELOPE_BYTES = MEBIBYTE_BYTES


def purpose_label(purpose):
    """Validate the caller's own label for what a demand is for.

    The label says only which of the caller's own demands a later request
    replaces. It carries no authority: it never selects another role's
    evidence, never shortens a bound and never makes a result acceptable.
    """
    if purpose is None:
        return None
    if not isinstance(purpose, str) or not 1 <= len(purpose) <= PURPOSE_MAX:
        raise Denied('Invalid check job purpose')
    if not purpose.strip() or not all(character.isprintable() for character in purpose):
        raise Denied('Invalid check job purpose')
    if '/' in purpose or '\\' in purpose:
        raise Denied('Invalid check job purpose')
    return purpose


def read_retained_json(project, relative):
    """Read bounded managed state without following links or partial writes."""
    try:
        data = safe_read_managed(project.root, relative, project.config.limits.file_bytes)
    except FileNotFoundError:
        return None
    except (Denied, LimitExceeded, OSError) as exc:
        raise Denied('Retained check state unavailable') from exc
    try:
        return loads_finite(data)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise Denied('Retained check state unavailable') from exc


def raw_read(project, job_id):
    if not isinstance(job_id, str) or not DIGEST.fullmatch(job_id):
        raise Denied('Invalid check job ID')
    value = read_retained_json(project, f'check-jobs/{job_id}/job.json')
    if not isinstance(value, dict) or value.get('id') != job_id:
        raise Denied('Check job unavailable')
    validate_request(value)
    return value


def _indexed_jobs(project, query, parameters=()):
    from .acceptance import _jobs
    with _jobs(project) as db:
        rows = db.execute(query, parameters).fetchall()
    result = []
    for job_id, raw in rows:
        try:
            value = json.loads(raw)
        except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
            raise Denied('Invalid indexed check job') from exc
        if not isinstance(value, dict) or value.get('id') != job_id:
            raise Denied('Invalid indexed check job')
        result.append(value)
    return result


def _shared_candidate(project, key):
    rows = _indexed_jobs(
        project,
        "SELECT id,job FROM check_jobs WHERE valid=1 AND shared_key=? AND shared_job IS NULL "
        "AND detached=0 AND cancel_requested=0 AND "
        "(status IN ('queued','running') OR (status='completed' AND passed=1)) "
        "ORDER BY created_at,id LIMIT 1",
        (key,))
    return rows[0] if rows else None



def read(project, job_id):
    job = raw_read(project, job_id)
    if job.get('shared_job') and not job.get('detached'):
        original = raw_read(project, job['shared_job'])
        for key in ('status', 'passed', 'error', 'finished_at', 'cache_input', 'cache_input_empty', 'shared_key', 'cache_diagnostics'):
            if key in original:
                job[key] = original[key]
    elif job.get('detached'):
        job.update(status='cancelled', passed=False)
    return job



def _merge_latest(job, latest):
    """Merge state owned by another writer of the same job record."""
    for key in ('detached', 'acknowledged', 'replaced_by', 'purpose'):
        if key in latest:
            job[key] = latest[key]


def save_execution(project, job):
    # Execution progress and subscription state have different writers.
    with lock(project.root / 'locks/check-jobs.lock'):
        latest = raw_read(project, job['id'])
        # The purpose is stated on the record while the runner holds an
        # older view of it, so the record's own label is merged here too;
        # otherwise the write-back would drop it and the demand would stop
        # matching the later request that replaces it.
        _merge_latest(job, latest)
        write_job(project, job['id'], job)


def _configured_input_bounds(project):
    return {'files': project.config.sandbox.check_input_files,
            'bytes': project.config.sandbox.check_input_bytes}


def _mount_fingerprint(project, bounds):
    """Fingerprint local dependencies within validated, explicit traversal bounds."""
    if not valid_environment_bounds(bounds):
        return None
    config = project.config
    if config.sandbox.network != 'none' or not re.fullmatch(r'(?:.*@)?sha256:[a-f0-9]{64}', config.sandbox.image):
        return None
    def stamp(st):
        return (st.st_dev, st.st_ino, st.st_mode, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
    with lock(project.root / 'locks/check-inputs.lock'):
        cache_path = project.root / 'check-inputs.json'
        cached = read_json(cache_path, {})
        if not isinstance(cached, dict):
            cached = {}
        entries = {}
        total_bytes = 0
        try:
            for mount in config.sandbox.mounts:
                base = Path(mount['source'])
                pending = [base]
                while pending:
                    path = pending.pop()
                    if len(entries) >= bounds['files']:
                        return None
                    st = path.lstat()
                    identity = list(stamp(st))
                    key = str(path)
                    if stat.S_ISDIR(st.st_mode):
                        children = []
                        for child in path.iterdir():
                            # A directory and its children must fit even before
                            # traversing the children; never list an unbounded tree.
                            if len(entries) + len(pending) + len(children) + 1 >= bounds['files']:
                                return None
                            children.append(child)
                        children.sort()
                        pending.extend(reversed(children))
                        value = {'stat': identity, 'children': [c.name for c in children]}
                    elif stat.S_ISREG(st.st_mode):
                        total_bytes += st.st_size
                        if total_bytes > bounds['bytes']:
                            return None
                        old = cached.get(key)
                        if not isinstance(old, dict):
                            old = {}
                        if os.name == 'posix' and old.get('stat') == identity and old.get('digest'):
                            content = old['digest']
                        else:
                            with path.open('rb') as handle:
                                # Path and handle stat fields need not have identical
                                # representations on Windows. Compare like with like,
                                # and bind the open handle to the current named file.
                                opened = stamp(os.fstat(handle.fileno()))
                                with path.open('rb') as named:
                                    if not os.path.sameopenfile(handle.fileno(), named.fileno()):
                                        return None
                                content = hashlib.file_digest(handle, 'sha256').hexdigest()
                                if stamp(os.fstat(handle.fileno())) != opened:
                                    return None
                        value = {'stat': identity, 'digest': content}
                    elif stat.S_ISLNK(st.st_mode):
                        target = os.readlink(path)
                        if Path(target).is_absolute() or not (path.parent / target).resolve().is_relative_to(base.resolve()):
                            return None
                        value = {'stat': identity, 'symlink': target}
                    else:
                        return None
                    if stamp(path.lstat()) != tuple(identity):
                        return None
                    entries[key] = value
            # Catch additions/removals or edits while traversing another subtree.
            if any(list(stamp(Path(k).lstat())) != v['stat'] for k, v in entries.items()):
                return None
        except OSError:
            return None
        if entries != cached:
            write_json(cache_path, entries)
        return digest(canonical(entries))


def environment(project, *, bounds=None):
    """Fingerprint observed local dependencies; never share network/tag inputs.

    File digests are cached only against complete local stat identities. The
    identity itself also participates in the receipt, so even a dependency
    changed and restored during execution invalidates it on POSIX filesystems.
    Unsupported files or concurrent edits disable reuse rather than execution.
    """
    if not project.config.sandbox.check_reuse:
        return None
    return _mount_fingerprint(project, _configured_input_bounds(project) if bounds is None else bounds)


def execution_environment(project, job):
    """Revalidate with the bounds that originally bound this job's environment.

    Reuse policy may change after submission, but validation must stay bounded.
    Missing or malformed retained bounds fail closed, never falling back to
    current configuration or an unbounded scan. Bounds are validation metadata,
    not execution identity or sharing inputs.
    """
    return _mount_fingerprint(project, job.get('environment_bounds'))


class CacheOwned(Busy):
    """The cache lock is held; no owner identity is implied."""


@contextlib.contextmanager
def cache_guard(project, *, blocking=True):
    """Cache precedes queue exclusion everywhere; never hash under queue lock."""
    if not project.config.sandbox.check_cache_paths:
        yield
        return
    guard = lock(project.root / 'locks/check-cache.lock', blocking=blocking)
    try:
        guard.__enter__()
    except Busy as exc:
        raise CacheOwned('Configured check cache busy; retry after its owner releases it') from exc
    try:
        yield
    finally:
        guard.__exit__(None, None, None)


def _entry_stamp(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _observed_entry(project, relative, observed):
    path = project.root
    for part in relative.parts:
        path /= part
        try:
            info = path.lstat()
        except FileNotFoundError:
            observed.setdefault(path, None)
            return None
        if (stat.S_ISLNK(info.st_mode)
                or getattr(info, 'st_file_attributes', 0) & 0x400
                or path != project.root / relative and not stat.S_ISDIR(info.st_mode)):
            raise Denied('Unsafe build cache path')
        observed.setdefault(path, _entry_stamp(info))
    return info


@contextlib.contextmanager
def _pinned_open(project, relative, directory, observed):
    from . import platform
    # Pin every component on POSIX. The portable fallback checks named
    # components before/after use, like safe_read's documented fallback.
    if platform.HAS_OPENAT and platform.HAS_DIR_FD:
        fd = os.open(project.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            for index, part in enumerate(relative.parts):
                flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
                if directory or index < len(relative.parts) - 1:
                    flags |= os.O_DIRECTORY
                child = os.open(part, flags, dir_fd=fd)
                os.close(fd)
                fd = child
            yield fd
        finally:
            os.close(fd)
    else:
        _observed_entry(project, relative, observed)
        yield project.root / relative
        _observed_entry(project, relative, observed)


def cache_input(project, *, diagnostic=None, state=None):
    """Fingerprint configured pre-execution trees while holding cache_guard.

    None means unbound, never empty. Count directories and absent names as
    entries too, and stream file bytes within the existing dependency bounds.
    Permissions and mtimes participate as command-visible inputs; inode/ctime
    only detect concurrent edits. Moving an otherwise unchanged tree into/out
    of a workspace must not change its identity. Hardlinks are bound only when
    every name of their inode is found inside these trees. Bind their topology
    by a deterministic relative name, not by a host inode number. Each name
    still counts against both traversal and byte bounds. On failure, diagnostic
    optionally receives a bounded reason and safe cache-relative path. On a
    successful traversal, state (when supplied) receives the execution-input
    emptiness classification from those same validated entries.
    """
    from .fs import _same_file
    names = project.config.sandbox.check_cache_paths
    if not names:
        return None  # Preserve scopes/identities for no-cache configurations.
    base = Path('check-cache') / execution_key(project.config)
    configured = {base / name for name in names}
    observed, entries, hardlinks = {}, {}, {}
    total = 0


    def unbound(reason='unstable', relative=None):
        if diagnostic is not None:
            diagnostic['reason'] = reason
            path = relative.relative_to(base).as_posix() if relative is not None else ''
            # Cache names are untrusted command output, not host diagnostics.
            if (path and len(path) <= 256 and all(part not in ('.', '..') for part in path.split('/'))
                    and re.fullmatch(r'[A-Za-z0-9_. /-]+', path)):
                diagnostic['path'] = path
        return None

    try:
        pending = [base / name for name in reversed(names)]
        while pending:
            relative = pending.pop()
            if len(entries) >= project.config.sandbox.check_input_files:
                return unbound('entry_limit', relative)
            info = _observed_entry(project, relative, observed)
            key = relative.relative_to(base).as_posix()
            if info is None:
                entries[key] = {'absent': True}
                continue
            value = {'mode': stat.S_IMODE(info.st_mode), 'mtime_ns': info.st_mtime_ns}
            if stat.S_ISDIR(info.st_mode):
                children = []
                with _pinned_open(project, relative, True, observed) as node, os.scandir(node) as listing:
                    if isinstance(node, int) and not _same_file(info, os.fstat(node)):
                        return unbound(relative=relative)
                    for child in listing:
                        if len(entries) + len(pending) + len(children) + 1 >= project.config.sandbox.check_input_files:
                            return unbound('entry_limit', relative)
                        children.append(child.name)
                children.sort()
                value['children'] = children
                pending.extend(relative / name for name in reversed(children))
            elif stat.S_ISREG(info.st_mode) and info.st_nlink >= 1 and relative not in configured:
                total += info.st_size
                if total > project.config.sandbox.check_input_bytes:
                    return unbound('byte_limit', relative)
                with _pinned_open(project, relative, False, observed) as node:
                    stream = os.fdopen(os.dup(node), 'rb') if isinstance(node, int) else node.open('rb')
                    with stream:
                        before = os.fstat(stream.fileno())
                        if not stat.S_ISREG(before.st_mode) or not _same_file(info, before):
                            return unbound(relative=relative)
                        hasher, remaining = hashlib.sha256(), info.st_size
                        while remaining:
                            data = stream.read(min(remaining, CHECK_INPUT_HASH_CHUNK_BYTES))
                            if not data:
                                return unbound(relative=relative)
                            remaining -= len(data)
                            hasher.update(data)
                        if stream.read(1) or _entry_stamp(os.fstat(stream.fileno())) != _entry_stamp(before):
                            return unbound(relative=relative)
                        value['digest'] = hasher.hexdigest()
                if info.st_nlink > 1:
                    if not info.st_ino:
                        return unbound(relative=relative)  # No trustworthy identity for link accounting.
                    identity = (info.st_dev, info.st_ino)
                    prior, members = hardlinks.setdefault(identity, (_entry_stamp(info), []))
                    if prior != _entry_stamp(info):
                        return unbound(relative=relative)
                    members.append(key)
            else:
                return unbound('unsafe_entry', relative)
            entries[key] = value
        for prior, members in hardlinks.values():
            if len(members) != prior[3]:  # st_nlink includes names outside our trees.
                return unbound('unsafe_entry', base / min(members))
            first = min(members)
            for key in members:
                entries[key]['hardlink'] = first
        for path, before in observed.items():
            try:
                after = _entry_stamp(path.lstat())
            except FileNotFoundError:
                after = None
            if after != before:
                return unbound(relative=relative)
        if state is not None:
            state['empty'] = all(value.get('absent') or value.get('children') == []
                                 for value in entries.values())
        return digest(canonical({'names': list(names), 'entries': entries}))
    except (OSError, Denied, ValueError, UnicodeError):
        return unbound('unsafe_or_unreadable', relative)


def reset_cache(project):
    """Discard only this execution's cache, under cache_guard, without link traversal."""
    from . import platform
    from .fs import _check_read_components
    name = execution_key(project.config)
    try:
        if platform.HAS_OPENAT and platform.HAS_DIR_FD and shutil.rmtree.avoids_symlink_attacks:
            fd = os.open(project.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                child = os.open('check-cache', os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                os.close(fd)
                fd = child
                info = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if stat.S_ISDIR(info.st_mode):
                    shutil.rmtree(name, dir_fd=fd)
                else:
                    os.unlink(name, dir_fd=fd)
            finally:
                os.close(fd)
        else:
            # Portable fallback: commands are quiescent and cache ownership is
            # exclusive. rmtree never descends Windows directory junctions.
            parent = _check_read_components(project.root, 'check-cache', ('check-cache',))
            target = parent / name
            info = target.lstat()
            if stat.S_ISLNK(info.st_mode):
                target.unlink()
            elif getattr(info, 'st_file_attributes', 0) & 0x400:
                target.rmdir() if stat.S_ISDIR(info.st_mode) else target.unlink()
            elif stat.S_ISDIR(info.st_mode):
                shutil.rmtree(target)
            else:
                target.unlink()
    except FileNotFoundError:
        pass
    except (OSError, Denied):
        raise Denied('Configured check cache reset failed') from None


def recover_cache(project, job, phase, *, state=None):
    diagnostic = {'phase': phase, 'reason': 'unstable'}
    current = cache_input(project, diagnostic=diagnostic, state=state)
    if current is not None:
        return current
    job.setdefault('cache_diagnostics', []).append(diagnostic)
    try:
        reset_cache(project)
        current = cache_input(project, state=state)
        if current is None:
            raise Denied('Clean cache cannot be bound')
        return current if phase == 'input' else None
    except Denied:
        diagnostic['reason'] = 'reset_failed'
        raise Denied('Configured check cache reset failed') from None


def cache_matches(project, job, current):
    return (job.get('kind') != 'verify' or not project.config.sandbox.check_cache_paths
            or current is not None and job.get('cache_input') == current)


# A retained build tree is kept together with the source paths, content digests,
# executable bits and modification times it was built from. Times can request a
# rebuild for changed inputs, but build tools may not notice a removed wildcard
# prerequisite; removals and rebound path-set changes discard retained outputs.
CACHE_IDENTITY_NAME = '.identity.json'
PENDING_IDENTITY_NAME = 'identity.pending.json'
CACHE_IDENTITY_VERSION = 1
MAX_CACHE_IDENTITY_BYTES = 4 * MEBIBYTE_BYTES
CACHE_IDENTITY_OUTPUT_ENTRIES = 250_000  # bounded walk of the retained outputs


def _source_set_digest(files):
    """Bind an input identity to its complete set of source paths."""
    return digest(canonical(sorted(files)))


def cache_base(project):
    return project.root / 'check-cache' / execution_key(project.config)


def _identity(value):
    """Validate one source identity, returning its normalized form or None."""
    if (not isinstance(value, dict)
            or set(value) != {'version', 'cache_input', 'output_mtime_ns', 'files'}
            or type(value['version']) is not int or value['version'] != CACHE_IDENTITY_VERSION
            or not isinstance(value['cache_input'], str) or not DIGEST.fullmatch(value['cache_input'])
            or type(value['output_mtime_ns']) is not int or value['output_mtime_ns'] < 0
            or not isinstance(value['files'], dict)):
        return None
    files = {}
    for name, entry in value['files'].items():
        if (not isinstance(name, str)
                or not isinstance(entry, list) or len(entry) != 3
                or not isinstance(entry[0], str) or not DIGEST.fullmatch(entry[0])
                or type(entry[1]) is not int or entry[1] not in (0, 1)
                or type(entry[2]) is not int or entry[2] < 0):
            return None
        files[name] = (entry[0], entry[1], entry[2])
    return {'version': CACHE_IDENTITY_VERSION, 'cache_input': value['cache_input'],
            'output_mtime_ns': value['output_mtime_ns'], 'files': files}


def _read_cache_identity(project):
    """Return the retained source identity, or None when it cannot be trusted."""
    try:
        value = read_json(cache_base(project) / CACHE_IDENTITY_NAME, None,
                          max_bytes=MAX_CACHE_IDENTITY_BYTES)
    except (Denied, LimitExceeded, OSError, ValueError, UnicodeError, RecursionError):
        return None
    return _identity(value)


def apply_cache_identity(project, capture, workspace, current):
    """Reapply source times unless a previously recorded path disappeared.

    ``current`` is the cache fingerprint the caller just measured. Content and
    executable-bit changes can use newer source times to request a rebuild, but
    a removed path can disappear from a build tool's wildcard prerequisites.
    In that case no surviving timestamp can invalidate the old output, so the
    entire retained cache is discarded. The returned identity is name ->
    [digest, executable, time], or None when no cache applies.
    """
    if not project.config.sandbox.check_cache_paths or current is None:
        return None
    identity = _read_cache_identity(project)
    removed = (identity is not None
               and bool(identity['files'].keys() - capture['files'].keys()))
    if removed:
        reset_cache(project)
        identity = None
    elif identity is not None and identity['cache_input'] != current:
        identity = None
    latest = 0
    if identity is not None:
        latest = identity['output_mtime_ns']
        for _, _, mtime in identity['files'].values():
            latest = max(latest, mtime)
    fresh = latest + MTIME_HINT_STEP_NS
    applied = {}
    for name, entry in capture['files'].items():
        executable = 1 if entry.get('executable') else 0
        recorded = identity['files'].get(name) if identity is not None else None
        path = workspace / name
        try:
            if removed:
                mtime = fresh
                os.utime(path, ns=(mtime, mtime))
            elif recorded is not None and recorded[0] == entry['sha256'] and recorded[1] == executable:
                mtime = recorded[2]
                os.utime(path, ns=(mtime, mtime))
            elif identity is not None:
                mtime = fresh
                os.utime(path, ns=(mtime, mtime))
            else:
                mtime = path.stat().st_mtime_ns
        except OSError:
            continue
        applied[name] = [entry['sha256'], executable, mtime]
    return applied


def _retained_output_time(project):
    """Newest modification time in the retained build trees, or None if unbounded."""
    newest, seen = 0, 0
    for name in project.config.sandbox.check_cache_paths:
        tree = cache_base(project) / name
        if not tree.is_dir() or tree.is_symlink():
            continue
        for directory, dirs, files in os.walk(tree):
            seen += len(dirs) + len(files)
            if seen > CACHE_IDENTITY_OUTPUT_ENTRIES:
                return None
            for entry in files:
                try:
                    info = os.lstat(os.path.join(directory, entry))
                except OSError:
                    return None
                if stat.S_ISREG(info.st_mode):
                    newest = max(newest, info.st_mtime_ns)
    return newest


def _retime_tree(tree, fresh):
    """Give every regular file of a staged tree one time later than the cache."""
    for directory, _, files in os.walk(tree):
        for name in files:
            path = os.path.join(directory, name)
            try:
                if not stat.S_ISREG(os.lstat(path).st_mode):
                    continue
                os.utime(path, ns=(fresh, fresh))
            except OSError:
                continue


def refresh_cache_identity(project, job):
    """Reconcile a rebound cache before staging it, returning its new identity.

    A cache written after submission can belong to a different source-path
    set. Retiming the staged tree cannot invalidate an output whose wildcard
    prerequisite was removed, so a missing identity or one not bound to the
    current cache fingerprint and source set discards the retained output tree.
    A matching identity may be retimed to request rebuilds for content changes.
    No prepared identity is kept after a rebound.
    """
    directory = root(project) / job['id']
    identity = _read_cache_identity(project)
    expected = job.get('cache_source_set')
    if (identity is None or identity['cache_input'] != job.get('cache_input')
            or _source_set_digest(identity['files']) != expected):
        reset_cache(project)
        state = {}
        current = cache_input(project, state=state)
        if current is None:
            raise Denied('Configured check cache reset failed')
        job['cache_input'] = current
        job['cache_input_empty'] = state['empty']
    else:
        newest = _retained_output_time(project)
        if newest is None:
            reset_cache(project)
            state = {}
            current = cache_input(project, state=state)
            if current is None:
                raise Denied('Configured check cache reset failed')
            job['cache_input'] = current
            job['cache_input_empty'] = state['empty']
        else:
            fresh = max(newest, time.time_ns()) + MTIME_HINT_STEP_NS
            _retime_tree(directory / 'input', fresh)
    with contextlib.suppress(OSError):
        (directory / PENDING_IDENTITY_NAME).unlink()
    return job['cache_input']


def keep_cache_identity(project, directory, record):
    """Keep the prepared source identity with the cache a completed check returned.

    The pending identity was written when the input tree was prepared, so it
    describes exactly the tree the check ran on. It is kept only when the source
    tree stayed unchanged: otherwise its times could vouch for outputs built
    from other content.
    """
    pending = directory / PENDING_IDENTITY_NAME
    try:
        if record is None or not (record.get('unchanged_during_verification')
                                  and record.get('dependencies_unchanged')):
            return
        try:
            value = read_json(pending, None, max_bytes=MAX_CACHE_IDENTITY_BYTES)
        except (Denied, LimitExceeded, OSError, ValueError, UnicodeError, RecursionError):
            return
        newest = _retained_output_time(project)
        if newest is None or not isinstance(value, dict) or set(value) != {'files'}:
            return
        identity = _identity({'version': CACHE_IDENTITY_VERSION,
                              'cache_input': record.get('cache_output'),
                              'output_mtime_ns': newest, 'files': value['files']})
        if identity is None or len(canonical(identity)) > MAX_CACHE_IDENTITY_BYTES:
            return
        try:
            write_json(cache_base(project) / CACHE_IDENTITY_NAME, identity, durable=False)
        except (OSError, Denied):
            pass  # A hint that cannot be kept costs a rebuild, never a check.
    finally:
        with contextlib.suppress(OSError):
            pending.unlink()


def reusable(job):
    return (not job.get('cache_binding_pending') and not job.get('scratch_paths') and not job.get('shared_job') and not job.get('detached')
            and (job.get('status') in ('queued', 'running')
                 or job.get('status') == 'completed' and job.get('passed')))


def _discovery(project, discovery=None):
    """Reuse a caller's discovery snapshot or read one from the acceptance index."""
    if discovery is None:
        from .acceptance import discover
        discovery = discover(project)
    return discovery


def available(context, *, validate=True, discovery=None):
    """Discover bounded candidates; validate dependencies only on tool use."""
    if ('check_job' not in context.role.capabilities
            or not context.config.sandbox.check_reuse or context.role.workspace == 'none'):
        return []
    key = execution_key(context.config)
    discovery = _discovery(context.project, discovery)
    candidates = [j for j in discovery[0].values() if reusable(j)
                  and j.get('environment') is not None and j.get('execution') == key]
    if not candidates:
        return []
    context.close_exec()
    try:
        capture = (context.project.snapshots.capture_files(
            context.workspace, persist=False) if not validate else
            context.project.snapshots.capture_files(context.workspace))
    except (CaptureLimitExceeded, Denied, OSError) as exc:
        if validate:
            raise
        raise _SharedCheckCaptureRefused(str(exc)) from exc
    if capture['skipped']:
        return []
    candidates = [j for j in candidates if j.get('code_digest') == capture['code_digest']]
    if not candidates:
        return []
    if validate:
        env = environment(context.project)
        with cache_guard(context.project, blocking=False):
            current = cache_input(context.project)
            candidates = [j for j in candidates if env is not None and j['environment'] == env
                          and cache_matches(context.project, j, current)]
    return [
        {**summary(job, context.project, viewer=context.role.name), 'requires_input_check': not validate}
        for job in candidates[:MAX_CHECK_JOB_PROJECTION_ROWS]
    ]


def join(context, job_id):
    if job_id not in {j['id'] for j in available(context)}:
        raise Denied('No matching reusable check')
    project = context.project
    with cache_guard(project, blocking=False):
        current = cache_input(project)
        with lock(project.root / 'locks/check-jobs.lock'):
            original = raw_read(project, job_id)
            if (not reusable(original) or not cache_matches(project, original, current)
                    or (root(project) / job_id / 'cancel.json').exists()):
                raise Denied('Check no longer reusable')
            return _subscribe(context, original)


def _delivered_summary(context, job_id, owner):
    """Return the summary, durably acknowledging a synchronously delivered success.

    A completed, passed result returned synchronously in this response must
    not remain an unread wake. Only the returned request's own record is
    marked; queued/running and unsuccessful results stay unread until the
    normal result-read path, and ownership, execution and evidence are kept.
    The caller holds check-jobs.lock, so the mark is written directly.
    """
    project = context.project
    job = read(project, job_id)
    if (job.get('role') == owner and job.get('status') == 'completed'
            and job.get('passed') is True and not job.get('acknowledged')):
        raw = raw_read(project, job_id)
        if raw.get('role') == owner:
            raw['acknowledged'] = True
            write_job(project, job_id, raw)
            job = read(project, job_id)
    return summary(job, project, viewer=context.role.name)


def _demand_owner(context):
    """Resolve the role owning a check demand and require its authority."""
    receiver = getattr(context, 'spend_role', None) if getattr(context, 'delegated_child', False) else None
    owner = receiver.name if receiver is not None else context.role.name
    if receiver is not None and 'check_job' not in receiver.capabilities:
        raise Denied('Delegated checks require check_job on the receiving parent')
    return owner


def _check_role(project, role):
    """The role's settings when it may use check jobs, else None.

    Every entry point applies the same authority rule: the role must exist and
    declare the check_job capability. One predicate keeps listing, waiting and
    waking from disagreeing about which roles may use check jobs.
    """
    settings = project.config.roles.get(role)
    if settings is None or 'check_job' not in settings.capabilities:
        return None
    return settings


def _subscribe(context, original, *, purpose=None, request=None, request_id=None,
               request_sequence=None, request_fresh=None, request_bounds=None, request_reuse=None):
    owner = _demand_owner(context)
    if request_id is None and original['run'] == context.run_dir.name and original['role'] == owner:
        return _delivered_summary(context, original['id'], owner)
    job_id = request_id or digest(canonical({'shared_job': original['id'], 'run': context.run_dir.name, 'role': owner}))
    path = root(context.project) / job_id / 'job.json'
    if path.exists():
        return _delivered_summary(context, job_id, owner)
    # A terminal reusable result is returned synchronously in this response;
    # recording a second unread completion would manufacture a later wake.
    # Queued/running subscriptions remain unread until the normal result path.
    already_delivered = (original.get('status') == 'completed'
                         and original.get('passed') is True)
    job = {**original, 'id': job_id, 'shared_job': original['id'], 'role': owner,
           'producer_role': context.role.name, 'run': context.run_dir.name,
           'created_at': now(), 'acknowledged': already_delivered}
    job.pop('cache_request', None)
    job.pop('request_sequence', None)
    if request is not None:
        job['cache_request'] = request
        job['request_sequence'] = request_sequence
        # The subscription states the subscriber's own durable request
        # identity, never the original's execution-bound fields.
        job['fresh'] = request_fresh
        job['environment_bounds'] = dict(request_bounds) if isinstance(request_bounds, dict) else request_bounds
        job['inputs_bound_required'] = request_reuse
    for key in ('acceptance_scope', 'acceptance_receipt_id', 'acceptance_retention_refusal'):
        job.pop(key, None)  # Only the original execution produces proof.
    # The subscription states the subscriber's own demand. The shared job
    # keeps its own label, because a purpose never crosses a role boundary.
    if purpose is None:
        job.pop('purpose', None)
    else:
        job['purpose'] = purpose
    write_job(context.project, job_id, job)
    os.utime(root(context.project), None)
    return summary(read(context.project, job_id), context.project, viewer=context.role.name)


def _release_locked(project, ids, *, protect=frozenset()):
    """Release source-owned candidates under check-jobs.lock, never unknown state.

    The index selects candidates and reverse subscription edges. Only selected
    trees are inspected; indexed wait IDs are edges, prose citations are not.
    owner.lock is nonblocking (runners acquire it before check-jobs.lock).
    """
    from . import acceptance
    from .check_job_index import TERMINAL
    try:
        with acceptance._jobs(project, locked=True) as db:
            if db.execute('SELECT 1 FROM check_jobs WHERE valid=0 LIMIT 1').fetchone():
                return  # An invalid record can conceal any reference.
            if db.execute('SELECT 1 FROM check_waits WHERE job_id IS NULL LIMIT 1').fetchone():
                return  # An unreadable wait can point to any job.
    except (Denied, LimitExceeded, OSError, ValueError, RecursionError):
        return
    ids = tuple(ids)
    requested_ids = set(ids)
    retry_originals = set()
    for job_id in ids:
        if job_id in protect:
            continue
        try:
            with acceptance._jobs(project, locked=True) as db:
                wait = db.execute('SELECT 1 FROM check_waits WHERE job_id=? LIMIT 1', (job_id,)).fetchone()
                row = db.execute('SELECT job FROM check_jobs WHERE id=? AND valid=1', (job_id,)).fetchone()
                edge = db.execute('SELECT 1 FROM check_jobs WHERE shared_job=? LIMIT 1', (job_id,)).fetchone()
            if wait or row is None or edge:
                continue
            job = acceptance.read_job(project, job_id)
            if canonical(job).decode() != row[0]:
                continue  # Out-of-band changes require index audit, not deletion.
            acceptance._inspect_evidence(project, job)
            if (job.get('acknowledged') is not True
                    or not job.get('shared_job') and job.get('status') not in TERMINAL
                    or job.get('status') == 'cleanup_failed'
                    or job.get('acceptance_scope') is not None and not job.get('acceptance_receipt_id')):
                continue
            if job.get('shared_job'):
                original = acceptance.read_job(project, job['shared_job'])
                if (original.get('shared_job') or original.get('status') not in TERMINAL
                        or original.get('status') == 'cleanup_failed'):
                    continue
            directory = root(project) / job_id
            # Never follow links or remove unsafe/ambiguous trees, including
            # links in frozen input/output and a linked owner lock.
            pending = [directory]
            while pending:
                path = pending.pop()
                acceptance._present(project.root, path.relative_to(project.root).as_posix())
                info = path.lstat()
                if stat.S_ISDIR(info.st_mode):
                    pending.extend(path.iterdir())
                elif not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise Denied('Unsafe check job tree')
            with lock(directory / 'owner.lock', blocking=False):
                pass
            # Close the probe before removal (Windows cannot unlink an open
            # CRT lock file). check-jobs.lock still excludes execution: a stale
            # runner must re-read the terminal/missing job before starting.
            with project.ledger.write('check_jobs', [job_id]):
                shutil.rmtree(directory)
            original_id = job.get('shared_job')
            if isinstance(original_id, str):
                retry_originals.add(original_id)
        except (Denied, Busy, LimitExceeded, OSError, ValueError, RecursionError):
            continue  # Unknown ownership, evidence or reference state is a pin.
    # Removing the last typed subscription edge may make its original
    # releasable. Retry only that exact parent; passing the same source-stale
    # candidate set also preserves source-owned invalidation, while an
    # otherwise reusable execution remains owned by its input lifecycle.
    parents = []
    for original_id in sorted(retry_originals):
        if original_id in requested_ids:
            parents.append(original_id)
            continue
        try:
            original = acceptance.read_job(project, original_id)
        except (Denied, LimitExceeded, OSError, ValueError, TypeError, RecursionError):
            continue
        if not reusable(original):
            parents.append(original_id)
    if parents:
        _release_locked(project, parents, protect=protect)


def _release_stale(project, source, execution, env, current, *, protect=frozenset()):
    """A bound submission ends only obsolete reusable candidates' cache lifetime."""
    from .acceptance import _jobs
    from .check_job_index import lifecycle_key
    if env is None or project.config.sandbox.check_cache_paths and current is None:
        return
    keys = sorted(lifecycle_key({'code_digest': source, 'execution': execution,
                                 'environment': env, 'cache_input': cache, 'kind': kind})
                  for kind, cache in (('verify', current), ('experiment', None)))
    with _jobs(project, locked=True) as db:
        ids = [row[0] for row in db.execute(
            'SELECT id FROM check_jobs WHERE lifecycle_key < ? '
            'OR (lifecycle_key > ? AND lifecycle_key < ?) OR lifecycle_key > ?',
            (keys[0], keys[0], keys[1], keys[1]))]
    if ids:
        _release_locked(project, ids, protect=protect)


def _resume_pending(context, project, pending_id, purpose, owner):
    """State and retire around an existing pending demand for this request."""
    _state_purpose(project, pending_id, purpose)
    _retire_superseded(project, owner, purpose, keep={pending_id}, replaced_by=pending_id)
    return _delivered_summary(context, pending_id, owner)


def _normalized_commands(commands):
    """Validate one explicit command list before it becomes job input."""
    if not isinstance(commands, (list, tuple)) or not 1 <= len(commands) <= 32:
        raise Denied('commands must list 1-32 commands')
    normalized = []
    for entry in commands:
        if not isinstance(entry, str):
            raise Denied('Invalid check commands')
        try:
            encoded = entry.encode('utf-8')
        except UnicodeEncodeError as exc:
            raise Denied('Invalid check commands') from exc
        if chr(0) in entry or not entry.strip() or len(encoded) > SCRIPT_MAX:
            raise Denied('Invalid check commands')
        normalized.append(entry)
    return normalized


def _scratch_paths(project, scratch_paths, custom, kind):
    """Bound scratch mounts to a custom experiment over excluded source."""
    scratch_paths = scratch_selection(project.config, scratch_paths)
    if scratch_paths and (not custom or kind != 'experiment'):
        raise Denied('Scratch requires a custom queued experiment')
    if any(not project.snapshots.excluded(name) for name in scratch_paths):
        raise Denied('Build cache must be excluded from source')
    return scratch_paths


@dataclasses.dataclass(frozen=True, slots=True)
class _Demand:
    """One submission's validated identity, reused by its request steps."""

    context: object
    project: object
    owner: str
    custom: bool
    purpose: str | None
    job_commands: list
    capture: dict
    env: dict | None
    env_bounds: dict
    fresh: bool
    request_identity: dict
    cache_request: str
    scratch_paths: list


def _demand(context, script, commands, kind, fresh, purpose, scratch_paths) -> _Demand:
    """Validate one submission and derive the identity of what it asks for."""
    project = context.project
    has_script = script is not None
    has_commands = commands is not None
    if has_script and has_commands:
        raise Denied('script and commands are exclusive')
    if has_commands:
        commands = _normalized_commands(commands)
    custom = has_script or has_commands
    scratch_paths = _scratch_paths(project, scratch_paths, custom, kind)
    owner = _demand_owner(context)
    if context.role.workspace == 'none':
        raise Denied('Check jobs require visible source')
    job_commands = list(project.verify) if not custom else ([script] if has_script else list(commands))
    if len(job_commands) > 32:
        raise Denied("At most 32 commands per check job")
    if not job_commands:
        raise Denied('No acceptance commands configured')
    if kind not in ('experiment', 'exec'):
        raise Denied('Cannot detach unsupported job kind')
    if custom and kind not in context.role.capabilities:
        raise Denied('Custom check jobs require the corresponding sandbox capability')
    if not custom and 'verify' not in context.role.capabilities:
        raise Denied('Acceptance check jobs require verify capability')
    purpose = purpose_label(purpose)
    if shutil.disk_usage(project.root).free < context.config.limits.free_disk_mb * MEBIBYTE_BYTES:
        raise Busy('Free disk space is below the check input reserve')
    context.close_exec()
    capture = project.snapshots.capture_files(context.workspace)
    if capture['skipped']:
        raise Denied('Check job input is not representable')
    # Run-local identity remains the fallback when observed inputs cannot be shared.
    env_bounds = _configured_input_bounds(project)
    env = environment(project, bounds=env_bounds)
    request_identity = {'version': 1, 'owner': owner, 'producer': context.role.name,
                        'run': context.run_dir.name, 'source': capture['code_digest'],
                        'execution': execution_key(context.config), 'commands': job_commands,
                        'kind': 'verify', 'environment': env, 'fresh': fresh,
                        'input_bounds': env_bounds, 'reuse': project.config.sandbox.check_reuse,
                        'cache_paths': list(project.config.sandbox.check_cache_paths)}
    cache_request = digest(canonical(request_identity))
    return _Demand(context=context, project=project, owner=owner, custom=custom,
                   purpose=purpose, job_commands=job_commands, capture=capture,
                   env=env, env_bounds=env_bounds, fresh=fresh,
                   request_identity=request_identity, cache_request=cache_request,
                   scratch_paths=scratch_paths)


def _request_slot(demand: _Demand):
    project, context = demand.project, demand.context
    owner, capture = demand.owner, demand.capture
    request_identity, job_commands = demand.request_identity, demand.job_commands
    env, env_bounds, fresh = demand.env, demand.env_bounds, demand.fresh
    cache_request = demand.cache_request
    # Query only this exact request and its active physical source. Records
    # persist their sequence so future allocation is one indexed lookup.
    from . import acceptance
    from .acceptance import _jobs
    with _jobs(project, locked=True) as db:
        if db.execute('SELECT 1 FROM check_jobs WHERE valid=0 LIMIT 1').fetchone():
            raise Denied('Invalid acceptance producer entry')
        active = db.execute(
            "SELECT j.id, j.job, j.request_sequence FROM check_jobs j "
            "LEFT JOIN check_jobs source ON source.id=j.shared_job AND source.valid=1 "
            "WHERE j.valid=1 AND j.cache_request=? AND j.detached=0 AND j.cancel_requested=0 AND "
            "((j.shared_job IS NULL AND j.status IN ('queued','running')) OR "
            "(j.shared_job IS NOT NULL AND (source.status IN ('queued','running') OR source.id IS NULL))) "
            "ORDER BY j.created_at,j.id LIMIT 2", (cache_request,)).fetchall()
        latest = db.execute(
            "SELECT request_sequence FROM check_jobs WHERE valid=1 AND cache_request=? "
            "ORDER BY request_sequence DESC LIMIT 1",
            (cache_request,)).fetchone()

    matches = []
    for job_id, raw, sequence in active:
        record = acceptance.read_job(project, job_id)
        if not isinstance(raw, str) or record.get('id') != job_id:
            raise Denied('Invalid check request record')
        # Every decomposed request field is compared so a changed fresh,
        # bounds, owner, source or configuration cannot coalesce with an
        # unrelated demand. The request identity survives binding/start.
        if (record.get('cache_request') != cache_request
                or record.get('role') != owner or record.get('producer_role') != context.role.name
                or record.get('run') != context.run_dir.name
                or record.get('code_digest') != capture['code_digest']
                or record.get('execution') != request_identity['execution']
                or record.get('commands') != job_commands or record.get('environment') != env
                or record.get('fresh') != fresh
                or record.get('environment_bounds') != env_bounds
                or record.get('inputs_bound_required') != project.config.sandbox.check_reuse):
            raise Denied('Invalid check request identity')
        if acceptance._present(project.root, f"check-jobs/{job_id}/cancel.json"):
            continue
        if ('cache_input' not in record and 'cache_binding_pending' not in record
                and not record.get('shared_job')):
            raise Denied('Existing check lacks matching cache inputs')
        if record.get('shared_job'):
            original = acceptance.read_job(project, record['shared_job'])
            if original.get('shared_job'):
                raise Denied('Invalid check subscription')
            if original.get('cache_binding_pending'):
                raise Denied('Invalid check subscription')
            if (original.get('kind') == 'verify' and project.config.sandbox.check_cache_paths
                    and 'cache_input' not in original):
                raise Denied('Invalid check subscription')
            if acceptance._present(project.root, f"check-jobs/{original['id']}/cancel.json"):
                continue
            status = original.get('status')
        else:
            status = record.get('status')
        if status not in ('queued', 'running', 'completed', 'refused', 'cancelled', 'interrupted', 'cleanup_failed'):
            raise Denied('Invalid check request status')
        if status in ('queued', 'running'):
            matches.append((job_id, sequence))
    if len(matches) > 1:
        raise Denied('Ambiguous check request identity')
    if matches:
        return matches[0][0], True, matches[0][1]

    if latest and (type(latest[0]) is not int or latest[0] < 0):
        raise Denied('Invalid check request sequence')
    sequence = latest[0] + 1 if latest else 0
    if sequence > MAX_CHECK_REQUEST_SEQUENCE:
        raise Busy('Check request sequence exhausted')
    job_id = digest(canonical({'cache_request': cache_request, 'sequence': sequence}))
    if acceptance._present(project.root, f'check-jobs/{job_id}'):
        raise Denied('Incomplete check request record')
    return job_id, False, sequence


def submit(context, script=None, *, commands=None, kind="experiment", fresh=False, purpose=None, scratch_paths=None):
    demand = _demand(context, script, commands, kind, fresh, purpose, scratch_paths)
    project = demand.project
    custom = demand.custom
    job_commands = demand.job_commands
    owner = demand.owner
    purpose = demand.purpose
    capture = demand.capture
    env = demand.env
    env_bounds = demand.env_bounds
    cache_request = demand.cache_request
    scratch_paths = demand.scratch_paths
    cache_configured = not custom and bool(project.config.sandbox.check_cache_paths)
    with contextlib.ExitStack() as stack:
        pending_binding = False
        if not custom:
            try:
                stack.enter_context(cache_guard(project, blocking=False))
            except CacheOwned:
                pending_binding = True
        # Pending retries have priority even after the owner releases the lock.
        if cache_configured:
            with lock(project.root / 'locks/check-jobs.lock'):
                pending_id, exists, _ = _request_slot(demand)
                if exists:
                    return _resume_pending(context, project, pending_id, purpose, owner)
        current = cache_input(project) if not custom and not pending_binding else None
        if cache_configured and not pending_binding and current is None:
            pending_binding = True
        cache_binding = ({'cache_input': current}
                         if cache_configured and not pending_binding else {})
        # A fresh request asks for a measurement of its own: it never joins an
        # existing execution. Its own result still carries the shared key, so a
        # later request with the same inputs reuses that measurement instead of
        # repeating it. Asking for a remeasurement and sharing the result are
        # separate decisions.
        shared_key = digest(canonical({'source': capture['code_digest'], 'execution': execution_key(context.config),
                                       'commands': job_commands, 'kind': 'verify' if not custom else kind,
                                       'environment': env, **cache_binding})) if (env is not None and not scratch_paths
                                       and not pending_binding and (not cache_binding or current is not None)) else None
        identity = {'run': context.run_dir.name, 'source': capture['code_digest'],
                    'execution': execution_key(context.config), 'commands': job_commands,
                    'kind': 'verify' if not custom else kind, 'environment': env, 'fresh': fresh}
        if scratch_paths:
            identity['scratch_paths'] = list(scratch_paths)
        job_id = digest(canonical(identity))
        directory = root(project) / job_id
        with lock(project.root / 'locks/check-jobs.lock'):
            if not pending_binding:
                _release_stale(project, capture['code_digest'], identity['execution'], env, current,
                               protect={job_id})
            if cache_configured:
                pending_id, exists, request_sequence = _request_slot(demand)
                if exists:
                    return _resume_pending(context, project, pending_id, purpose, owner)
                # Every configured-cache submission has its own durable
                # request identity. Cache-specific execution and sharing
                # identity is bound separately below, under cache ownership.
                job_id = pending_id
                directory = root(project) / job_id
            if (directory / 'job.json').exists():
                if not cache_matches(project, read(project, job_id), current):
                    raise Denied('Existing check lacks matching cache inputs')
                # The same request in the same unit is one demand: state its
                # purpose and retire the role's other demand for that purpose.
                _state_purpose(project, job_id, purpose)
                _retire_superseded(project, owner, purpose, keep={job_id}, replaced_by=job_id)
                return _delivered_summary(context, job_id, owner)
            if shared_key is not None and not fresh:
                other = _shared_candidate(project, shared_key)
                if other is not None:
                    if (not reusable(other) or not cache_matches(project, other, current)
                            or (root(project) / other['id'] / 'cancel.json').exists()):
                        raise Denied('Check reuse index disagrees with its source record')
                    job = _subscribe(context, other, purpose=purpose,
                                     request=cache_request if cache_configured else None,
                                     request_id=job_id if cache_configured else None,
                                     request_sequence=request_sequence if cache_configured else None,
                                     request_fresh=fresh if cache_configured else None,
                                     request_bounds=env_bounds if cache_configured else None,
                                     request_reuse=project.config.sandbox.check_reuse if cache_configured else None)
                    # The shared job is the surviving work, so it is never
                    # the one this request replaces.
                    _retire_superseded(project, owner, purpose,
                                       keep={other['id'], job['id']}, replaced_by=job['id'])
                    return job
            pending = _pending_jobs(project)
            counted = {job['id'] for job in pending}
            superseded = _superseded(project, owner, purpose, keep={job_id})
            # Only demand the queue still counts can be credited. A job that was
            # already replaced holds no capacity, so crediting it a second time
            # would let the queue grow past its cap while an earlier cancellation
            # is still outstanding.
            freed = [job for job in superseded
                     if job['id'] in counted and _withdrawable(project, job)]
            unfinished = len(pending) - len(freed)
            if unfinished >= context.config.limits.check_pending:
                raise Busy('Check job queue is full')
            mkdir(directory)
            try:
                # The job's input tree is a disposable copy: it is read only
                # after this call and discarded with the job, so a crash costs
                # a rebuild, not a fact.
                project.snapshots.materialize(capture, directory / 'input', durable=False)
                if cache_configured:
                    # Unchanged sources keep the time they had when the retained
                    # tree was built; the identity is kept only if this check
                    # completes and returns that tree.
                    applied = apply_cache_identity(project, capture, directory / 'input', current)
                    if applied is not None:
                        with contextlib.suppress(OSError, Denied):
                            write_json(directory / PENDING_IDENTITY_NAME, {'files': applied},
                                       durable=False)
                job = {'id': job_id, 'role': owner, 'producer_role': context.role.name, 'run': context.run_dir.name,
                       'kind': identity['kind'],
                       'code_digest': capture['code_digest'], 'execution': identity['execution'],
                       'commands': job_commands, 'status': 'queued', 'created_at': now(),
                       'acknowledged': False, 'environment': env, 'shared_key': shared_key,
                       'inputs_bound_required': context.config.sandbox.check_reuse}
                if cache_configured:
                    job['cache_request'] = cache_request
                    job['cache_source_set'] = _source_set_digest(capture['files'])
                    job['request_sequence'] = request_sequence
                    # Durable request mode and bounds survive binding and
                    # start; they are validated and compared on every lookup,
                    # even when the environment itself is unbound (None).
                    job['fresh'] = fresh
                    job['environment_bounds'] = dict(env_bounds)
                if pending_binding:
                    job.pop('shared_key', None)
                    job['cache_binding_pending'] = 1
                if env is not None and not cache_configured:
                    job['environment_bounds'] = env_bounds
                if cache_binding:
                    job.update(cache_binding)
                if scratch_paths:
                    job['scratch_paths'] = list(scratch_paths)
                if purpose is not None:
                    job['purpose'] = purpose
                write_job(project, job_id, job)
                os.utime(root(project), None)
            except BaseException:
                with project.ledger.write('check_jobs', [job_id]):
                    shutil.rmtree(directory, ignore_errors=True)
                raise
            for record in superseded:
                _withdraw_locked(project, record['id'], role=owner, replaced_by=job_id)
        return summary(job, project, viewer=context.role.name)


def _withdrawable(project, job):
    """Whether the record's demand ends when its owner replaces it.

    A shared execution still runs for its remaining consumers, so it keeps
    its place in the queue until the last consumer leaves.
    """
    return not _interest(project, job['id'], exclude_id=job['id'])


def _retire_superseded(project, role, purpose, *, keep=frozenset(), replaced_by=None):
    """Withdraw the calling role's own earlier demand for the same purpose."""
    for record in _superseded(project, role, purpose, keep=keep):
        _withdraw_locked(project, record['id'], role=role, replaced_by=replaced_by)


def summary(job, project, *, viewer=None):
    if 'cache_diagnostics' in job:
        from .acceptance import valid_cache_diagnostics
        if not valid_cache_diagnostics(job['cache_diagnostics']):
            raise Denied('Malformed check cache diagnostics')
    continuation = {}
    owner = project.config.roles.get(job.get('role'))
    if (job.get('status') in ('queued', 'running') and owner is not None
            and (viewer is None or viewer == owner.name)
            and {'finish', 'check_job'}.issubset(owner.capabilities)
            and isinstance(owner.finish_outcomes, (list, tuple))):
        effects = outcome_effects(project.config, owner)
        for outcome in owner.finish_outcomes:
            if outcome in effects.waiting:
                supply = ['summary', 'state']
                if owner.workspace == 'write' and outcome in effects.continuation:
                    supply.append('next_step')
                continuation['wait'] = {
                    'operation': 'finish', 'arguments': {'outcome': outcome, 'wait_for_check': job['id']},
                    'supply': supply, 'resumes_on': 'check completion or new input'}
                break
    return {
        **continuation,
        **({'accepted_for_current_source': False}
           if job.get('kind') == 'verify' and job.get('status') in ('queued', 'running')
           else {}),
        'command_count': len(job.get('commands', [])),
        'command_preview': [
            text_preview(command, MAX_CHECK_JOB_SHORT_PREVIEW_CHARS)[0]
            for command in job.get('commands', [])[:MAX_CHECK_JOB_COMMAND_PREVIEW_ITEMS]
        ],
        **{
            key: (text_preview(job[key], MAX_CHECK_JOB_TEXT_PREVIEW_CHARS)[0]
                  if isinstance(job[key], str) else job[key])
            for key in ('id', 'role', 'run', 'kind', 'code_digest', 'status',
                        'created_at', 'finished_at', 'passed', 'error', 'shared_job',
                        'purpose', 'replaced_by', 'scratch_paths', 'cache_diagnostics')
            if key in job
        },
    }


def pending(project, role, *, discovery=None):
    # Keep a list result: diagnostics alone are never a completion wake.
    if _check_role(project, role) is None:
        return []
    discovery = _discovery(project, discovery)
    return [
        summary(job, project) for job in discovery[0].values()
        if job.get('role') == role
        and job.get('status') in TERMINAL_WAKE_STATUSES
        and not job.get('acknowledged')
    ][:MAX_CHECK_JOB_PROJECTION_ROWS]


def _opening_delivered(project, job_id):
    """Whether a result's sidecar records its delivery in an opening prompt.

    Existence is sufficient, as for automatic wake markers: malformed marker
    state fails closed for scheduling, never for explicit result reads.
    """
    try:
        (root(project) / job_id / 'delivered.json').lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return True


def _ordered_time(value):
    """An aware UTC creation time for strict comparisons; None when unknown."""
    if not isinstance(value, str):
        return None
    try:
        parsed = dt.datetime.fromisoformat(value)
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return None
        return parsed.astimezone(dt.timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None


def _superseded_results(jobs, role, snapshot):
    """Owned terminal results replaced by a newer result or published source.

    A later terminal result with the same non-None purpose ends the earlier
    result; equal creation times are ties and end nothing. A published snapshot
    with a later creation time and a different code digest ends the result it
    measured. Unknown or malformed times never make a result stale. The opening
    projection and the owner's durable end-of-life share this one decision.
    """
    terminal = [job for job in jobs if job.get('role') == role
                and job.get('status') in TERMINAL_WAKE_STATUSES]
    newest_by_purpose = {}
    for job in terminal:
        purpose = job.get('purpose')
        created = _ordered_time(job.get('created_at'))
        if purpose is None or created is None:
            continue
        current = newest_by_purpose.get(purpose)
        if current is None or created > current[0]:
            newest_by_purpose[purpose] = (created, job['id'])
    snapshot_time = _ordered_time(snapshot.get('created_at')) if isinstance(snapshot, dict) else None
    snapshot_digest = snapshot.get('code_digest') if isinstance(snapshot, dict) else None
    stale = set()
    for job in terminal:
        created = _ordered_time(job.get('created_at'))
        if created is None:
            continue
        purpose = job.get('purpose')
        if purpose is not None:
            newest = newest_by_purpose.get(purpose)
            if newest is not None and newest[1] != job['id'] and created < newest[0]:
                stale.add(job['id'])
                continue
        if (snapshot_time is not None and isinstance(snapshot_digest, str)
                and isinstance(job.get('code_digest'), str)
                and job['code_digest'] != snapshot_digest and created < snapshot_time):
            stale.add(job['id'])
    return stale


def list_jobs(project, role, *, include_acknowledged=True, discovery=None, wake_first=False,
              opening_snapshot=None):
    """Project this role's jobs; an opening filters superseded/delivered results."""
    if _check_role(project, role) is None:
        return []
    discovery = _discovery(project, discovery)
    jobs = [j for j in discovery[0].values() if j.get('role') == role
            and (include_acknowledged or not j.get('acknowledged'))]
    if not include_acknowledged and opening_snapshot is not None:
        # Filter before sorting and capping: retained history cannot hide a
        # current result, and a shown result is never replayed in a later unit.
        stale = _superseded_results(jobs, role, opening_snapshot)
        jobs = [job for job in jobs
                if job['id'] not in stale and not _opening_delivered(project, job['id'])]
    ordered = sorted(
        jobs,
        key=lambda job: (wake_first and _automatic_wake_pending(project, job),
                         job.get('created_at', '')),
        reverse=True,
    )
    return [summary(job, project) for job in ordered[:MAX_CHECK_JOB_PROJECTION_ROWS]]


def prompt_projection(context):
    """Share one read snapshot across prompt views; cap aggregate UTF-8 bytes."""
    if 'check_job' not in context.role.capabilities:
        return {'check_jobs': [], 'check_continuation': None, 'shared_checks': []}
    from .acceptance import discover, producer_diagnostics
    discovery = discover(context.project)
    result = {'check_jobs': [],
              'check_continuation': continuation(context.project, context.role.name,
                                                context.snapshot, discovery=discovery),
              'shared_checks': [],
              'check_discovery': {'coverage_complete': not discovery[1],
                                  'summaries_omitted': 0, 'continuation_omitted': False,
                                  **producer_diagnostics(discovery[1])}}
    try:
        shared = available(context, validate=False, discovery=discovery)
    except _SharedCheckCaptureRefused as exc:
        shared = []
        result['check_discovery']['shared_check_error'] = (
            str(exc).encode('utf-8', 'replace')[:MAX_CHECK_CAPTURE_ERROR_BYTES]
            .decode('utf-8', 'ignore'))
    views = (
        ('check_jobs', list_jobs(context.project, context.role.name,
                                 include_acknowledged=False, discovery=discovery, wake_first=True,
                                 opening_snapshot=context.snapshot)),
        ('shared_checks', shared))
    result['check_discovery']['summaries_omitted'] = sum(len(values) for _, values in views)
    if len(json.dumps(result, ensure_ascii=False).encode('utf-8')) > 65536:
        result['check_continuation'] = None
        result['check_discovery']['continuation_omitted'] = True
    for key, values in views:
        for value in values:
            result[key].append(value)
            result['check_discovery']['summaries_omitted'] -= 1
            if len(json.dumps(result, ensure_ascii=False).encode('utf-8')) > 65536:
                result[key].pop()
                result['check_discovery']['summaries_omitted'] += 1
    return result


def _evidence_owner(job, job_id):
    shared = job.get('shared_job')
    return shared if isinstance(shared, str) and DIGEST.fullmatch(shared) else job_id


def _valid_result_proof(project, record, job, owner):
    # A subscriber has its own run and may predate execution-time cache binding.
    execution = raw_read(project, owner)
    request = execution if owner == job['id'] else raw_read(project, job['id'])
    if request.get('detached') or request.get('shared_job', request['id']) != owner:
        return False
    if (execution.get('shared_job') or execution.get('status') != 'completed'
            or execution.get('passed') is not True or record.get('code_digest') != job['code_digest']
            or any(execution.get(k) != job[k] for k in
                   ('kind', 'code_digest', 'commands', 'execution', 'environment'))):
        return False
    bound = {'commands': job['commands'], 'image': project.config.sandbox.image}
    if project.config.sandbox.check_cache_paths:
        bound.update(cache_input=execution.get('cache_input'), cache_input_empty=execution.get('cache_input_empty'))
    elif 'cache_input' in execution or 'cache_input_empty' in execution:
        return False
    try:
        validate_result(record, bound, producer={'kind': 'check_verify', 'id': owner, 'run': execution.get('run')})
    except Denied:
        return False
    return True


def _result_record(project, owner):
    result_path = root(project) / owner / 'result.json'
    try:
        result_path.lstat()
    except FileNotFoundError:
        record = {}
    else:
        # A present file still goes through the pinned, bounded reader; links,
        # oversize and non-finite state are refused there.
        record = read_retained_json(project, f'check-jobs/{owner}/result.json') or {}
    if isinstance(record, dict) and 'cache_diagnostics' in record:
        from .acceptance import valid_cache_diagnostics
        if not valid_cache_diagnostics(record['cache_diagnostics']):
            raise Denied('Malformed check cache diagnostics')
    if not isinstance(record, dict):
        record = {}
    return record


def result(context, job_id, *, steered=None):
    """Read the job's current state and retained evidence without waiting."""
    project = context.project
    with lock(project.root / 'locks/check-jobs.lock'):
        job = read(project, job_id)
    if context.role.name not in (job['role'], job.get('producer_role')):
        raise Denied('Check job belongs to another role')
    output = summary(job, project, viewer=context.role.name)
    if job['status'] not in TERMINAL_WAKE_STATUSES:
        return output
    owner = _evidence_owner(job, job_id)
    record = _result_record(project, owner)
    if steered is not None and (job['role'] != context.role.name
                                 or _notice(job, record) != steered):
        raise Denied('Check result changed after steering')
    output['result'] = record
    if job['kind'] == 'verify' and job['status'] in ('completed', 'refused', 'interrupted', 'cleanup_failed'):
        output['accepted_for_current_source'] = False
    if (job['kind'] == 'verify' and job['status'] == 'completed'
            and record.get('passed') is True and job.get('passed') is True):
        context.close_exec()
        capture = project.snapshots.capture_files(context.workspace)
        matches = (not capture['skipped'] and capture['code_digest'] == job['code_digest']
                   and execution_key(context.config) == job['execution']
                   and list(project.verify) == job['commands']
                   and 'environment' in job
                   and (not job.get('inputs_bound_required') or job.get('environment') is not None)
                   and (job.get('environment') is None or execution_environment(project, job) == job['environment'])
                   and 'verify' in context.role.capabilities)
        with lock(project.root / 'locks/check-jobs.lock'):
            # A subscriber may have detached while inputs were inspected.
            accepted = matches and _valid_result_proof(project, record, job, owner)
            output['accepted_for_current_source'] = accepted
            if accepted:
                context.verification = record
                write_json(context.run_dir / 'verification.json', record)
    consumed = getattr(context, 'check_results_read', set())
    consumed.add(job_id)
    context.check_results_read = consumed
    return output



def logs(context, job_id, evidence_id=None, *, offset=0, limit=8192, content_id=None):
    job = read(context.project, job_id)
    if context.role.name not in (job['role'], job.get('producer_role')):
        raise Denied('Check job belongs to another role')
    owner = _evidence_owner(job, job_id)
    if evidence_id is None:
        directory = root(context.project) / owner / 'commands'
        if directory.is_symlink():
            raise Denied('Command evidence unavailable')
        candidates = sorted(
            p.stem for p in directory.glob('*.json')
            if (_COMMAND_EVIDENCE_ID.fullmatch(p.stem)
                and p.is_file() and not p.is_symlink())
        )[:MAX_COMMAND_EVIDENCE_LIST_ROWS]
        return {'trust': 'recorded-local-untrusted', 'status': job['status'],
                'commands': [{'evidence_id': identifier,
                              'request': {'action': 'logs', 'id': job_id, 'evidence_id': identifier}}
                             for identifier in candidates]}
    if not isinstance(evidence_id, str) or _COMMAND_EVIDENCE_ID.fullmatch(evidence_id) is None:
        raise Denied('Invalid command evidence ID')
    if type(offset) is not int or type(limit) is not int or offset < 0 or not 1 <= limit <= 8192:
        raise Denied('Invalid evidence page')
    maximum = (context.config.limits.output_bytes * COMMAND_EVIDENCE_OUTPUT_MULTIPLIER
               + COMMAND_EVIDENCE_ENVELOPE_BYTES)
    try:
        data = safe_read(root(context.project) / owner,
                         f'commands/{evidence_id}.json', maximum)
    except (Denied, LimitExceeded, OSError) as exc:
        raise Denied('Command evidence unavailable') from exc
    identity = digest(data)
    if content_id is not None and content_id != identity:
        raise Denied('Command evidence changed')
    try:
        text = data.decode('utf-8')
    except UnicodeDecodeError as exc:
        raise Denied('Command evidence unavailable') from exc
    end = min(len(text), offset + limit)
    return {'trust': 'recorded-local-untrusted', 'text': text[offset:end],
            'content_id': identity, 'offset': offset,
            'next_offset': end if end < len(text) else None}


def _interest(project, original_id, *, exclude_id=None):
    from .acceptance import _jobs
    with _jobs(project) as db:
        return bool(db.execute(
            'SELECT 1 FROM check_jobs WHERE valid=1 AND detached=0 '
            'AND (? IS NULL OR id<>?) AND (id=? OR shared_job=?) LIMIT 1',
            (exclude_id, exclude_id, original_id, original_id)).fetchone())


def _pending_jobs(project):
    records = _indexed_jobs(
        project,
        "SELECT id,job FROM check_jobs WHERE valid=1 AND shared_job IS NULL "
        "AND status IN ('queued','running') ORDER BY created_at,id")
    pending = []
    for record in records:
        if record.get('replaced_by') and not _interest(project, record['id'], exclude_id=record['id']):
            continue
        pending.append(record)
    return pending


def _superseded(project, role, purpose, *, keep=frozenset()):
    if purpose is None:
        return []
    records = _indexed_jobs(
        project,
        "SELECT id,job FROM check_jobs WHERE valid=1 AND role=? AND purpose=? "
        "AND shared_job IS NULL AND status IN ('queued','running') ORDER BY id",
        (role, purpose))
    return [record for record in records if record.get('id') not in keep]


def _state_purpose(project, job_id, purpose):
    """State the request's purpose on the record that satisfies it."""
    if purpose is None:
        return
    raw = raw_read(project, job_id)
    if raw.get('purpose') == purpose:
        return
    raw['purpose'] = purpose
    write_job(project, job_id, raw)


def _withdraw_locked(project, job_id, *, role, replaced_by=None):
    """Withdraw one owned job's demand to execute, and stop the runner if alone.

    The caller holds the check-jobs lock; the lock is not re-entrant, so the
    public cancel path and the replacement path both come through here
    instead of calling each other.

    The record keeps its directory, its frozen input and its command output:
    only the demand to run is withdrawn. The physical runner is asked to
    cancel the job only when no other consumer still wants it, so a shared
    execution survives for the consumers that remain.
    """
    job = read(project, job_id)
    if job.get('role') != role:
        raise Denied('Check job belongs to another role')
    if job['status'] not in ('queued', 'running'):
        return summary(job, project)
    original_id = job.get('shared_job', job_id)
    raw = raw_read(project, job_id)
    raw['detached'] = True
    if replaced_by is not None:
        # The owner replaced this demand on purpose: the record states what
        # replaced it and raises no completion event of its own.
        raw['replaced_by'] = replaced_by
        raw['acknowledged'] = True
    write_job(project, job_id, raw)
    interested = _interest(project, original_id, exclude_id=job_id)
    if not interested and raw.get('status') == 'queued':
        # The job never started: withdraw its queued demand immediately, even
        # when the runner cannot reach it to process cancel.json.
        raw['status'] = 'cancelled'
        write_job(project, job_id, raw)
    if not interested:
        with project.ledger.write('check_jobs', [original_id]):
            write_json(root(project) / original_id / 'cancel.json', {'requested_at': now()})
    os.utime(root(project), None)
    return {**summary(read(project, job_id), project), 'cancel_requested': True}


def cancel(context, job_id):
    project = context.project
    with lock(project.root / 'locks/check-jobs.lock'):
        return _withdraw_locked(project, job_id, role=context.role.name)


def apply_result_lifecycle(project, role, snapshot, discovery=None):
    """End the life of superseded owned results after a durable finish.

    A result whose purpose has a later terminal successor, or whose measured
    code digest was replaced by a newer published snapshot, is acknowledged and
    released when nothing references it. Only unreferenced data is removed:
    waits, reverse edges, live owners, invalid trees and acceptance-bound
    records stay pinned. Delivery failures never change the finish result.
    """
    try:
        discovery = _discovery(project, discovery)
        jobs = [job for job in discovery[0].values() if job.get('role') == role]
        stale = _superseded_results(jobs, role, snapshot)
        if not stale:
            return
        with lock(project.root / 'locks/check-jobs.lock'):
            for job_id in sorted(stale):
                try:
                    job = read(project, job_id)
                    if job.get('role') != role or job.get('status') not in TERMINAL_WAKE_STATUSES:
                        continue
                    raw = raw_read(project, job_id)
                    if raw.get('acknowledged') is not True:
                        raw['acknowledged'] = True
                        write_job(project, job_id, raw)
                    _release_locked(project, (job_id,))
                except (Denied, Busy, LimitExceeded, OSError, ValueError, RecursionError):
                    continue
    except Exception:
        return


def acknowledge(project, role, ids):
    with lock(project.root / 'locks/check-jobs.lock'):
        acknowledged = {}
        for job_id in ids:
            job = read(project, job_id)
            if job['role'] != role:
                raise Denied('Check job role mismatch')
            if job['status'] in ('queued', 'running'):
                continue
            original_id = job.get('shared_job', job_id)
            from .acceptance import _jobs
            with _jobs(project, locked=True) as db:
                related = [json.loads(raw) for valid, raw in db.execute(
                    'SELECT valid, job FROM check_jobs WHERE id IN (?, ?) UNION '
                    'SELECT valid, job FROM check_jobs WHERE shared_job=?',
                    (job_id, original_id, original_id)) if valid]
            # Look up only the result and its reverse edges, not role history.
            for raw in related:
                if raw.get('role') != role:
                    continue
                same_result = (not job.get('detached') and raw.get('role') == role
                               and raw.get('shared_job', raw.get('id')) == original_id)
                if raw.get('id') == job_id or same_result:
                    raw['acknowledged'] = True
                    write_job(project, raw['id'], raw)
                    if not reusable(raw):
                        acknowledged[raw['id']] = bool(raw.get('shared_job'))
        # Reusable executions belong to the source lifecycle, not delivery.
        _release_locked(project, sorted(acknowledged,
                                        key=lambda key: not acknowledged[key]))


def run_one(project, stop, *, sandbox_factory=Sandbox):
    """Run at most one queued check; no model admission slot is acquired.

    The live per-job lock is crash ownership. A leftover running record is
    interrupted, never retried as successful; its requester can submit a new run.
    """
    from . import acceptance
    invalid = {}
    result = _run_one(project, stop, sandbox_factory, invalid)
    return {**result, **acceptance.producer_diagnostics(invalid)}


def _run_one(project, stop, sandbox_factory, invalid):
    from . import acceptance
    # Never while holding check-jobs.lock. Keep ALL invalid IDs out of the
    # scheduler's reads/sort, even when only 32 diagnostics can be displayed.
    invalid.update(acceptance.recover_producers(project))
    control = project.control()
    if not control.get('armed') or control.get('paused') or control.get('draining') or stop.is_set():
        return {'status': 'deferred'}
    if shutil.disk_usage(project.root).free < project.config.limits.free_disk_mb * MEBIBYTE_BYTES:
        return {'status': 'disk-reserve'}
    blocked = False
    candidates = []
    for job in _pending_jobs(project):
        if not job.get('shared_job') and job.get('status') in ('queued', 'running'):
            candidates.append((root(project) / job['id'] / 'job.json', job))
    for path, job in sorted(candidates, key=lambda pair: pair[1].get('created_at', '')):
        if job.get('shared_job') or job.get('status') not in ('queued', 'running'):
            continue
        # Acquire only the resources this job uses. A blocked cache owner or
        # live job must not hold a compute slot or stop unrelated queued work.
        with contextlib.ExitStack() as stack:
            try:
                stack.enter_context(lock(path.parent / 'owner.lock', blocking=False))
            except Busy:
                blocked = True
                continue
            try:
                with lock(project.root / 'locks/check-jobs.lock'):
                    if not acceptance._present(project.root, f'check-jobs/{path.parent.name}/job.json'):
                        continue  # Acknowledged cache eviction since enumeration.
                    job = acceptance.read_job(project, path.parent.name)
            except acceptance.InvalidProducer as exc:
                invalid[exc.job_id] = exc.code
                continue
            if job.get('shared_job') or job.get('status') not in ('queued', 'running'):
                continue
            try:
                if ((job.get('kind') == 'verify' and project.config.sandbox.check_cache_paths)
                        or job.get('scratch_paths')):
                    stack.enter_context(lock(project.root / 'locks/check-cache.lock', blocking=False))
            except Busy:
                blocked = True
                continue
            for slot in range(project.config.limits.parallel_checks):
                fault = project.config.data / 'check-slots' / f'{slot}.fault.json'
                if fault.exists():
                    continue
                guard = lock(project.config.data / 'check-slots' / f'{slot}.lock', blocking=False)
                try:
                    guard.__enter__()
                except Busy:
                    continue
                if fault.exists():
                    guard.__exit__(None, None, None)
                    continue
                stack.callback(guard.__exit__, None, None, None)
                break
            else:
                return {'status': 'busy'}
            try:
                stack.enter_context(lock(check_slot_exclusion(project.root, slot), blocking=False))
            except Busy:
                blocked = True
                continue
            if job['status'] == 'running':
                try:
                    cleanup(project.config, project.root, job_role(job['id']),
                            owner=True, exclusion=check_slot_exclusion(project.root, slot))
                except Exception as exc:
                    return quarantine(project, job, slot, str(exc))
                job.update(status='interrupted', error='Runner exited before recording completion', finished_at=now())
                save_execution(project, job)
                shutil.rmtree(path.parent / 'input', ignore_errors=True)
                os.utime(root(project), None)
                return summary(job, project)
            try:
                result = _execute(project, job, stop, sandbox_factory, slot)
            except acceptance.InvalidProducer as exc:
                # Execution has finalized; only its retention content failed.
                invalid[exc.job_id] = exc.code
                os.utime(root(project), None)
                result = summary(job, project)
            if result['status'] == 'cleanup_failed':
                return quarantine(project, read(project, job['id']), slot, result.get('error', 'Cleanup failed'))
            return result
    return {'status': 'busy' if blocked else 'idle'}


def run_pending(project, stop, *, sandbox_factory=Sandbox):
    """Drain a bounded batch, releasing admission between jobs.

    At most check_pending (1–1024) terminal jobs are processed. No polling or
    sleeping: idle, resource contention, pause, cancellation or cleanup failure
    returns immediately to the operator's existing event/recovery trigger.
    Each job retains its own durable result and frozen input checks.
    """
    from . import acceptance
    invalid = {}
    processed = 0
    for _ in range(project.config.limits.check_pending):
        result = _run_one(project, stop, sandbox_factory, invalid)
        if result.get('status') not in ('completed', 'refused', 'cancelled', 'interrupted'):
            break
        processed += 1
    return {**result, 'processed': processed, **acceptance.producer_diagnostics(invalid)}


def _input_fingerprint(value):
    """Return a short diagnostic fingerprint, never raw execution inputs."""
    if value is None:
        return 'unbound'
    value = value if isinstance(value, str) and DIGEST.fullmatch(value) else digest(canonical(value))
    return value[:MAX_CHECK_JOB_INPUT_FINGERPRINT_CHARS]


def _input_refusal(job, changes):
    """Explain a fail-closed input refusal without exposing paths or values."""
    details = []
    for name, before, after, unbound in changes:
        if unbound:
            details.append(f'{name} inputs could not be bound')
        else:
            details.append(f'{name} inputs changed (fingerprint {_input_fingerprint(before)} -> {_input_fingerprint(after)})')
    return (f"Check {job['id']} refused: {'; '.join(details)}. "
            'Submit a fresh request after the inputs are stable and bindable.')


def _execute(project, job, stop, sandbox_factory, slot):
    directory = root(project) / job['id']
    cache = project.root / 'check-cache' / job['execution']

    def cancel_requested():
        return (directory / 'cancel.json').exists()

    def finalize(**changes):
        job.update(changes)
        save_execution(project, job)
        shutil.rmtree(directory / 'input', ignore_errors=True)
        os.utime(root(project), None)
        return summary(job, project)

    def refuse(error):
        return finalize(status='refused', error=error, finished_at=now())

    def scratch_failed(exc):
        job.update(
            status='cleanup_failed', passed=False,
            error=('Scratch cleanup requires recovery: ' + str(exc))
            [:MAX_CHECK_JOB_TEXT_PREVIEW_CHARS],
        )

    prepared = _execute_prepare(project, job, cancel_requested, finalize, refuse)
    if prepared is not None:
        return prepared
    workspace, scratch_paths, results, record = _execute_run(
        project, job, stop, sandbox_factory, slot, directory, cache, cancel_requested)
    _execute_publish(project, job, directory, cache, workspace, record)
    return _execute_finalize(project, job, stop, cache, workspace, record, results,
                             scratch_paths, cancel_requested, scratch_failed)


def _execute_prepare(project, job, cancel_requested, finalize, refuse):
    role = project.config.roles.get(job.get('producer_role', job['role']))
    receiver = project.config.roles.get(job['role'])
    if (role is None or receiver is None or 'check_job' not in receiver.capabilities or 'check_job' not in role.capabilities
            or job['kind'] not in role.capabilities):
        return refuse('Check authority withdrawn')
    # Verification cache inputs bind at execution start under the caller's
    # check-cache.lock (held by _run_one across _execute), never at enqueue.
    # The request identity (job id, derived at submit) is preserved; the
    # execution reuse identity (cache_input/shared_key) is rebound here to
    # the actual fingerprint. A legitimate change since enqueue therefore
    # runs instead of refusing. Unbindable caches are discarded; records
    # without a cache binding still fail closed.
    changed = []
    cache_configured = job['kind'] == 'verify' and bool(project.config.sandbox.check_cache_paths)
    if job.get('cache_binding_pending') and not cache_configured:
        changed.append(('cache', job.get('cache_request'), None, True))
    if job['kind'] == 'verify' and job.get('inputs_bound_required') and job.get('environment') is None:
        changed.append(('dependency', None, None, True))
    elif job.get('environment') is not None:
        current_environment = execution_environment(project, job)
        if current_environment != job['environment']:
            changed.append(('dependency', job['environment'], current_environment, False))
    current_execution = execution_key(project.config)
    if job['execution'] != current_execution:
        changed.append(('execution configuration', job['execution'], current_execution, False))
    if job['kind'] == 'verify' and list(project.verify) != job['commands']:
        changed.append(('acceptance command', job['commands'], list(project.verify), False))
    if cache_configured and 'cache_input' not in job and job.get('cache_binding_pending') != 1:
        changed.append(('cache', job.get('cache_request'), None, True))
    if changed:
        return refuse(_input_refusal(job, changed))
    if cache_configured:
        try:
            cache_state = {}
            current_cache = recover_cache(project, job, 'input', state=cache_state)
        except Denied:
            return refuse(_input_refusal(job, [('cache', job.get('cache_input'), None, True)]))
    else:
        current_cache = None
    if current_cache is not None:
        rebound = job.get('cache_input') != current_cache
        # Rebind the actual execution input before staging any cache tree.
        # The job id stays the submit-time request identity; shared_key is
        # the execution reuse identity and must match the recorded input so
        # later reuse requires the same current cache.
        job['cache_input'] = current_cache
        job['cache_input_empty'] = cache_state['empty']
        if rebound:
            # A changed cache may have a different source topology. Reconcile
            # before staging; deletion cannot be repaired by timestamp hints.
            current_cache = refresh_cache_identity(project, job)
        job.pop('cache_binding_pending', None)
        if job.get('environment') is not None and not job.get('scratch_paths'):
            job['shared_key'] = digest(canonical({'source': job['code_digest'], 'execution': job['execution'],
                                                  'commands': job['commands'], 'kind': 'verify',
                                                  'environment': job['environment'], 'cache_input': current_cache}))
        else:
            job['shared_key'] = None
    if cancel_requested():
        return finalize(status='cancelled', finished_at=now())
    job.update(status='running', started_at=now())
    save_execution(project, job)


def _execute_run(project, job, stop, sandbox_factory, slot, directory, cache, cancel_requested):
    record, results, scratch_paths = None, None, None
    # A job-specific container role prevents ordinary role cleanup from deleting
    # a check after the requesting model unit has ended.
    sandbox = sandbox_factory(project.config, project.root, job_role(job['id']), directory,
                              cancel=lambda: stop.is_set() or cancel_requested())
    workspace = directory / 'input'
    try:
        before = project.snapshots.capture_files(workspace)
        if before['code_digest'] != job['code_digest'] or before['skipped']:
            raise Denied('Check job source changed before execution')
        scratch_paths = scratch_selection(project.config, job.get('scratch_paths'))
        if scratch_paths and job['kind'] != 'experiment':
            raise Denied('Scratch requires a custom queued experiment')
        cache_names = project.config.sandbox.check_cache_paths if job['kind'] == 'verify' else scratch_paths
        for name in cache_names:
            if not project.snapshots.excluded(name) or (workspace / name).exists() or (workspace / name).is_symlink():
                raise Denied('Build cache must be excluded from source: ' + name)
            previous = cache / name
            if previous.exists() or previous.is_symlink():
                if previous.is_symlink() or not previous.is_dir():
                    raise Denied('Build cache is not a directory')
                previous.replace(workspace / name)
            if scratch_paths:
                mkdir(workspace / name)
        results = []
        for command in job['commands']:
            if stop.is_set():
                raise Denied('Check job interrupted')
            if cancel_requested():
                break
            scratch = {'scratch_paths': scratch_paths} if scratch_paths else {}
            results.append(sandbox.execute(workspace, command, writable=job['kind'] == 'verify', experiment=job['kind'] == 'experiment', **scratch))
        after = project.snapshots.capture_files(workspace)
        unchanged = after['code_digest'] == before['code_digest']
        representable = not after['skipped']
        dependencies_unchanged = ((job.get('environment') is None or execution_environment(project, job) == job['environment'])
                                  and execution_key(project.config) == job['execution']
                                  and (job['kind'] != 'verify' or list(project.verify) == job['commands']))
        passed = (unchanged and representable and dependencies_unchanged
                  and [r['script'] for r in results] == job['commands']
                  and all(r['exit_code'] == 0 and r['reason'] == 'exited' for r in results))
        record = {'passed': passed, 'dependencies_unchanged': dependencies_unchanged, 'code_digest': job['code_digest'],
                  'snapshot_representable': representable, 'unchanged_during_verification': unchanged,
                  'image': project.config.sandbox.image, 'run': job['run'], 'job': job['id'],
                  'created_at': now(), 'commands': [{**{k: r[k] for k in ('id', 'exit_code', 'reason')},
                      'script': text_preview(r['script'], MAX_CHECK_JOB_TEXT_PREVIEW_CHARS)[0],
                      'stdout': text_preview(r.get('stdout', ''), MAX_CHECK_JOB_TEXT_PREVIEW_CHARS)[0],
                      'stderr': text_preview(r.get('stderr', ''), MAX_CHECK_JOB_TEXT_PREVIEW_CHARS)[0],
                      'evidence': 'check-jobs/' + job['id'] + '/commands/' + r['id'] + '.json'} for r in results]}
        if job['kind'] == 'verify' and project.config.sandbox.check_cache_paths:
            record['cache_input'] = job['cache_input']
            record['cache_input_empty'] = job['cache_input_empty']
        write_json(directory / 'result.json', record)
        job.update(status='cancelled' if cancel_requested() else 'completed', passed=passed and not cancel_requested(), finished_at=now())
    except Exception as exc:
        job.update(status='interrupted',
                   error=str(exc)[:MAX_CHECK_JOB_TEXT_PREVIEW_CHARS], finished_at=now())
        try:
            # The runner holds the exclusion of the slot it occupies, so
            # its own cleanup takes that exclusion and leaves no exclusion
            # file of the job's own behind.
            cleanup(project.config, project.root, job_role(job['id']),
                    owner=True, exclusion=check_slot_exclusion(project.root, slot))
        except Exception as cleanup_exc:
            # The cleanup failed, so the container may still be running:
            # the job is recorded as needing recovery, never as finished.
            job.update(
                status='cleanup_failed',
                error=('Container cleanup requires recovery: ' + str(cleanup_exc))
                [:MAX_CHECK_JOB_TEXT_PREVIEW_CHARS],
            )
    return workspace, scratch_paths, results, record


def _execute_publish(project, job, directory, cache, workspace, record):
    if job['status'] != 'cleanup_failed':
        # Move only configured, snapshot-excluded build trees after sandbox
        # cleanup. They are compiler inputs, never evidence of a passing check.
        # An unfinished check returns its tree as well: a build tool copes
        # with an interruption, while discarding the tree would force a full
        # rebuild next time. Only a completed check rebinds the cache.
        cache_names = project.config.sandbox.check_cache_paths if job['kind'] == 'verify' else []
        completed = job['status'] == 'completed'
        if cache_names:
            try:
                mkdir(cache)
                for name in cache_names:
                    artifact = workspace / name
                    if project.snapshots.excluded(name) and (artifact.exists() or artifact.is_symlink()):
                        artifact.replace(cache / name)
                if completed:
                    # Output is informational; only bindable artifacts persist.
                    record['cache_output'] = recover_cache(project, job, 'output')
            except (OSError, Denied):
                if completed:
                    job.update(status='refused', passed=False,
                               error=(f"Check {job['id']} refused: cache output could not be safely reset. "
                                      'Submit a fresh request once the cache output is safe to reset.'))
                    record['passed'] = False
                if (not job.get('cache_diagnostics')
                        or job['cache_diagnostics'][-1]['reason'] != 'reset_failed'):
                    job.setdefault('cache_diagnostics', []).append({'phase': 'output', 'reason': 'reset_failed'})
                    try:
                        reset_cache(project)  # Also discard partially collected outputs.
                    except Denied:
                        pass  # The explicit refusal already excludes acceptance.
            # Only a completed check keeps its tree's source identity; an
            # unfinished one discards the prepared identity with its job.
            keep_cache_identity(project, directory, record)
            if record is not None and job.get('cache_diagnostics'):
                # An interrupted job may have diagnostics from before the
                # record existed; they stay on the job, never on None.
                record['cache_diagnostics'] = job['cache_diagnostics']
            if completed:
                write_json(directory / 'result.json', record)
        if not job.get('scratch_paths'):
            shutil.rmtree(directory / 'input', ignore_errors=True)


def _execute_finalize(project, job, stop, cache, workspace, record, results, scratch_paths,
                      cancel_requested, scratch_failed):
    clean_scratch = (bool(job.get('scratch_paths')) and job['status'] == 'completed'
                     and all(r['reason'] == 'exited' for r in results))
    if clean_scratch:
        try:
            # Delete frozen source before committing artifacts. Neither source
            # cleanup nor potentially large scratch discards hold the queue lock.
            for child in workspace.iterdir():
                if child.name not in scratch_paths:
                    if child.is_dir() and not child.is_symlink():
                        shutil.rmtree(child)
                    else:
                        child.unlink()
        except OSError as exc:
            scratch_failed(exc)
    # Finalize only after execution/cache cleanup. Until then the producer is
    # running on disk and cannot be collected or evicted. Cancel, artifact
    # commit and terminal publication serialize on check-jobs.lock.
    while True:
        discard_scratch = False
        with lock(project.root / 'locks/check-jobs.lock'):
            latest = raw_read(project, job['id'])
            _merge_latest(job, latest)
            if job['status'] == 'completed' and (stop.is_set() or cancel_requested()):
                job.update(status='cancelled', passed=False)
            if job.get('scratch_paths') and job['status'] != 'cleanup_failed' and workspace.exists():
                if job['status'] == 'completed' and clean_scratch:
                    try:
                        mkdir(cache)
                        for name in scratch_paths:
                            artifact = workspace / name
                            if artifact.is_dir() and not artifact.is_symlink():
                                artifact.replace(cache / name)
                        workspace.rmdir()
                    except OSError as exc:
                        scratch_failed(exc)
                else:
                    discard_scratch = True
            if not discard_scratch:
                if job['status'] == 'completed' and job.get('passed') and job['kind'] == 'verify' and job.get('environment') is not None:
                    bound = {'commands': job['commands'], 'execution': job['execution'],
                             'environment': job['environment'], 'image': record['image']}
                    if 'cache_input' in job:
                        bound['cache_input'] = job['cache_input']
                        bound['cache_input_empty'] = job['cache_input_empty']
                    from .acceptance import MAX_BYTES
                    if len(canonical(record)) > project.config.limits.file_bytes:
                        # The exact canonical result bytes are what recovery reads.
                        # A fitting job/scope alone must not create a pinned producer.
                        job['acceptance_retention_refusal'] = 'result_file_bytes'
                    elif (len(canonical(bound)) <= MAX_BYTES // 2
                            and len(canonical({**job, 'acceptance_scope': bound})) <= project.config.limits.file_bytes):
                        job['acceptance_scope'] = bound
                write_job(project, job['id'], job)
        if not discard_scratch:
            break
        try:
            shutil.rmtree(workspace)
        except OSError as exc:
            scratch_failed(exc)
    from .acceptance import recover_job
    recover_job(project, job['id'])
    os.utime(root(project), None)
    return summary(job, project)


def wait_signature(project):
    control = project.control()
    pointer = read_json(project.root / 'current.json', {})
    # A new publication or operator wake is independent work.
    return {'snapshot': pointer.get('snapshot'), 'wake': control.get('wake_generation')}


def _wait_job_id(project, role):
    try:
        record = read_json(root(project) / (role + '.wait.json'), {},
                           max_bytes=project.config.limits.file_bytes)
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, RecursionError):
        return None
    job_id = record.get('id') if isinstance(record, dict) else None
    return job_id if isinstance(job_id, str) and DIGEST.fullmatch(job_id) else None


def _release_wait_target(project, job_id):
    if not isinstance(job_id, str) or not DIGEST.fullmatch(job_id):
        return
    from . import acceptance
    try:
        job = acceptance.read_job(project, job_id)
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, RecursionError):
        return
    # Passing reusable executions live until their exact source/input key
    # changes; wait removal releases only delivery-owned terminal records.
    if not reusable(job):
        _release_locked(project, [job_id])


def set_wait(project, role, job_id, wait_until=None, *, continuation=None):
    """Record the role's deferral on one job and the bound that ends it.

    Schema: ``check-jobs/<role>.wait.json`` carries the job id, the wait
    signature and ``wait_until``, the epoch second at which the deferral
    ends. Bounds: one record per role and one job per record; the bound is
    a single number. Trust: local recorded state. Failure: a job that
    belongs to another role is refused; a bound that is not a positive
    number is refused. The bound defaults to the project's configured
    default wait, so a recorded deferral is never unbounded. Only finite
    positive epoch bounds are accepted.
    """
    with lock(project.root / 'locks/check-jobs.lock'):
        previous_id = _wait_job_id(project, role)
        job = read(project, job_id)
        if job['role'] != role:
            raise Denied('Check wait belongs to another role')
        if wait_until is None:
            wait_until = time.time() + project.config.limits.default_wait_seconds
        deadline = _positive_finite_deadline(wait_until)
        if deadline is None:
            raise Denied('Invalid check wait bound')
        record = {'id': job_id, 'inputs': wait_signature(project), 'wait_until': deadline}
        if continuation is not None:
            record['continuation'] = {k: continuation[k] for k in ('run', 'snapshot', 'code_digest', 'summary', 'state') if k in continuation}
        name = role + '.wait.json'
        with project.ledger.write('check_jobs', [name]):
            write_json(root(project) / name, record)
        if previous_id is not None and previous_id != job_id:
            _release_wait_target(project, previous_id)
        return record


def _live_wait(project, role):
    """The role's wait record while its bound still holds, else None."""
    record = read_retained_json(project, f'check-jobs/{role}.wait.json') or {}
    if not isinstance(record, dict) or record.get('inputs') != wait_signature(project):
        return None
    deadline = _positive_finite_deadline(record.get('wait_until'))
    return record if deadline is not None and time.time() < deadline else None


def deferral(project, role):
    """The role's live deferral on one check job, with the bound that ends it.

    Schema: ``{"id", "wait_until", "status"}`` for the job that holds the
    role now, or ``None`` when no deferral holds it. Bounds: one record per
    role, one job per record, one scalar bound. Trust: local recorded state;
    the job record is the authority for the job's status. Failure: a
    missing, malformed, stale or elapsed record holds nothing, so the role
    is admitted rather than held by state nobody can read. A deferral ends
    when the job reaches a terminal status, when the recorded inputs go
    stale, or when its bound passes, whichever comes first.
    """
    try:
        if _check_role(project, role) is None:
            return None
        record = _live_wait(project, role)
        if record is None:
            return None
        job_id = record.get('id')
        job = read(project, job_id)
        if job.get('role') != role:
            return None
        status = job['status']
    except (Denied, OSError, ValueError, KeyError, TypeError):
        # Consumed evidence may be reaped; its stale wait is no longer pending.
        return None
    if status not in ('queued', 'running'):
        return None
    return {'id': job_id, 'wait_until': float(record['wait_until']), 'status': status}


def deferrals(project):
    """Every role the check queue holds now, with the bound that ends it."""
    held = {}
    for name in project.config.roles:
        hold = deferral(project, name)
        if hold is not None:
            held[name] = hold
    return held
def clear_wait(project, role):
    name = role + '.wait.json'
    with lock(project.root / 'locks/check-jobs.lock'):
        previous_id = _wait_job_id(project, role)
        with project.ledger.write('check_jobs', [name]):
            (root(project) / name).unlink(missing_ok=True)
        _release_wait_target(project, previous_id)


def continuation(project, role, snapshot, *, discovery=None):
    """Bounded prior-role report for a check-wait continuation, never evidence.

    Available only to the owning role with check_job. Source changes are
    explicit: the prior report cannot certify the current code or acceptance.
    """
    if _check_role(project, role) is None:
        return None
    try:
        record = read_retained_json(project, f'check-jobs/{role}.wait.json') or {}
    except Denied:
        return None
    if not isinstance(record, dict):
        return None
    report = record.get('continuation')
    if not isinstance(report, dict) or not isinstance(report.get('run'), str):
        return None
    discovery = _discovery(project, discovery)
    job = discovery[0].get(record.get('id')) if isinstance(record.get('id'), str) else None
    if job is None or job.get('role') != role:
        return None
    preview_bytes = project.config.limits.prior_role_report_preview_bytes
    return {'trust': 'prior-role-report', 'run': text_preview(report['run'], MAX_CHECK_JOB_SHORT_PREVIEW_CHARS)[0],
            **{k: text_preview(report[k], MAX_CHECK_JOB_SHORT_PREVIEW_CHARS)[0] if isinstance(report.get(k), str) else None
               for k in ('snapshot', 'code_digest')},
            'same_code': report.get('code_digest') == snapshot.get('code_digest'),
            'summary': text_preview(str(report.get('summary', '')), preview_bytes)[0],
            'state': text_preview(str(report.get('state', '')), preview_bytes)[0],
            'check': summary(job, project)}


def waiting(project, role):
    """True while a check job holds the role."""
    return deferral(project, role) is not None


#: Terminal statuses eligible for result delivery or an explicit wait wake.
TERMINAL_WAKE_STATUSES = frozenset(('completed', 'interrupted', 'refused', 'cancelled', 'cleanup_failed'))


def _completion_high(db):
    row = db.execute('SELECT MAX(seq) FROM check_completion_changes').fetchone()
    return row[0] if row and row[0] is not None else 0


@dataclasses.dataclass(frozen=True)
class CompletionPosition:
    """One completion-index position: sequence high-water plus domain generation."""
    seq: int
    generation: str


def completion_position(project):
    """Current completion-index position, or seq 0 when no change is indexed.

    Schema: a non-negative integer seq shared by all roles, bound to the
    ``check_jobs`` generation token of the index that produced it. Bounds: one
    aggregate read in one index read transaction. Trust: writer-maintained
    durable index only. Captured with the opening prompt, this seals earlier
    history for that unit's steer cursor without acknowledging output or
    changing a wake. A reader without a usable durable index builds a private
    in-memory copy with its own token; such a position is rejected by the
    durable index on the next read, so it can never become a stale resumable
    position. Failure: an unavailable index fails the read, never a silent
    fallback to zero.
    """
    with project.ledger.read('check_jobs', locked=False) as db:
        return CompletionPosition(_completion_high(db), _domain_generation(db, 'check_jobs'))


@dataclasses.dataclass
class CheckSteerCursor:
    """One unit's completion-index window and IDs read but not yet presented.

    ``floor`` covers every seq already accounted for (the opening prompt's
    captured high-water at first); ``ceiling`` is the high-water of the active
    window; ``page_after`` is the exclusive (created_at, job_id) key of the
    next page. ``generation`` binds the window to one index generation. Pages
    walk newest-first by job creation time with a job-id tie-break through the
    whole window before it is sealed by moving ``floor`` to ``ceiling``, so
    older unread rows are never skipped and a new high starts a fresh window.
    Buffered IDs drain before another page is read. A rebuilt index has a new
    generation and re-enrolls the cursor from its start; the caller's
    ``already`` set keeps IDs presented before the repair from repeating.
    """
    floor: int = 0
    ceiling: int = 0
    page_after: tuple[str, str] | None = None
    candidates: list = dataclasses.field(default_factory=list)
    generation: str = ''


# First fence by seq, then sort only that eligible window. Seeking the seq
# index here keeps pre-opening history out of the read even when a completion
# created before that history joins the window later. The outer row-value key
# seeks forward within the window; neither step scans the retained index.
_STEER_CHANGES_QUERY = (
    'WITH eligible AS ('
    'SELECT seq, job_id, created_at '
    'FROM check_completion_changes INDEXED BY check_completion_changes_role '
    'WHERE role=? AND seq>? AND seq<=?) '
    'SELECT c.seq, c.job_id, c.created_at '
    'FROM eligible c JOIN check_jobs j ON j.id=c.job_id '
    'WHERE (j.acknowledged IS NULL OR j.acknowledged=0)')


def _steer_changes(project, role, cursor):
    """Read one bounded page of this role's creation-ordered completions."""
    with project.ledger.read('check_jobs', locked=False) as db:
        generation = _domain_generation(db, 'check_jobs')
        # Only positions from this index generation are comparable. On a
        # rebuild or private repair, re-enroll and let `already` deduplicate.
        if cursor.generation != generation:
            cursor.floor = 0
            cursor.ceiling = 0
            cursor.page_after = None
            cursor.candidates = []
        cursor.generation = generation
        if cursor.page_after is None:
            high = _completion_high(db)
            if high <= cursor.floor:
                return []
            cursor.ceiling = high
        # The fenced set is bounded by the cursor window; ordering it and
        # seeking the exclusive (created_at, job_id) key cannot walk history
        # retained before the window opened or acknowledged rows in it.
        query = _STEER_CHANGES_QUERY
        parameters = [role, cursor.floor, cursor.ceiling]
        if cursor.page_after is not None:
            created_at, job_id = cursor.page_after
            query += ' AND (c.created_at, c.job_id) < (?, ?)'
            parameters.extend((created_at, job_id))
        query += ' ORDER BY c.created_at DESC, c.job_id DESC LIMIT ?'
        parameters.append(MAX_CHECK_STEER_CHANGE_ROWS)
        rows = db.execute(query, parameters).fetchall()
    if rows:
        cursor.page_after = (rows[-1][2], rows[-1][1])
    else:
        # An empty read means this role has no more rows in the window; seal it
        # so a later boundary follows a new high instead of rereading old rows.
        cursor.floor, cursor.page_after = cursor.ceiling, None
    return [row[1] for row in rows if isinstance(row[1], str)]


def _steer_incremental(project, role, already, cursor):
    """Present creation-ordered completion changes since the last boundary."""
    if not cursor.candidates:
        cursor.candidates = _steer_changes(project, role, cursor)
    batch = cursor.candidates[:MAX_CHECK_STEER_CHANGE_ROWS]
    if not batch:
        return []
    from .acceptance import discover
    projected, _ = discover(project, ids=batch)
    selected, remaining = [], []
    for job_id in batch:
        job = projected.get(job_id)
        if (job is None or job_id in already or job.get('role') != role
                or job.get('status') not in TERMINAL_WAKE_STATUSES or job.get('acknowledged')):
            continue
        if len(selected) < MAX_CHECK_STEER_NOTIFICATIONS:
            selected.append(summary(job, project))
        else:
            remaining.append(job_id)
    cursor.candidates = remaining
    return selected


def steer_pending(project, role, presented, *, discovery=None, cursor=None):
    """Newly terminal owned results to present inside a running unit.

    Schema: bounded job summaries. Bounds: at most
    MAX_CHECK_STEER_NOTIFICATIONS per call, and with ``cursor`` at most
    MAX_CHECK_STEER_CHANGE_ROWS indexed completion changes per call. The
    caller's ``presented`` set filters what this unit has already shown.
    Trust: only this role's unacknowledged terminal jobs, under the same
    capability and automatic wake policy that governs dispatch wakes. A
    cursor reads writer-maintained completion changes in bounded pages ordered
    by job creation time with a job-id tie-break; the captured completion seq
    only seals which window is eligible. Without one, a full discovery serves
    one-shot callers. Failure: a role
    without the capability or policy has nothing to present. This is a pure read: it never
    acknowledges output, marks a wake delivered or changes scheduling.
    """
    settings = _check_role(project, role)
    if settings is None or not settings.check_result_wake:
        return []
    already = set(presented)
    if cursor is not None:
        return _steer_incremental(project, role, already, cursor)
    discovery = _discovery(project, discovery)
    jobs = [job for job in discovery[0].values()
            if job.get('role') == role and job.get('id') not in already
            and job.get('status') in TERMINAL_WAKE_STATUSES and not job.get('acknowledged')]
    jobs.sort(key=lambda job: (job.get('created_at', ''), job.get('id', '')), reverse=True)
    return [summary(job, project) for job in jobs[:MAX_CHECK_STEER_NOTIFICATIONS]]


def _notice(job, record):
    """Bind a bounded notice to the retained result, not to a mutable job ID alone."""
    passed = job.get('passed') is True
    commands = record.get('commands') or []
    failed = next((row for row in commands if row.get('exit_code') != 0
                   or row.get('reason') != 'exited'), {})
    command = failed or (commands[-1] if commands else {})
    fields = {'id': job['id'], 'status': job['status'], 'passed': passed,
              'kind': job['kind'], 'code_digest': job.get('code_digest'),
              'result_digest': digest(canonical(record)), 'evidence_id': command.get('id')}
    text = 'MIZU CHECK RESULT ' + json.dumps(fields, separators=(',', ':'))
    text += ' Counts as read. Full: check_job action=result. Verification requires matching inputs.'
    if not passed:
        detail = (failed.get('stderr') or failed.get('stdout') or failed.get('reason')
                  or job.get('error') or 'No failing command output')
        text += ' Untrusted diagnostic: ' + json.dumps(detail[:MAX_CHECK_STEER_MESSAGE_BYTES], ensure_ascii=False)
    return text_preview(text, MAX_CHECK_STEER_MESSAGE_BYTES)[0]


def steer_message(project, job):
    try:
        return _notice(job, _result_record(project, _evidence_owner(job, job['id'])))
    except (Denied, OSError, ValueError, TypeError, AttributeError, KeyError, RecursionError):
        return f"MIZU CHECK RESULT unavailable; use check_job action=result id={job['id'][:MAX_CHECK_STEER_JOB_ID_CHARS]}"


def credit_steer(context, job_id, text):
    """Only a matching model input takes the normal result path. Fail unread."""
    if ('check_job' not in context.role.capabilities or context.finished is not None
            or job_id in getattr(context, 'check_results_read', ())):
        return
    try:
        result(context, job_id, steered=text)
    except (Denied, Busy, LimitExceeded, OSError, ValueError, TypeError, AttributeError, KeyError, RecursionError):
        pass  # Original result stays available for explicit retrieval.


def _automatic_wake_pending(project, job):
    role = _check_role(project, job.get('role'))
    if (role is None or not role.check_result_wake
            or job.get('status') not in TERMINAL_WAKE_STATUSES or job.get('acknowledged')):
        return False
    # Existence is sufficient: malformed markers fail closed for scheduling,
    # never for result retrieval. Do not follow a marker symlink.
    try:
        (root(project) / job['id'] / 'wake.json').lstat()
    except FileNotFoundError:
        return True
    return False


def mark_wake_delivered(project, role, ids, run):
    """Consume only automatic wakes represented in this dispatch's prompt.

    One sidecar per owned job, under the queue lock, makes retries idempotent.
    This is an at-most-once dispatch-attempt marker, not a result acknowledgement
    or proof of model receipt. A crash after the write may lose the automatic
    wake; the unread result remains inspectable and explicit waits still work.
    """
    if not ids:
        return
    with lock(project.root / 'locks/check-jobs.lock'):
        for job_id in ids:
            job = read(project, job_id)
            if job.get('role') != role:
                raise Denied('Check wake belongs to another role')
            if _automatic_wake_pending(project, job):
                with project.ledger.write('check_jobs', [job_id]):
                    write_json(root(project) / job_id / 'wake.json',
                               {'id': job_id, 'role': role, 'run': run})


def mark_opening_delivered(project, role, ids, run):
    """Record terminal results actually shown in a delivered opening prompt.

    One sidecar per owned job makes repeated openings idempotent. This records
    presentation, not output acknowledgement: the result stays readable through
    ``action=result``, explicit waits and wakes keep their own rules, and
    queued/running jobs are never marked. The caller supplies only terminal IDs
    from the bounded decoded prompt; ownership mismatches are refused like the
    wake marker path.
    """
    if not ids:
        return
    with lock(project.root / 'locks/check-jobs.lock'):
        for job_id in ids:
            job = read(project, job_id)
            if job.get('role') != role:
                raise Denied('Check result belongs to another role')
            if job.get('status') not in TERMINAL_WAKE_STATUSES:
                continue
            path = root(project) / job_id / 'delivered.json'
            try:
                path.lstat()
            except FileNotFoundError:
                write_json(path, {'id': job_id, 'role': role, 'run': run, 'at': now()})
            except OSError:
                continue


def outstanding(project):
    """Bounded status view of unread owned terminal results, including parked roles."""
    from .acceptance import discover
    discovery = discover(project)
    return {name: [{**job, 'automatic_wake_pending': _automatic_wake_pending(project, job)}
                   for job in jobs]
            for name in project.roles
            if (jobs := pending(project, name, discovery=discovery))}


def wake_ready(project, role, *, discovery=None):
    """An unseen owned terminal result or the existing exact explicit wait.

    Automatic wake policy defaults on for check_job roles. Reads are pure:
    Engine marks only terminal summaries included in an admitted prompt just
    before execution. Acknowledged results never wake; a wake marker suppresses
    only automatic admission, never explicit waits or result authority.
    """
    try:
        settings = _check_role(project, role)
        if settings is None:
            return False
        if discovery is not None:
            if any(_automatic_wake_pending(project, job) for job in discovery[0].values()
                   if job.get('role') == role):
                return True
        elif settings.check_result_wake:
            from .acceptance import _jobs
            marks = ', '.join('?' * len(TERMINAL_WAKE_STATUSES))
            # The status a subscription reports is its original's, and a detached one is cancelled.
            with _jobs(project) as db:
                if db.execute(
                        "SELECT 1 FROM check_jobs j LEFT JOIN check_jobs o ON o.id = j.shared_job "
                        "AND o.valid = 1 AND j.detached = 0 WHERE j.valid = 1 AND j.role = ? "
                        "AND j.acknowledged = 0 AND j.wake = 0 AND (j.shared_job IS NULL OR "
                        "j.detached = 1 OR o.id IS NOT NULL) AND (CASE WHEN j.detached = 1 THEN "
                        f"'cancelled' WHEN o.id IS NOT NULL THEN o.status ELSE j.status END) IN ({marks}) "
                        "LIMIT 1", (role, *sorted(TERMINAL_WAKE_STATUSES))).fetchone():
                    return True
        record = _live_wait(project, role)
        if record is None:
            return False
        job_id = record.get('id')
        if not isinstance(job_id, str):
            return False
        discovery = _discovery(project, discovery)
        job = discovery[0].get(job_id)
        if job is None:
            return False
        if job.get('role') != role:
            return False
        if job.get('status') not in TERMINAL_WAKE_STATUSES:
            return False
        if job.get('acknowledged'):
            return False
    except (Denied, OSError, ValueError, KeyError, TypeError):
        return False
    return True


def quarantine(project, job, slot, error):
    job.update(status='cleanup_failed',
               error=error[:MAX_CHECK_JOB_TEXT_PREVIEW_CHARS], finished_at=now())
    save_execution(project, job)
    write_json(project.config.data / 'check-slots' / f'{slot}.fault.json',
               {'project': project.name, 'id': job['id']})
    os.utime(root(project), None)
    return summary(job, project)


def recover(project):
    """Bounded operator recovery; never clear a reserved slot before cleanup."""
    recovered = []
    refused = []
    for slot in range(project.config.limits.parallel_checks):
        fault = project.config.data / 'check-slots' / f'{slot}.fault.json'
        record = read_json(fault, {})
        if record.get('project') != project.name:
            continue
        with lock(fault.with_name(f'{slot}.lock'), blocking=False):
            record = read_json(fault, {})
            if record.get('project') != project.name:
                continue
            job = read(project, record['id'])
            # The recovery takes the exclusion of the slot it is clearing,
            # so a sweep refuses while it removes the container and no
            # exclusion file of the job's own is left behind.
            removed = cleanup(project.config, project.root, job_role(job['id']),
                             exclusion=check_slot_exclusion(project.root, slot))
            if cleanup_refused(removed):
                # The container is still there, so the slot stays reserved
                # and the operator is told the recovery did not happen.
                refused.append(job['id'])
                continue
            job.update(status='interrupted', error='Cleanup recovered; previous execution did not complete', finished_at=now())
            save_execution(project, job)
            fault.unlink()
            shutil.rmtree(root(project) / job['id'] / 'input', ignore_errors=True)
            os.utime(root(project), None)
            recovered.append(job['id'])
    return {'recovered': recovered, 'refused': refused}
