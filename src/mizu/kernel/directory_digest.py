"""Bounded content facts for named directories under a trusted host root."""
import contextlib
import hashlib
import os
import re
import stat
from pathlib import Path

from .. import platform
from ..errors import Denied
from ..fs import _same_file, canonical, digest, relative_parts


def _entry_stamp(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _observed_entry(root, relative, observed):
    path = root
    target = root / relative
    for part in relative.parts:
        path /= part
        try:
            info = path.lstat()
        except FileNotFoundError:
            observed.setdefault(path, None)
            return None
        if (stat.S_ISLNK(info.st_mode)
                or getattr(info, 'st_file_attributes', 0) & 0x400
                or path != target and not stat.S_ISDIR(info.st_mode)):
            raise Denied('Unsafe directory path')
        observed.setdefault(path, _entry_stamp(info))
    return info


@contextlib.contextmanager
def _pinned_open(root, relative, directory, observed):
    # Pin every component on POSIX. The portable fallback checks named
    # components before/after use, like safe_read's documented fallback.
    if platform.HAS_OPENAT and platform.HAS_DIR_FD:
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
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
        _observed_entry(root, relative, observed)
        yield root / relative
        _observed_entry(root, relative, observed)


def directory_digest(root: Path, base: str, names: tuple[str, ...], *,
                     max_entries: int, max_bytes: int, include_mtime: bool,
                     diagnostic=None, state=None) -> str | None:
    """Bind directory trees under caller-held exclusion. None never means empty.

    Count every name including directories, absent roots and hardlink aliases.
    Bind internal link topology by relative name, not by host inode number.
    Always check timestamps for concurrent edits, even when excluded from identity.
    """
    base = Path(*relative_parts(base))
    if (not isinstance(names, tuple) or not names
            or any(len(relative_parts(name)) != 1 for name in names)
            or type(include_mtime) is not bool
            or any(type(limit) is not int or limit < 0 for limit in (max_entries, max_bytes))):
        raise Denied('Invalid directory digest request')
    configured = {base / name for name in names}
    if len(configured) != len(names):
        raise Denied('Duplicate directory names')
    observed, entries, hardlinks = {}, {}, {}
    total = 0

    def unbound(reason='unstable', relative=None):
        if diagnostic is not None:
            diagnostic['reason'] = reason
            path = relative.relative_to(base).as_posix() if relative is not None else ''
            # Entry names are untrusted command output, not host diagnostics.
            if (path and len(path) <= 256 and all(part not in ('.', '..') for part in path.split('/'))
                    and re.fullmatch(r'[A-Za-z0-9_. /-]+', path)):
                diagnostic['path'] = path
        return None

    try:
        pending = [base / name for name in reversed(names)]
        while pending:
            relative = pending.pop()
            if len(entries) >= max_entries:
                return unbound('entry_limit', relative)
            info = _observed_entry(root, relative, observed)
            key = relative.relative_to(base).as_posix()
            if info is None:
                entries[key] = {'absent': True}
                continue
            value = {'mode': stat.S_IMODE(info.st_mode)}
            if include_mtime:
                value['mtime_ns'] = info.st_mtime_ns
            if stat.S_ISDIR(info.st_mode):
                children = []
                with _pinned_open(root, relative, True, observed) as node, os.scandir(node) as listing:
                    if isinstance(node, int) and not _same_file(info, os.fstat(node)):
                        return unbound(relative=relative)
                    for child in listing:
                        if len(entries) + len(pending) + len(children) + 1 >= max_entries:
                            return unbound('entry_limit', relative)
                        children.append(child.name)
                children.sort()
                value['children'] = children
                pending.extend(relative / name for name in reversed(children))
            elif stat.S_ISREG(info.st_mode) and info.st_nlink >= 1 and relative not in configured:
                total += info.st_size
                if total > max_bytes:
                    return unbound('byte_limit', relative)
                with _pinned_open(root, relative, False, observed) as node:
                    stream = os.fdopen(os.dup(node), 'rb') if isinstance(node, int) else node.open('rb')
                    with stream:
                        before = os.fstat(stream.fileno())
                        if not stat.S_ISREG(before.st_mode) or not _same_file(info, before):
                            return unbound(relative=relative)
                        hasher, remaining = hashlib.sha256(), info.st_size
                        while remaining:
                            data = stream.read(min(remaining, 1024 * 1024))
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
                changed = path.relative_to(root)
                return unbound(relative=changed if changed.is_relative_to(base) else None)
        fingerprint = digest(canonical({'names': list(names), 'entries': entries}))
        if state is not None:
            state['empty'] = all(value.get('absent') or value.get('children') == []
                                 for value in entries.values())
        return fingerprint
    except (OSError, Denied, ValueError, UnicodeError):
        return unbound('unsafe_or_unreadable', relative)
