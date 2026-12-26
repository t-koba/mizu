"""Durable fail-closed workspace fence for optional safe-point seals.

All mutations require writer/workspace exclusions, then publication.lock.
The marker is local coordination data, not a model-controlled tool surface.
"""
from __future__ import annotations

from .run_records import RUN_BYTES, RUN_ID, writer_start
from .snapshot import pointer_at
from .pending_units import PendingUnits
from mizu_development.progress import matches_seal, requires_successor
from .errors import Denied
from .fs import DIGEST, ID, canonical, lock, read_json, sync_dir, write_json

NAME = 'safe-point.json'
_FIELDS = {'version', 'role', 'profile', 'source_run', 'run', 'base', 'snapshot'}


def read(store):
    missing = object()
    row = read_json(store.root / NAME, missing, max_bytes=4096)
    if row is missing:
        return None
    if (not isinstance(row, dict) or set(row) != _FIELDS
            or type(row['version']) is not int or row['version'] != 1
            or any(not isinstance(row[k], str) or not pattern.fullmatch(row[k])
                   for k, pattern in (('role', ID), ('profile', ID), ('source_run', RUN_ID),
                                      ('run', RUN_ID), ('base', DIGEST)))
            or (row['snapshot'] is not None and (not isinstance(row['snapshot'], str)
                                                 or not DIGEST.fullmatch(row['snapshot'])))):
        raise Denied('Malformed safe-point workspace fence')
    return row


def pending_hint(store):
    """Fail-closed pre-admission hint; guard() remains the authority.

    A malformed or temporarily unreadable fence must not make an event-driven
    writer fail before its ordinary FIFO admission. Treat uncertainty as a
    reason to avoid an early unchanged-work skip, then let guard() validate it
    under the acquired exclusions.
    """
    try:
        return read(store) is not None
    except Exception:
        return True


def _current(store):
    pointer = pointer_at(store.root)
    current = store.get(store._history_at(pointer)[-1])
    return current, PendingUnits(pointer)


def _target(store, row):
    target = store.get(row['snapshot'])
    finish = read_json(store.root / 'runs' / row['run'] / 'finish-intent.json', None,
                       max_bytes=RUN_BYTES)
    if (not matches_seal(target, finish)
            or target.get('author') != row['role']
            or target.get('run') != row['run'] or target.get('parent') != row['base']):
        raise Denied('Safe-point seal binding mismatch')
    return finish


def _inspect(store, row, current, pending):
    for run in {row['source_run'], row['run']}:
        writer_start(store, run, row['role'], row['base'])
    if row['snapshot'] == current['id']:
        required = requires_successor(_target(store, row))
        matching = pending.sources.get(row['run'])
        if required:
            if (matching is None or matching['role'] != row['role']
                    or matching['snapshot'] != row['snapshot']):
                raise Denied('Safe-point continuation commitment is unconfirmed')
        elif matching:
            raise Denied('Unexpected safe-point continuation')
        return True
    if current['id'] != row['base']:
        raise Denied('Workspace head moved with an unresolved safe-point fence')
    if row['snapshot'] is not None:
        _target(store, row)
    if row['run'] in pending.sources:
        raise Denied('Unexpected unpublished safe-point continuation')
    return False


def guard(store, role):
    """After FIFO/execution admission, reconcile or block before workspace use.

    Only an exact current publication plus its durable seal and (for a
    pinned continuation outcome) atomic committed continuation can
    retire a marker left after publication.
    No history-only or result-sidecar claim is publication proof.
    """
    with lock(store.root / 'locks/publication.lock'):
        row = read(store)
        if row is None:
            return None
        if _inspect(store, row, *_current(store)):
            (store.root / NAME).unlink()
            sync_dir(store.root)
            return None
        if row['role'] != role:
            raise Denied('Workspace fenced by an unsealed safe-point run; original role must recover')
        return row


def begin(context, profile):
    store = context.project.snapshots
    with lock(store.root / 'locks/publication.lock'):
        if read(store) is not None:
            raise Denied('Safe-point workspace fence already exists')
        row = dict(version=1, role=context.role.name, profile=profile,
                   source_run=context.run_dir.name, run=context.run_dir.name,
                   base=context.snapshot['id'], snapshot=None)
        current, _ = _current(store)
        if current['id'] != row['base']:
            raise Denied('Safe-point input is no longer current')
        write_json(store.root / NAME, row, exclusive=True)


def abandon(context):
    """Remove this run's fence when the checkpoint claim never succeeded."""
    store = context.project.snapshots
    with lock(store.root / 'locks/publication.lock'):
        row = read(store)
        if row is None:
            raise Denied('Safe-point fence disappeared before checkpoint claim')
        if (row['role'] != context.role.name or row['source_run'] != context.run_dir.name
                or row['run'] != context.run_dir.name or row['base'] != context.snapshot['id']
                or row['snapshot'] is not None):
            raise Denied('Safe-point fence changed before checkpoint claim')
        (store.root / NAME).unlink()
        sync_dir(store.root)


def recover(store, row, run):
    """Begin a new finish-only attempt, without resetting any workspace files.

    The old run/finish/error records remain unchanged.
    """
    with lock(store.root / 'locks/publication.lock'):
        if read(store) != row:
            raise Denied('Safe-point fence changed before recovery')
        current, pending = _current(store)
        if _inspect(store, row, current, pending):
            raise Denied('Safe-point seal already published; retry admission')
        # An interrupted continuation successor must first be reconciled by
        # its existing exactly-once admission owner, never bypassed here.
        if row['role'] in pending.roots:
            raise Denied('Pending continuation must settle before safe-point recovery')
        write_json(store.root / NAME, {**row, 'run': run, 'snapshot': None})


def publish(store, role, run, snapshot, finished):
    """Pin the prepared seal and derive the same obligation as crash recovery."""
    with lock(store.root / 'locks/publication.lock'):
        row = read(store)
        if (row is None or row['role'] != role or row['run'] != run
                or row['snapshot'] is not None):
            raise Denied('Safe-point publication lost its workspace fence')
        writer_start(store, run, role, row['base'])
        candidate = {**row, 'snapshot': snapshot['id']}
        intent = _target(store, candidate)
        if canonical(intent) != canonical(finished):
            raise Denied('Safe-point finish intent changed before publication')
        yielded_by = (role, run) if requires_successor(intent) else None
        write_json(store.root / NAME, candidate)
    store.publish(snapshot, yielded_by=yielded_by)
    guard(store, role)
