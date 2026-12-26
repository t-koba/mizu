"""Declared publisher records in the SharedRecords store.

The publisher CLI is a trusted host entry point, not a model capability. Its
principal is fixed here. Declarations are data: exact snapshot subjects and
bounded discriminated publisher payloads, with no executable policy. The
records are the publication results that ``publication_ci`` waits read.
"""
import contextlib
from functools import partial

from mizu.errors import ConfigError, Denied, LimitExceeded
from mizu.fs import DIGEST, PREVIEW_BYTES, canonical, digest, lock, mkdir, now, touch_directory
from mizu.shared_records import KindPolicy, ScanProgress, SharedRecords, _name

PUBLISHER = 'publisher.cli'


def _bound(value):
    return type(value) is int and 1 <= value <= PREVIEW_BYTES


def configuration(raw=None):
    raw = {} if raw is None else raw
    try:
        # There is one publisher terminal route and at most one authority.
        if type(raw) is not dict or len(raw) > 1:
            raise ValueError
        for kind, row in raw.items():
            _name(kind, kind=True)
            _name(f'host/{kind}/' + 'a' * 64)
            if type(row) is not dict:
                raise ValueError
            reason = row['variants']['refused']['reason']['maximum']
            if (not _bound(row['maximum']) or not _bound(reason) or type(row['wake']) is not bool
                    or row != {
                        'writer': PUBLISHER, 'route': 'publication_wait', 'wake': row['wake'],
                        'retention': 'permanent', 'acknowledgement': 'explicit',
                        'subject': 'snapshot', 'maximum': row['maximum'],
                        'variants': {
                            'refused': {'reason': {'type': 'text', 'maximum': reason}},
                            'superseded': {'replacement': {'type': 'newer_snapshot'}},
                        }}):
                raise ValueError
        return raw
    except (KeyError, ValueError, TypeError, Denied) as exc:
        raise ConfigError('Invalid declared record policy') from exc


def _subject_id(value):
    if (type(value) is not dict or set(value) != {'snapshot_id', 'code_digest'}
            or any(not isinstance(v, str) or not DIGEST.fullmatch(v) for v in value.values())):
        raise Denied('Expected an exact snapshot and code digest')
    return value['snapshot_id']


def _snapshot(snapshots, value):
    snapshot = snapshots.get(_subject_id(value))
    if snapshot['id'] != value['snapshot_id'] or snapshot['code_digest'] != value['code_digest']:
        raise Denied('Host record snapshot digest mismatch')


def _validate(snapshots, policy, subject, payload):
    _snapshot(snapshots, subject)
    if type(payload) is not dict or type(payload.get('outcome')) is not str:
        raise Denied('Host record outcome is required')
    fields = policy['variants'].get(payload['outcome'])
    if fields is None or set(payload) != {'outcome', *fields}:
        raise Denied('Host record payload differs from declaration')
    for field, spec in fields.items():
        value = payload[field]
        if spec['type'] == 'text':
            if not isinstance(value, str) or not value.strip() or len(value) > spec['maximum']:
                raise Denied('Host record text is blank or exceeds declared bound')
        else:
            _snapshot(snapshots, value)
            snapshots.require_descendant(subject['snapshot_id'], value['snapshot_id'])


def store(root, snapshots, policies):
    return SharedRecords(root, {kind: KindPolicy(frozenset({row['writer']}),
        partial(_validate, snapshots, row), maximum=row['maximum'])
        for kind, row in configuration(policies).items()})


def _id(kind, subject):
    return f'host/{kind}/{_subject_id(subject)}'


def write_publisher(project, *, kind, subject, payload):
    """Authenticated host route; no caller-supplied principal or timestamp.

    One create-only identity per kind/candidate makes uncertain-write replay
    exact and conflicting outcomes fail closed. No event-ID search or index.
    """
    policies = project.config.record_kinds
    shared = store(project.root, project.snapshots, policies)
    if kind not in shared.policies:
        raise Denied('Publisher record kind is undeclared')
    record_id = _id(kind, subject)
    with lock(project.root / 'locks' / 'publication.lock'):
        existing = shared.lookup(record_id, sync=True)
        if existing is not None:
            envelope, computed = existing
            # Both variants contain only objects and strings. Compare against
            # the validated record, never regenerate its trusted timestamp.
            if envelope['subject'] != subject or envelope['payload'] != payload:
                raise Denied('Shared record identity conflict')
        else:
            envelope = dict(schema=1, id=record_id, kind=kind, writer=PUBLISHER,
                            created_at=now(), subject=subject, payload=payload)
            computed = shared.put(envelope, writer=PUBLISHER)
    # Non-authoritative platform hint only when this declaration enables wake.
    if policies[kind]['wake']:
        _wake(project)
    return {'record': envelope, 'record_digest': computed}


def _wake(project):
    """Best-effort host watch hint, never delivery or model admission authority."""
    with contextlib.suppress(OSError, NotImplementedError, Denied):
        from mizu_development.work_history import _directory
        directory = project.root / 'waits'
        _directory(directory)
        mkdir(directory)
        touch_directory(directory)


def retained_snapshots(project, skipped):
    """Only a complete scan of validated sources can authorize reclamation."""
    ids = set()
    limit = project.config.limits.host_record_reference_scan_entries
    progress = ScanProgress()
    root = project.root
    try:
        shared = store(root, project.snapshots, project.config.record_kinds)
        with contextlib.closing(shared.records(namespace="host", scan_limit=limit,
                                               scan_progress=progress)) as records:
            for envelope, _ in records:
                subject, payload = envelope['subject'], envelope['payload']
                if envelope['id'] != _id(envelope['kind'], subject):
                    raise Denied('Publisher record subject mismatch')
                ids.add(subject['snapshot_id'])
                if payload['outcome'] == 'superseded':
                    ids.add(payload['replacement']['snapshot_id'])
        # No lookahead at the limit: exact EOF is also unproven.
        if progress.entries_examined == limit:
            skipped.add(root / 'shared-records' / 'host')
    except (Denied, LimitExceeded, OSError, ValueError):
        skipped.add(root / 'shared-records' / 'host')
    return ids


def publication_result(work_items, item, *, sync=True):
    """Exact source lookup only; no receipt/absence/head inference.

    The existing CI-wait delivery owns holder/revision receipts. This record is
    the permanent source authority and is revalidated before each delivery;
    acknowledgement settles the exact envelope that was delivered.
    """
    wait = item['wait']
    if wait['kind'] != 'publication_ci':
        return None
    policies = work_items.record_kinds
    shared = store(work_items.root, work_items.snapshots, policies)
    for kind, policy in policies.items():
        if not policy['wake']:
            continue
        subject = {key: wait[key] for key in ('snapshot_id', 'code_digest')}
        record_id = _id(kind, subject)
        result = shared.lookup(record_id, sync=sync)
        if result is None:
            continue
        envelope, computed = result
        if envelope['subject'] != subject:
            raise Denied('Publisher record subject mismatch')
        return {'kind': 'publication_outcome', 'trust': 'host-record',
                'work_item': item['id'], 'rev': item['rev'], 'holder': item['holder'],
                **subject, 'wait_digest': digest(canonical(wait)),
                'source_record': record_id, 'source_digest': computed,
                'outcome': envelope['payload'], 'observed_at': envelope['created_at']}
    return None
