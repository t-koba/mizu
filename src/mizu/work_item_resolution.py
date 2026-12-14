"""Host-only wait-resolution validation and byte bound; planning lives in development."""
from __future__ import annotations

import datetime as dt

from mizu_development import published_waits
from .errors import Denied, MissingPublicationPrerequisite, MissingPublicationReceipt
from .fs import DIGEST, canonical, digest


def _digest(value):
    return isinstance(value, str) and DIGEST.fullmatch(value) is not None


def validate(store, previous, record, *, allow_missing_proof=False):
    """Replay proof structure; only history replay tolerates absent publication proof."""
    value = record['wait_resolution']
    wait = previous.get('wait')
    if (not isinstance(value, dict)
            or set(value) != {'wait_rev', 'wait_digest', 'kind', 'evidence', 'resolved_at'}
            or previous['status'] != 'blocked' or record['status'] != 'open'
            or previous['holder'] is None or record['actor'] != previous['holder']
            or record['holder'] != previous['holder']
            or type(value['wait_rev']) is not int or value['wait_rev'] != previous['rev']
            or value['wait_digest'] != digest(canonical(wait))
            or value['resolved_at'] != record['updated_at']
            or any(record.get(key) != previous.get(key) for key in
                   ('scope', 'delivery', 'smoke_refs'))):
        raise Denied('Invalid work-item wait resolution binding')
    # The writer uses this exact UTC seconds format, bounding the new field.
    stamp = value['resolved_at']
    try:
        valid_stamp = (isinstance(stamp, str) and len(stamp) == 25
                       and dt.datetime.fromisoformat(stamp).isoformat(timespec='seconds') == stamp
                       and stamp.endswith('+00:00'))
    except ValueError:
        valid_stamp = False
    if not valid_stamp:
        raise Denied('Invalid wait resolution time')
    from .work_item_waits import evaluated
    if not evaluated(wait):
        return  # A resolution of a wait the product no longer evaluates stays as written.
    try:
        wait = store._stored_wait(wait)
    except MissingPublicationReceipt:
        if not allow_missing_proof:
            raise
        # Preserve the exact stored condition; absent proof cannot resolve it.
        wait = previous['wait']
    evidence = value['evidence']
    if wait['kind'] == 'object_resolved':
        from .object_waits import validate as validate_object
        if value['kind'] != 'due':
            raise Denied('Invalid object resolution outcome')
        validate_object(store, wait, previous['holder'], evidence)
        return
    publication = wait['kind'] == 'publication_ci'
    fields = {'snapshot_id', 'code_digest'} | ({'publication_id', 'receipt_digest'} if publication else set())
    if (not isinstance(evidence, dict) or set(evidence) != fields
            or not all(_digest(v) for v in evidence.values())):
        raise Denied('Invalid wait resolution evidence')
    snapshot = store.snapshots.binding(evidence['snapshot_id'])
    if wait['kind'] in published_waits.TABLE:
        published_waits.replay(wait, snapshot, value['kind'], evidence)
    elif publication:
        if snapshot['code_digest'] != evidence['code_digest']:
            raise Denied('Wait resolution snapshot digest mismatch')
        delivery = previous.get('delivery')
        if (value['kind'] != 'superseded' or not delivery
                or snapshot['code_digest'] in (wait['code_digest'], delivery['code_digest'])):
            raise Denied('Wait resolution does not supersede delivery')
        store.snapshots.require_descendant(delivery['snapshot_id'], snapshot['id'])
        store.snapshots.require_descendant(wait['snapshot_id'], snapshot['id'])
        from .publication import Publication
        incomplete = False
        try:
            receipt = Publication.read_receipt(store.root, evidence['publication_id'])
        except MissingPublicationPrerequisite as exc:
            if not allow_missing_proof:
                raise
            receipt = exc.partial_receipt
            if not isinstance(receipt, dict):
                raise Denied('Missing publication prerequisite lacks a validated receipt')
            incomplete = True
        except MissingPublicationReceipt:
            if allow_missing_proof:
                return  # No receipt remains to compare; the record grants no authority.
            raise
        if (receipt['branch'] != wait['branch'] or receipt['code_digest'] != snapshot['code_digest']
                or receipt.get('snapshot_id', snapshot['id']) != snapshot['id']
                or digest(canonical(receipt)) != evidence['receipt_digest']):
            raise Denied('Wait resolution publication mismatch')
        if incomplete:
            return  # A matching partial receipt keeps history readable, never authoritative.
    else:
        raise Denied('Unsupported automatic wait resolution')


# Intrinsic canonical member growth, including its leading comma. The exact
# maximum shape (64-byte hex identities, three-digit rev, UTC seconds) is
# checked in test_work_item_resolution; no general record budget is raised.
MAX_RESOLUTION_BYTES = 521
