"""Host-only wait reconciliation; reads never call this lifecycle writer."""
from __future__ import annotations

import datetime as dt

from .errors import (Busy, ConfigError, Denied, LimitExceeded,
                     MissingPublicationPrerequisite, MissingPublicationReceipt)
from .fs import DIGEST, canonical, digest
from .snapshot import SnapshotNotDescendant
from .work_item_waits import (PUBLISHED_CONTENT_KIND, current_snapshot_once,
                              published_content_due, subscribed)


def _digest(value):
    return isinstance(value, str) and DIGEST.fullmatch(value) is not None


def observe(store, item, *, receipt_cache=None, receipt_keys=None, published=None):
    """Return exact local proof, or no resolution; never request CI.

    Candidate and receipt discovery reuse the existing bounded CI mechanisms.
    Ancestry checkers live only for this observation; manifests and exact receipts
    are still validated per candidate. Discovery is advisory; transition repeats
    it with a fresh read under the publication lock.
    """
    wait = store._stored_wait(item['wait'])
    if wait['kind'] == 'object_resolved':
        from .object_waits import observe as observe_object
        return observe_object(store, wait, item)
    if wait['kind'] == PUBLISHED_CONTENT_KIND:
        snapshot = published() if published is not None else store.snapshots.get()
        if not published_content_due(wait, snapshot):
            return None
        return {'kind': 'due', 'evidence': {
            'snapshot_id': snapshot['id'], 'code_digest': snapshot['code_digest']}}
    if wait['kind'] != 'publication_ci' or not item.get('delivery'):
        return None
    from .ci_waits import _candidates, _receipt_keys, _resolved
    from .publication import Publication
    wait_distance = store.snapshots._descendant_distance_from(wait['snapshot_id'])
    delivery_distance = store.snapshots._descendant_distance_from(item['delivery']['snapshot_id'])
    receipt_keys = _receipt_keys(store) if receipt_keys is None else receipt_keys
    for sid, candidate in _candidates(store, item, True, newest_first=True,
                                     wait_distance=wait_distance, receipt_keys=receipt_keys):
        if candidate is None:
            continue
        try:
            delivery_distance(sid)
        except SnapshotNotDescendant:
            # Discovery proves wait ancestry, not delivery ancestry. Skip only
            # proven negatives; uncertain delivery evidence must stop resolution.
            continue
        snapshot = store.snapshots.get(sid)
        if snapshot['code_digest'] in (wait['code_digest'], item['delivery']['code_digest']):
            continue
        evidence = {'snapshot_id': sid, 'code_digest': snapshot['code_digest']}
        resolved = _resolved(store, wait, evidence, receipt_cache=receipt_cache,
                             wait_distance=wait_distance, receipt_keys=receipt_keys)
        if resolved is not None:
            receipt = Publication.read_receipt(store.root, resolved['publication_id'])
            return {'kind': 'superseded', 'evidence': {
                **evidence, 'publication_id': receipt['publication_id'],
                'receipt_digest': digest(canonical(receipt))}}
    return None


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
    if snapshot['code_digest'] != evidence['code_digest']:
        raise Denied('Wait resolution snapshot digest mismatch')
    if wait['kind'] == PUBLISHED_CONTENT_KIND:
        if value['kind'] != 'due' or not published_content_due(wait, snapshot):
            raise Denied('Wait resolution does not prove code change')
    elif publication:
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


def authorized(role):
    return (role is not None and role.workspace == 'write' and 'queue' in role.event_wakes
            and {'work_order', 'work_items_transition', 'queues'} <= set(role.capabilities))


def automatic_kinds(store):
    settings = store.wait_settings()
    if settings.get('work_item_wait_resolution', 'reopen') != 'reopen':
        return ()
    kinds = ('publication_ci', 'object_resolved')
    return (*kinds, PUBLISHED_CONTENT_KIND) if subscribed(settings, 'reopen') else kinds


def _blocked_candidates(store, holder, kinds):
    """Materialize one holder's requests before any CAS can change the index."""
    from .ledger import rows
    slots = ','.join('?' for _ in kinds)
    with store._ledger.read('items', locked=False) as db:
        found = rows(db,
            "SELECT item, doing_since, blocked_since FROM items INDEXED BY items_ci_wait"
            f" WHERE status='blocked' AND wait_kind IN ({slots}) AND holder=? ORDER BY id",
            (*kinds, holder))
    return [store._decode(*entry)[0] for entry in found]


def reconcile(project, role_name, *, limit):
    """Produce notices for proven waits. Only CAS attempts consume the budget;
    pending evidence must not starve a later candidate. Each append repeats
    proof under publication and record locks. Public projections never call here.
    """
    from . import queue_facts, work_notices
    from .work_items import MAX_REVISIONS, MAX_OPEN_PAGE_ROWS
    if type(limit) is not int or not 1 <= limit <= MAX_OPEN_PAGE_ROWS:
        raise Denied('Invalid wait reconciliation limit')
    store = project.work_items
    kinds = automatic_kinds(store)
    if not kinds or role_name not in project.roles or not authorized(project.config.roles.get(role_name)):
        return None
    waking = queue_facts.waking(project.config, role_name)
    if not any(name in waking and decl.fields['holder'].values == (role_name,)
               for name, decl in work_notices.resolution_queues(store).items()):
        return None
    candidates = _blocked_candidates(store, role_name, kinds)
    attempts = 0
    from .ci_waits import _receipt_keys
    receipt_cache = {}  # Call-local advisory reuse, capped by snapshot history_index.
    receipt_keys = _receipt_keys(store)
    published = current_snapshot_once(store)
    for item in candidates:
        if attempts == limit:
            break
        if (item['status'] != 'blocked' or item['holder'] != role_name
                or item['rev'] == MAX_REVISIONS
                or (item.get('wait') or {}).get('kind') not in kinds):
            continue
        try:
            proof = observe(store, item, receipt_cache=receipt_cache, receipt_keys=receipt_keys,
                            published=published)
        except (Busy, ConfigError, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, RecursionError):
            # Missing/corrupt/ambiguous evidence confers no transition authority.
            continue
        if proof is None:
            continue
        # Even an uncertain write may have committed. Bound all CAS attempts.
        attempts += 1
        try:
            store.transition(
                item['id'], expected_rev=item['rev'], status='open', actor=role_name,
                reason='Automatically resolved recorded wait', _resolve_wait=True)
        except (Busy, ConfigError, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, RecursionError):
            # CAS refusal or an uncertain write may follow a competing append;
            # the fresh state stays discoverable through the normal reads.
            continue
    return attempts
