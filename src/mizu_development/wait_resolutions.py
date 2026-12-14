"""Select, construct and replay automatic held-open wait resolutions."""
from __future__ import annotations

import datetime as dt
from functools import partial

from mizu import object_waits
from mizu.prompt_sections import included
from mizu.publication import Publication
from mizu.errors import Busy, ConfigError, Denied, LimitExceeded, MissingPublicationPrerequisite, MissingPublicationReceipt
from mizu.fs import DIGEST, ID, PREVIEW_BYTES, canonical, digest, now
from mizu.snapshot import SnapshotNotDescendant
from . import notices, published_waits, waits


# Intrinsic canonical member growth, including its leading comma. The exact
# maximum shape (64-byte hex identities, three-digit rev, UTC seconds) is
# checked in test_work_item_resolution; no general record budget is raised.
MAX_RESOLUTION_BYTES = 521

PROJECT_KEYS = published_waits.PROJECT_KEYS | {'work_item_wait_resolution'}
_UNAVAILABLE = (Busy, ConfigError, Denied, LimitExceeded, OSError, ValueError, TypeError,
                KeyError, AttributeError, OverflowError, RecursionError)


def validate(settings, roles):
    raw = settings.get('work_item_wait_resolution', 'reopen')
    if isinstance(raw, list):
        if any(not isinstance(name, str) or not ID.fullmatch(name) for name in raw):
            raise ConfigError('project.work_item_wait_resolution requires role names')
        holders = set(raw)
        if len(holders) != len(raw) or not holders.issubset(roles):
            raise ConfigError('project.work_item_wait_resolution requires unique assigned roles')
    elif raw not in ('reopen', 'manual'):
        raise ConfigError('project.work_item_wait_resolution must be reopen, manual or a list of assigned roles')
    published_waits.validate(settings)


def _holders(settings, roles):
    raw = settings.get('work_item_wait_resolution', 'reopen')
    if isinstance(raw, list):
        return raw
    return roles if raw == 'reopen' else ()


def effective_mode(settings, holder):
    return 'reopen' if holder in _holders(settings, (holder,)) else 'manual'


def writer(role):
    return (role is not None and role.workspace == 'write'
            and {'work_order', 'work_items_transition'} <= set(role.capabilities))


def authorized(role):
    return (writer(role) and 'queue' in role.event_wakes and 'queues' in role.capabilities
            and 'queues' in included(role))


def automatic_kinds(settings, holder):
    if effective_mode(settings, holder) != 'reopen':
        return ()
    return ('publication_ci', 'object_resolved', *published_waits.automatic_kinds(settings))


def _digest(value):
    return isinstance(value, str) and DIGEST.fullmatch(value) is not None


def validate_resolution(store, previous, record, *, allow_missing_proof=False):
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
    stamp = value['resolved_at']
    try:
        valid_stamp = (isinstance(stamp, str) and len(stamp) == 25
                       and dt.datetime.fromisoformat(stamp).isoformat(timespec='seconds') == stamp
                       and stamp.endswith('+00:00'))
    except ValueError:
        valid_stamp = False
    if not valid_stamp:
        raise Denied('Invalid wait resolution time')
    if not waits.evaluated(wait):
        return
    try:
        wait = waits.stored(store, wait)
    except MissingPublicationReceipt:
        if not allow_missing_proof:
            raise
        wait = previous['wait']
    evidence = value['evidence']
    if wait['kind'] == 'object_resolved':
        if value['kind'] != 'due':
            raise Denied('Invalid object resolution outcome')
        object_waits.validate(store, wait, previous['holder'], evidence)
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
                return
            raise
        if (receipt['branch'] != wait['branch'] or receipt['code_digest'] != snapshot['code_digest']
                or receipt.get('snapshot_id', snapshot['id']) != snapshot['id']
                or digest(canonical(receipt)) != evidence['receipt_digest']):
            raise Denied('Wait resolution publication mismatch')
        if incomplete:
            return
    else:
        raise Denied('Unsupported automatic wait resolution')


def observe(store, item, *, receipt_cache=None, receipt_keys=None, published=None):
    """Return exact local proof, or no resolution; never request CI.

    Candidate and receipt discovery reuse the existing bounded CI mechanisms.
    Ancestry checkers live only for this observation; manifests and exact receipts
    are still validated per candidate. Discovery is advisory; locked resolution
    repeats it with a fresh read under the publication lock.
    """
    from mizu import ci_waits
    wait = waits.stored(store, item['wait'])
    if wait['kind'] == 'object_resolved':
        return object_waits.observe(store, wait, item)
    if wait['kind'] in published_waits.TABLE:
        snapshot = published() if published is not None else store.snapshots.get()
        return published_waits.proof(wait, snapshot)
    if wait['kind'] != 'publication_ci' or not item.get('delivery'):
        return None
    wait_distance = store.snapshots._descendant_distance_from(wait['snapshot_id'])
    delivery_distance = store.snapshots._descendant_distance_from(item['delivery']['snapshot_id'])
    receipt_keys = ci_waits._receipt_keys(store) if receipt_keys is None else receipt_keys
    for sid, candidate in ci_waits._candidates(store, item, True, newest_first=True,
                                              wait_distance=wait_distance, receipt_keys=receipt_keys):
        if candidate is None:
            continue
        try:
            delivery_distance(sid)
        except SnapshotNotDescendant:
            continue
        snapshot = store.snapshots.get(sid)
        if snapshot['code_digest'] in (wait['code_digest'], item['delivery']['code_digest']):
            continue
        evidence = {'snapshot_id': sid, 'code_digest': snapshot['code_digest']}
        resolved = ci_waits._resolved(store, wait, evidence, receipt_cache=receipt_cache,
                                      wait_distance=wait_distance, receipt_keys=receipt_keys)
        if resolved is not None:
            receipt = Publication.read_receipt(store.root, resolved['publication_id'])
            return {'kind': 'superseded', 'evidence': {
                **evidence, 'publication_id': receipt['publication_id'],
                'receipt_digest': digest(canonical(receipt))}}
    return None


def reduce_message(message, predecessor, item_id, ordinal):
    """Replay a request independently or a result with exactly its linked request."""
    from .lifecycle import expand_request, successor
    if 'wait_result' not in message:
        return expand_request(message, item_id, ordinal)
    prior = predecessor()
    request = expand_request(prior, item_id, ordinal - 1) if prior else None
    encoded = canonical(request)
    result = message['wait_result']
    if (set(message) != {'wait_result'} or not isinstance(result, dict)
            or set(result) != {'request_digest', 'kind', 'resolved_at', 'evidence'}
            or not isinstance(result['resolved_at'], str) or len(canonical(message)) > MAX_RESOLUTION_BYTES
            or not request or 'wait_result' in request or 'wait_resolution' in request
            or request.get('id') != item_id
            or type(request.get('rev')) is not int or request['rev'] != ordinal - 1
            or request.get('status') != 'blocked' or not request.get('holder')
            or not waits.evaluated(request.get('wait'))
            or len(encoded) > PREVIEW_BYTES or result['request_digest'] != digest(encoded)):
        raise Denied('Invalid wait result request binding')
    holder = request['holder']
    record = successor(request, 'open', holder, holder, 'Automatically resolved recorded wait',
                       stamp=result['resolved_at'])
    record['wait_resolution'] = {
        'wait_rev': request['rev'], 'wait_digest': digest(canonical(request['wait'])),
        'kind': result['kind'], 'resolved_at': result['resolved_at'], 'evidence': result['evidence']}
    return record


def resolve_locked(store, item_id, expected_rev, actor):
    """Recheck subscription and local evidence under the host CAS locks."""

    def build(current, previous):
        if current['status'] != 'blocked' or current['holder'] != actor:
            raise Denied('Automatic resolution requires the current held waiter')
        subscribed = automatic_kinds(store.wait_settings(), actor)
        if (current.get('wait') or {}).get('kind') not in subscribed:
            raise Denied('Automatic wait reopening is not subscribed')
        proof = observe(store, current)
        if proof is None:
            raise Denied('Wait has no exact resolution evidence')
        # Bind the logical revision, not a blocked_since projection of legacy history.
        return {'wait_result': {**proof, 'request_digest': digest(canonical(previous)),
                                'resolved_at': now()}}

    return store._transition_cas(item_id, expected_rev, build, publication=True)


def compile_policy(settings, roles, writable_config):
    """Apply published defaults and bind eligible writers on writable projects."""
    published_waits.apply_defaults(settings)
    if writable_config is None:
        return {}
    holders = set(_holders(settings, roles))
    if not holders:
        return {}
    try:
        routes = notices.resolution_queues(writable_config)
    except _UNAVAILABLE:
        return {}
    result = {}
    for route in routes.values():
        holder, = route.fields['holder'].values
        if holder in holders and authorized(writable_config.roles[holder]):
            result[holder] = partial(prepare, route, writable_config.queues[route.ack_queue])
    return result


def prepare(route, ack, project, role_name, effective, *, role):
    """Produce holder notices for proven waits; return attempts or None.

    Only CAS attempts consume the budget: pending evidence must not starve
    later candidates. Effective grants may narrow but never replace project grants.
    """
    from mizu import ci_waits, work_items
    if role_name not in project.roles:
        return None
    actual = project.config.roles.get(role_name)
    selected = effective.roles.get(role_name)
    for grant in (actual, selected, role) if role is not None else (actual, selected):
        if not authorized(grant) or grant.name != role_name:
            return None
    store = project.work_items
    kinds = automatic_kinds(store.wait_settings(), role_name)
    if not kinds:
        return None
    for queues in (project.config.queues, effective.queues, store.queues):
        if queues.get(route.name) != route or queues.get(route.ack_queue) != ack:
            return None
    limit = effective.limits.work_items_prompt
    work_items.validate_open_limit(limit)
    try:
        candidates = store.current_items(statuses=('blocked',), wait_kinds=kinds,
                                         holder=role_name, include_blocked_since=True)
        receipt_keys = ci_waits._receipt_keys(store)
    except _UNAVAILABLE:
        return None
    attempts = 0
    receipt_cache = {}
    published = waits.current_snapshot_once(store)
    for item in candidates:
        if attempts == limit:
            break
        if (item['status'] != 'blocked' or item['holder'] != role_name
                or item['rev'] == work_items.MAX_REVISIONS
                or (item.get('wait') or {}).get('kind') not in kinds):
            continue
        try:
            proof = observe(store, item, receipt_cache=receipt_cache, receipt_keys=receipt_keys,
                            published=published)
            if proof is None:
                continue
            attempts += 1
            resolve_locked(store, item['id'], item['rev'], role_name)
        except _UNAVAILABLE:
            continue
    return attempts
