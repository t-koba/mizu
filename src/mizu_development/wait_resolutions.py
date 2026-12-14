"""Select, construct and replay automatic held-open wait resolutions."""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from functools import partial
from types import MappingProxyType

from mizu import object_waits
from mizu.kernel.queues import Queue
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


def _object(store, wait, item, **context):
    return object_waits.observe(store, wait, item)


def _published(store, wait, item, *, published=None, **context):
    snapshot = published() if published is not None else store.snapshots.get()
    return published_waits.proof(wait, snapshot)


def _publication(store, wait, item, *, receipt_cache=None, receipt_keys=None, **context):
    from mizu import ci_waits
    if not item.get('delivery'):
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


# Installed proof functions only. Direct observations validate stored waits
# independently of subscriptions; preparation supplies the selected subset.
EVALUATORS = MappingProxyType({'publication_ci': _publication, 'object_resolved': _object,
                               'code_change': _published, 'snapshot_identity': _published})


def observe(store, item, evaluators=EVALUATORS, **context):
    wait = waits.stored(store, item['wait'])
    evaluate = evaluators.get(wait['kind'])
    if evaluate is not None:
        return evaluate(store, wait, item, **context)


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


def _subscribed(settings, holder, evaluators):
    if effective_mode(settings, holder) != 'reopen':
        return {}
    return {k: fn for k, fn in evaluators.items()
            if k not in published_waits.TABLE or published_waits.subscribed(settings, k, 'reopen')}


def _active(store, holder, selection):
    selected = selection()
    return selected and _subscribed(store.wait_settings(), holder, selected)


def resolve_locked(store, item_id, expected_rev, actor, selection):
    """Recheck subscription and local evidence under the host CAS locks."""

    def build(current, previous):
        if current['status'] != 'blocked' or current['holder'] != actor:
            raise Denied('Automatic resolution requires the current held waiter')
        subscribed = _active(store, actor, selection)
        if (current.get('wait') or {}).get('kind') not in subscribed:
            raise Denied('Automatic wait reopening is not subscribed')
        proof = observe(store, current, subscribed)
        if proof is None:
            raise Denied('Wait has no exact resolution evidence')
        # Bind the logical revision, not a blocked_since projection of legacy history.
        return {'wait_result': {**proof, 'request_digest': digest(canonical(previous)),
                                'resolved_at': now()}}

    return store._transition_cas(item_id, expected_rev, build, publication=True)


@dataclass(frozen=True)
class Consumer:
    history: Queue
    route: Queue
    ack: Queue
    evaluators: tuple[str, ...]

    def matches(self, queues):
        return all(queues.get(q.name) == q for q in (self.history, self.route, self.ack))

    def bind(self, config, settings, roles):
        holder, = self.route.fields['holder'].values
        if holder not in roles or not authorized(config.roles[holder]) or not self.matches(config.queues):
            return None
        selected = _subscribed(settings, holder, {k: EVALUATORS[k] for k in self.evaluators})
        if selected:
            return holder, partial(prepare, self, selected)


def parse_consumers(raw, queues):
    from mizu.work_items import HISTORY_QUEUE
    if not isinstance(raw, dict):
        raise ConfigError('queue_consumers must be a table')
    if not raw:
        return {}
    try:
        routes = notices.resolution_queues(queues)
    except (Denied, LimitExceeded) as exc:
        raise ConfigError(str(exc)) from exc
    result = {}
    for name, spec in raw.items():
        if (name not in routes or not isinstance(spec, dict) or spec.keys() != {'source', 'evaluators'}
                or spec['source'] != HISTORY_QUEUE or HISTORY_QUEUE not in queues):
            raise ConfigError(f'Invalid queue_consumers.{name} work-history resolution route')
        names = spec['evaluators']
        if (not isinstance(names, list) or not names
                or any(not isinstance(k, str) or k not in EVALUATORS for k in names)
                or len(set(names)) != len(names)):
            raise ConfigError(f'queue_consumers.{name}.evaluators requires unique shipped evaluator names')
        route = routes[name]
        result[name] = Consumer(queues[HISTORY_QUEUE], route, queues[route.ack_queue], tuple(names))
    return result


def prepare(consumer, selected, project, role_name, effective, *, role):
    """Only CAS attempts consume the budget. Recheck all grants under lock."""
    from mizu import ci_waits, work_items
    store = project.work_items

    def selection():
        if (role_name not in project.roles or not consumer.matches(store.queues)
                or role is not None and (not authorized(role) or role.name != role_name)):
            return {}
        for config in (project.config, effective):
            grant = config.roles.get(role_name)
            if (not authorized(grant) or grant.name != role_name
                    or config.queue_consumers.get(consumer.route.name) != consumer
                    or not consumer.matches(config.queues)):
                return {}
        return _subscribed(project.settings, role_name, selected)

    try:
        evaluators = _active(store, role_name, selection)
    except _UNAVAILABLE:
        return None
    if not evaluators:
        return None
    kinds = tuple(evaluators)
    limit = effective.limits.work_items_prompt
    work_items.validate_open_limit(limit)
    try:
        candidates = store.current_items(statuses=('blocked',), wait_kinds=kinds,
                                         holder=role_name, include_blocked_since=True)
        receipt_keys = ci_waits._receipt_keys(store) if 'publication_ci' in kinds else None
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
            proof = observe(store, item, evaluators, receipt_cache=receipt_cache, receipt_keys=receipt_keys,
                            published=published)
            if proof is None:
                continue
            attempts += 1
            resolve_locked(store, item['id'], item['rev'], role_name, selection)
        except _UNAVAILABLE:
            continue
    return attempts
