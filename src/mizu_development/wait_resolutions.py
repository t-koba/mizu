"""Plan development wait resolutions. The host rechecks proof under lock,
appends the revision and notice, and recovers missing notices on restart.
"""
from __future__ import annotations

from functools import partial

from mizu import ci_waits, object_waits, work_items, work_notices
from mizu.prompt_sections import included
from mizu.publication import Publication
from mizu.errors import Busy, ConfigError, Denied, LimitExceeded
from mizu.fs import canonical, digest
from mizu.snapshot import SnapshotNotDescendant
from mizu.work_item_waits import current_snapshot_once
from . import published_waits


PROJECT_KEYS = published_waits.PROJECT_KEYS | {'work_item_wait_resolution'}
_UNAVAILABLE = (Busy, ConfigError, Denied, LimitExceeded, OSError, ValueError, TypeError,
                KeyError, AttributeError, OverflowError, RecursionError)


def validate(settings):
    if settings.get('work_item_wait_resolution', 'reopen') not in ('reopen', 'manual'):
        raise ConfigError('project.work_item_wait_resolution must be reopen or manual')
    published_waits.validate(settings)


def writer(role):
    return (role is not None and role.workspace == 'write'
            and {'work_order', 'work_items_transition'} <= set(role.capabilities))


def authorized(role):
    return (writer(role) and 'queue' in role.event_wakes and 'queues' in role.capabilities
            and 'queues' in included(role))


def automatic_kinds(settings):
    """Automatically reopenable wait kinds for one project subscription."""
    if settings.get('work_item_wait_resolution', 'reopen') != 'reopen':
        return ()
    return ('publication_ci', 'object_resolved', *published_waits.automatic_kinds(settings))


def observe(store, item, *, receipt_cache=None, receipt_keys=None, published=None):
    """Return exact local proof, or no resolution; never request CI.

    Candidate and receipt discovery reuse the existing bounded CI mechanisms.
    Ancestry checkers live only for this observation; manifests and exact receipts
    are still validated per candidate. Discovery is advisory; transition repeats
    it with a fresh read under the publication lock.
    """
    wait = store._stored_wait(item['wait'])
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


def subscriptions(project):
    """Bind only validated holder routes (including their exact wake and ack)."""
    if not automatic_kinds(project.settings):
        return {}
    config = project.config
    try:
        routes = work_notices.resolution_queues(config)
    except _UNAVAILABLE:
        return {}
    result = {}
    for route in routes.values():
        holder, = route.fields['holder'].values
        writer_role = config.roles.get(holder)
        if holder in project.roles and authorized(writer_role) and writer_role.name == holder:
            result[holder] = partial(prepare, route, config.queues[route.ack_queue])
    return result


def prepare(route, ack, project, role_name, effective, *, role):
    """Produce holder notices for proven waits; return attempts or None.

    Only CAS attempts consume the budget: pending evidence must not starve
    later candidates. Effective grants may narrow but never replace project grants.
    """
    if role_name not in project.roles:
        return None
    actual = project.config.roles.get(role_name)
    selected = effective.roles.get(role_name)
    for grant in (actual, selected, role) if role is not None else (actual, selected):
        if not authorized(grant) or grant.name != role_name:
            return None
    store = project.work_items
    kinds = automatic_kinds(store.wait_settings())
    if not kinds:
        return None
    for queues in (project.config.queues, effective.queues, store.queues):
        if queues.get(route.name) != route or queues.get(route.ack_queue) != ack:
            return None
    limit = effective.limits.work_items_prompt
    work_items.validate_open_limit(limit)
    try:
        candidates = store.blocked_candidates(role_name, kinds)
        receipt_keys = ci_waits._receipt_keys(store)
    except _UNAVAILABLE:
        # Unavailable evidence must not suppress independent wakes.
        return None
    attempts = 0
    receipt_cache = {}
    published = current_snapshot_once(store)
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
            store.transition(
                item['id'], expected_rev=item['rev'], status='open', actor=role_name,
                reason='Automatically resolved recorded wait', _resolve_wait=True)
        except _UNAVAILABLE:
            continue
    return attempts
