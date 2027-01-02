"""Local wait lifecycle: immutable proof, holder authority, no CI requests."""
import copy
import dataclasses
import json
import unittest
from unittest.mock import patch

from mizu_development import lifecycle, open_pages, work_bounds, work_review
from support import (Fixture, ScriptDriver, bind_delivery, corrupt_history_record, forget_ledger,
                     history_message, history_message_path, history_record, with_vcs_wait_driver)
from mizu import queue_facts
from mizu_development import work_order
from mizu_development import wait_resolutions as resolutions
from mizu.config import load
from mizu.distribution import public_source_identity
from mizu.errors import (Busy, ConfigError, Denied, LimitExceeded,
                         MissingPublicationPrerequisite, MissingPublicationReceipt)
from mizu.fs import PREVIEW_BYTES, canonical, digest, read_json
from support import history_write_json as write_json
from mizu.project import Project, ProjectSettings, check_project_settings
from mizu_development.publication import Publication
from mizu.unit_prompts import prompt_for
from mizu_development.work_history import MAX_EVENT_BYTES
from mizu.platform import IS_WINDOWS


class WaitResolutionTests(Fixture):
    def setUp(self):
        super().setUp()
        self.config = with_vcs_wait_driver(self.config, updates={
            'poll_enabled': True, 'command': ['configured-adapter'], 'ci_branch': 'published'})
        self.project = Project(self.config, 'sample')
        self.store = self.project.work_items
        self.baseline = self.project.snapshots.get()

    def block(self, key='item', kind='code_change', actor='worker', delivery=True):
        item = self.store.create(actor=actor, idempotency_key=key, title='Wait for evidence',
                                 scope='Exact accepted scope')['record']['work_item']
        if kind == 'publication_ci':
            if delivery:
                item = bind_delivery(self.project, item['id'], self.baseline['id'])
            wait = {'kind': kind, 'snapshot_id': self.baseline['id'], 'checks': ['unit']}
        else:
            wait = {'kind': kind}
        return self.store.transition(item['id'], expected_rev=item['rev'], status='blocked',
                                     actor=actor, wait=wait)

    def snapshot(self, label='changed', *, parent=None, publish=True):
        snapshots = self.project.snapshots
        (self.project.workspace / 'change.txt').write_text(label)
        snapshot = snapshots.create(snapshots.capture_files(self.project.workspace),
            goal='Goal', state='State', run=None, outcome='wait', summary=label,
            **({'parent': parent} if parent else {}))
        if publish:
            snapshots.publish(snapshot)
        return snapshot

    def receipt(self, snapshot, *, source='d' * 40, branch='published'):
        publication = Publication(self.project.root, source, snapshot['code_digest'], branch,
                                  'push', projection=public_source_identity(snapshot['files']))
        intent, _ = publication.prepare('approval', 'run')
        publication.mark_dispatch()
        return publication.complete(intent, 'b' * 40)

    def reconcile(self, *, role='worker', limit=20):
        config = dataclasses.replace(self.project.config, limits=dataclasses.replace(
            self.project.config.limits, work_items_prompt=limit))
        return self.project.prepare_queues(role, config=config)

    def recorded_publication_supersession(self, key):
        item = self.block(key=key, kind='publication_ci')
        target = self.snapshot(f'{key}-descendant')
        receipt = self.receipt(target)
        self.reconcile()
        opened = self.store.get(item['id'])
        self.assertEqual(opened['status'], 'open')
        return item, target, receipt, opened

    def dispatch_notice(self, *, ack):
        from mizu.runtime import Engine
        notices = []

        def finish(context, prompt, *_):
            queues = json.loads(prompt)['queues']
            [message] = next(q['messages'] for q in queues if q['queue'] == 'worker_resolutions')
            notices.append(message)
            context.handle('finish', {'outcome': 'wait', 'wait_seconds': 60, 'next_step': 'Continue the work', 'summary': 'Reviewed wait evidence',
                                      'state': 'Await more evidence',
                                      'ack_events': [message['ack_token']] if ack else []})

        result = Engine(self.config, driver=ScriptDriver(finish)).run(
            self.project, 'worker', event_trigger=True)
        self.assertEqual(result['status'], 'completed', result)
        [message] = notices
        body = message['body']
        opened = self.store.get(body['item'])
        self.assertEqual((body['holder'], body['rev'], json.loads(body['work_resolution'])),
                         ('worker', opened['rev'], opened['wait_resolution']))
        return message

    def test_reconcile_and_replay_supersession_from_an_exact_receipt_outside_history(self):
        item = self.block(kind='publication_ci')
        snapshots = self.project.snapshots
        with patch.object(snapshots, 'history_index', 8):
            target = self.snapshot('published first')
            for i in range(8):
                self.snapshot(f'unreceipted-{i}')
            self.assertNotIn(target['id'], snapshots._history_ids())
            # Retention uses whole-second recorded_at values before the ID
            # tie-break, so make the older receipt unambiguously older.
            with patch('mizu_development.publication.now',
                       return_value='2000-01-01T00:00:00+00:00'):
                receipt = Publication.record_external(
                    self.project.root, branch='published', published_sha='b' * 40,
                    approval='operator', code_digest=target['code_digest'],
                    snapshot_id=target['id'], snapshots=snapshots,
                    projection=public_source_identity(target['files']))
            self.reconcile()
            opened = self.store.get(item['id'])
            self.assertEqual(opened['status'], 'open')
            evidence = opened['wait_resolution']['evidence']
            self.assertEqual(evidence['snapshot_id'], target['id'])
            self.assertEqual(evidence['publication_id'], receipt['publication_id'])
            later = self.snapshot('later publication')
            with patch('mizu_development.publication.now',
                       return_value='2000-01-01T00:00:01+00:00'):
                newer = Publication.record_external(
                    self.project.root, branch='published', published_sha='c' * 40,
                    approval='operator', code_digest=later['code_digest'],
                    snapshot_id=later['id'], snapshots=snapshots,
                    projection=public_source_identity(later['files']))
            self.assertNotEqual(newer['publication_id'], receipt['publication_id'])
            self.assertEqual(Publication.read_receipt(
                self.project.root, receipt['publication_id']), receipt)
            self.reconcile()  # The durable supersession proof remains replayable.
            self.assertEqual(self.store.get(item['id']), opened)

    def test_line_completion_keeps_supersession_proof_receipt_immutable(self):
        item = self.block(kind='publication_ci')
        with patch('mizu_development.publication.now',
                   return_value='2000-01-01T00:00:00+00:00'):
            self.receipt(self.snapshot('first published tree'))
        with patch('mizu_development.publication.now',
                   return_value='2000-01-01T00:00:01+00:00'):
            second = self.receipt(self.snapshot('newer published tree'))
        self.reconcile()
        opened = self.store.get(item['id'])
        self.assertEqual(opened['status'], 'open')
        self.assertEqual(opened['wait_resolution']['evidence']['publication_id'],
                         second['publication_id'])
        self.assertEqual(opened['wait_resolution']['evidence']['receipt_digest'],
                         digest(canonical(second)))
        receipt_path = Publication._receipt_store_for_id(
            self.project.root, second['publication_id']).path('receipt')
        receipt_bytes = receipt_path.read_bytes()

        report = Publication.complete_lines(
            self.project.root, '/nonexistent',
            contains=lambda older, newer: True, apply=True)
        self.assertTrue(report['applied'])
        self.assertEqual(Publication.read_receipt(
            self.project.root, second['publication_id']), second)
        self.assertEqual(receipt_path.read_bytes(), receipt_bytes)
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), opened)

    def test_missing_supersession_receipt_keeps_history_readable_and_movable(self):
        item, _, receipt, opened = self.recorded_publication_supersession('missing-receipt')
        store = Publication._receipt_store_for_id(self.project.root, receipt['publication_id'])
        store.path('receipt').unlink()
        with self.assertRaises(MissingPublicationReceipt) as caught:
            Publication.read_receipt(self.project.root, receipt['publication_id'])
        self.assertIs(type(caught.exception), MissingPublicationReceipt)
        self.assertEqual(self.store.explain(item['id'], limit=10)['history'][-1], opened)
        claimed = self.store.transition(item['id'], expected_rev=opened['rev'],
                                        status='doing', actor='worker')
        self.assertEqual(claimed['status'], 'doing')

    def test_missing_supersession_intent_keeps_history_readable_and_movable(self):
        item, _, receipt, opened = self.recorded_publication_supersession('missing-intent')
        store = Publication._receipt_store_for_id(self.project.root, receipt['publication_id'])
        store.path('intent').unlink()
        with self.assertRaises(MissingPublicationPrerequisite) as caught:
            Publication.read_receipt(self.project.root, receipt['publication_id'])
        self.assertIn('intent', str(caught.exception))
        self.assertEqual(self.store.explain(item['id'], limit=10)['history'][-1], opened)
        claimed = self.store.transition(item['id'], expected_rev=opened['rev'],
                                        status='doing', actor='worker')
        self.assertEqual(claimed['status'], 'doing')

    def test_missing_supersession_dispatch_keeps_history_readable_and_movable(self):
        item, _, receipt, opened = self.recorded_publication_supersession('missing-dispatch')
        seed = self.store.create(actor='worker', idempotency_key='missing-dispatch-liveness',
                                 title='Observe exact receipt liveness')['record']['work_item']
        ci_waiter = self.store.transition(
            seed['id'], expected_rev=seed['rev'], status='blocked', actor='worker',
            wait={'kind': 'ci', 'publication_id': receipt['publication_id'], 'checks': ['unit']})
        store = Publication._receipt_store_for_id(self.project.root, receipt['publication_id'])
        store.path('dispatch').unlink()
        from mizu_development.waits import liveness
        current_waiter = self.store.get(ci_waiter['id'])
        unresolved = liveness(self.store, current_waiter['wait'], None, item=current_waiter)
        self.assertEqual((unresolved['state'], unresolved['reason']),
                         ('unknown', 'publication_prerequisite_missing'))
        with self.assertRaises(MissingPublicationPrerequisite) as caught:
            Publication.read_receipt(self.project.root, receipt['publication_id'])
        self.assertIn('dispatch', str(caught.exception))
        self.assertEqual(self.store.explain(item['id'], limit=10)['history'][-1], opened)
        claimed = self.store.transition(item['id'], expected_rev=opened['rev'],
                                        status='doing', actor='worker')
        self.assertEqual(claimed['status'], 'doing')
        seed = self.store.create(actor='worker', idempotency_key='missing-dispatch-write',
                                 title='Require a complete receipt')['record']['work_item']
        with self.assertRaises(MissingPublicationPrerequisite):
            self.store.transition(seed['id'], expected_rev=seed['rev'], status='blocked',
                                  actor='worker', wait={'kind': 'ci',
                                  'publication_id': receipt['publication_id'], 'checks': ['unit']})

    def test_missing_intent_does_not_hide_a_mismatched_receipt(self):
        item, _, receipt, _ = self.recorded_publication_supersession('missing-intent-mismatch')
        store = Publication._receipt_store_for_id(self.project.root, receipt['publication_id'])
        store.path('intent').unlink()
        store.path('receipt').write_text(json.dumps({**receipt, 'code_digest': '0' * 64}),
                                         encoding='utf-8')
        with self.assertRaisesRegex(Denied, 'Invalid publication identity'):
            self.store.explain(item['id'], limit=10)

    def test_missing_dispatch_does_not_hide_a_mismatched_receipt(self):
        item, _, receipt, _ = self.recorded_publication_supersession('missing-dispatch-mismatch')
        store = Publication._receipt_store_for_id(self.project.root, receipt['publication_id'])
        store.path('dispatch').unlink()
        store.path('receipt').write_text(json.dumps({**receipt, 'code_digest': '0' * 64}),
                                         encoding='utf-8')
        with self.assertRaisesRegex(Denied, 'Invalid publication receipt'):
            self.store.explain(item['id'], limit=10)

    def test_missing_dispatch_does_not_mask_a_changed_published_sha(self):
        item, _, receipt, _ = self.recorded_publication_supersession('missing-dispatch-sha-change')
        store = Publication._receipt_store_for_id(self.project.root, receipt['publication_id'])
        store.path('dispatch').unlink()
        store.path('receipt').write_text(json.dumps({**receipt, 'published_sha': 'c' * 40}),
                                         encoding='utf-8')
        with self.assertRaisesRegex(Denied, 'Wait resolution publication mismatch'):
            self.store.explain(item['id'], limit=10)

    def test_missing_intent_does_not_mask_a_changed_snapshot_binding(self):
        item, _, receipt, _ = self.recorded_publication_supersession('missing-intent-snapshot-change')
        store = Publication._receipt_store_for_id(self.project.root, receipt['publication_id'])
        store.path('intent').unlink()
        store.path('receipt').write_text(json.dumps({**receipt, 'snapshot_id': 'f' * 64}),
                                         encoding='utf-8')
        with self.assertRaisesRegex(Denied, 'Wait resolution publication mismatch'):
            self.store.explain(item['id'], limit=10)

    def test_missing_dispatch_never_resolves_a_new_publication_wait(self):
        item = self.block(key='incomplete-dispatch-wait', kind='publication_ci')
        target = self.snapshot('incomplete-dispatch-descendant')
        receipt = self.receipt(target)
        store = Publication._receipt_store_for_id(self.project.root, receipt['publication_id'])
        store.path('dispatch').unlink()
        self.reconcile()
        current = self.store.get(item['id'])
        self.assertEqual(current, item)
        self.assertNotIn('wait_resolution', current)

    def test_malformed_dispatch_is_not_tolerated_as_a_missing_prerequisite(self):
        item, _, receipt, _ = self.recorded_publication_supersession('malformed-dispatch')
        store = Publication._receipt_store_for_id(self.project.root, receipt['publication_id'])
        store.path('dispatch').write_text('{}', encoding='utf-8')
        with self.assertRaisesRegex(Denied, 'Invalid publication dispatch marker'):
            self.store.explain(item['id'], limit=10)

    def test_missing_receipt_does_not_hide_corrupt_dispatch(self):
        item, _, receipt, _ = self.recorded_publication_supersession('missing-receipt-corrupt-dispatch')
        store = Publication._receipt_store_for_id(self.project.root, receipt['publication_id'])
        store.path('receipt').unlink()
        store.path('dispatch').write_text('{}', encoding='utf-8')
        with self.assertRaisesRegex(Denied, 'Invalid publication dispatch marker'):
            self.store.explain(item['id'], limit=10)

    def test_reconcile_requires_a_positive_page_limit(self):
        with self.assertRaises(Denied):
            self.reconcile(limit=0)

    def test_default_and_manual_policy_and_refresh_validation(self):
        item = self.block()
        self.snapshot()
        path = self.project.root / 'project.toml'
        original = path.read_text()
        path.write_text(original + 'work_item_wait_resolution = "manual"\n')
        self.project.refresh_settings()
        self.assertIsNone(self.reconcile())
        with self.assertRaisesRegex(Denied, 'not subscribed'):
            resolutions.resolve_locked(self.store, item['id'], item['rev'], 'worker',
                                       lambda: resolutions.EVALUATORS)
        self.assertEqual(self.store.get(item['id']), item)
        path.write_text(original)
        self.project.refresh_settings()
        self.reconcile()
        self.assertEqual(self.store.get(item['id'])['status'], 'open')

    def test_holder_policy_validation_and_failed_refresh(self):
        path = self.project.root / 'project.toml'
        original = path.read_text()
        for bad in ('unknown', True, {}, 0, ['worker', 'worker'], ['unknown'], ['worker', 0], ['']):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                check_project_settings(self.project.config.deployment, {'roles': ['worker'], 'work_item_wait_resolution': bad})
        path.write_text(original + 'work_item_wait_resolution = ["unknown"]\n')
        with self.assertRaises(ConfigError):
            self.project.refresh_settings()
        self.assertEqual(self.project.settings, {})
        self.assertEqual(self.project._queue_preparers, {})

    def test_only_automatic_writable_projects_scan_routes(self):
        path = self.project.root / 'project.toml'
        with patch('mizu_development.notices.resolution_queues') as routes:
            ProjectSettings(self.config, 'sample')
            Project(self.config, 'sample', read_only=True)
            path.write_text(path.read_text() + 'work_item_wait_resolution = []\n')
            self.project.refresh_settings()
            self.assertEqual(self.project._queue_preparers, {})
            routes.assert_not_called()

    def test_mixed_holder_subscriptions(self):
        config = self.file.read_text()
        # Clone only the holder route and its consumer; the observer ready-set
        # subscription is shared and must not be duplicated.
        route_end = config.index('[queues.resolution_acks]')
        route = config[config.index('[queues.worker_resolutions]'):route_end]
        writer = config[config.index('[roles.worker]'):config.index('[roles.searcher]')]
        self.file.write_text(config + '\n' + route.replace('worker', 'builder')
                             + writer.replace('[roles.worker]', '[roles.builder]'))
        path = self.project.root / 'project.toml'
        original = path.read_text().replace('"reviewer"', '"builder"')
        path.write_text(original + 'work_item_wait_resolution = ["worker"]\n')
        self.project = Project(load(self.file), 'sample')
        self.store = self.project.work_items
        first = self.block('first')
        second = self.block('second', actor='builder')
        self.snapshot()
        self.assertIsNone(self.reconcile(role='builder'))
        self.assertEqual(self.reconcile(), 1)
        self.assertEqual(self.store.get(first['id'])['status'], 'open')
        self.assertEqual(self.store.get(second['id']), second)
        with self.assertRaisesRegex(Denied, 'not subscribed'):
            resolutions.resolve_locked(self.store, second['id'], second['rev'], 'builder',
                                       lambda: resolutions.EVALUATORS)
        path.write_text(original + 'work_item_wait_resolution = ["worker", "builder"]\n')
        self.project.refresh_settings()
        self.assertEqual(self.reconcile(role='builder'), 1)
        self.assertEqual(self.store.get(second['id'])['status'], 'open')

    def test_published_content_subscription_reload(self):
        path = self.project.root / 'project.toml'
        policy = ('roles = ["worker"]\n[published_content_change]\n'
                  'reopen = false\nsole_writer_actionable = false\n')
        path.write_text(policy + 'register = true\n')
        self.project.refresh_settings()
        item = self.block()
        self.assertEqual(open_pages.page_ready(self.store, role_name='worker', writer_roles={'worker'})['total'], 0)
        self.snapshot()
        self.assertEqual(open_pages.page_ready(self.store, role_name='worker')['total'], 1)
        with patch.object(self.store, '_decode', wraps=self.store._decode) as decode:
            self.assertEqual(self.reconcile(), 0)
            override = {'published_content_change': {'reopen': True}}
            with patch.object(self.store, 'wait_settings', return_value=override):
                self.assertEqual(self.reconcile(), 0)
            decode.assert_not_called()
        with self.assertRaisesRegex(Denied, 'not subscribed'):
            resolutions.resolve_locked(self.store, item['id'], item['rev'], 'worker',
                                       lambda: resolutions.EVALUATORS)
        path.write_text(policy + 'register = false\n')
        self.project.refresh_settings()
        with self.assertRaisesRegex(Denied, 'not subscribed'):
            self.block('disabled')
        resumed = self.store.transition(item['id'], expected_rev=item['rev'], status='doing',
                                        actor='worker', reason='Resume')
        self.assertIsNone(resumed['wait'])

    def test_same_content_publication_resolves_only_opted_in_identity(self):
        path = self.project.root / 'project.toml'
        original = path.read_text()
        with patch.object(self.store.snapshots, 'get', side_effect=AssertionError('early capture')):
            with self.assertRaisesRegex(Denied, 'not subscribed'):
                self.block('identity', 'snapshot_identity')
        path.write_text(original + '\n[published_snapshot_identity_change]\n'
                        'register = true\nreopen = true\nsole_writer_actionable = true\n')
        self.project.refresh_settings()
        before = self.snapshot()
        identity = self.block('identity', 'snapshot_identity')
        self.assertEqual(identity['wait'], {'kind': 'snapshot_identity', 'snapshot_id': before['id']})
        ready, = open_pages.page_ready(self.store, role_name='worker', writer_roles={'worker'})['items']
        self.assertEqual(ready['wait_liveness']['self_resolvable'], 'sole_writer_snapshot_identity')
        content = self.block()
        after = self.snapshot()
        self.assertNotEqual(before['id'], after['id'])
        self.assertEqual(before['code_digest'], after['code_digest'])
        ready, = open_pages.page_ready(self.store, role_name='worker', writer_roles=set())['items']
        self.assertEqual(ready['id'], identity['id'])
        self.assertEqual(self.reconcile(), 1)
        self.assertEqual(self.store.get(content['id']), content)
        opened = self.store.get(identity['id'])
        self.assertEqual(opened['wait_resolution']['evidence'],
                         {'snapshot_id': after['id'], 'code_digest': before['code_digest']})
        path.write_text(original)
        self.snapshot('later')
        fresh = Project(self.config, 'sample')
        self.assertEqual(fresh.work_items.explain(identity['id'])['history'][-1], opened)
        self.assertTrue(queue_facts.due(fresh, 'worker'))
        from mizu_development.publication_retention import work_snapshot_roots
        self.assertIn(after['id'], work_snapshot_roots(fresh)[0])

    def test_blocked_request_preserves_distinct_holder_and_rejects_collisions(self):
        item = self.store.create(actor='worker', idempotency_key='held', title='Held')['record']['work_item']
        key = item['id']
        self.store.transition(key, expected_rev=1, status='doing', actor='worker')
        blocked = self.store.transition(key, expected_rev=2, status='blocked', actor='reviewer',
                                        reason='Pending', wait={'kind': 'code_change'})
        raw = json.loads(history_message(self.project, key, 3)['body']['record'])
        request = raw['wait_request']
        self.assertEqual((request['from'], request['holder'], request['actor']), ('doing', 'worker', 'reviewer'))
        inferred = {'transition', 'status', 'delivery_schema', 'snapshot_id', 'verification',
                    'verification_scope', 'delivered_tree'}
        self.assertEqual(raw, {'wait_request': {'from': 'doing', **{
            k: v for k, v in blocked.items() if k not in inferred}}})
        self.assertEqual(history_record(self.project, key, 3), blocked)
        oversized = 'x' * (PREVIEW_BYTES - len(canonical(blocked)) + len(request['reason']) + 1)
        for change in ({'status': 'blocked'}, {'transition': {}}, {'wait_resolution': {}},
                       {'rev': True}, {'wait': None}, {'holder': None}, {'reason': oversized}):
            broken = {'wait_request': {**request, **change}}
            self.assertLess(len(canonical(broken)), PREVIEW_BYTES)
            corrupt_history_record(self.project, key, 3, record=broken)
            with self.subTest(fields=list(change)), self.assertRaises(Denied):
                history_record(self.project, key, 3)
        corrupt_history_record(self.project, key, 3, record={**raw, **blocked})
        with self.assertRaises(Denied):
            self.store.get(key)

    def test_due_code_change_records_exact_proof_and_preserves_history_scope_and_holder(self):
        item = self.block()
        original = canonical(item)
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), item)
        snapshot = self.snapshot()
        self.reconcile()
        opened = self.store.get(item['id'])
        from mizu_development.work_history import history_id
        message = history_message(self.project, item['id'], opened['rev'])
        self.assertEqual(message['refs'], [history_id(item['id'], item['rev'])])
        proof = opened['wait_resolution']
        self.assertEqual(json.loads(message['body']['record']), {'wait_result': {
            'request_digest': digest(original), 'resolved_at': opened['updated_at'],
            'kind': 'due', 'evidence': proof['evidence']}})
        from mizu_development import work_history as work_items
        with patch.object(lifecycle, 'now', side_effect=AssertionError('replay consulted clock')), \
                patch.object(work_items, '_record', wraps=work_items._record) as read:
            self.assertEqual(history_record(self.project, item['id'], opened['rev']), opened)
            self.assertEqual([call.args[-1] for call in read.call_args_list], [3, 2])
        forget_ledger(self.project.root)
        self.assertEqual(Project(self.config, 'sample').work_items.get(item['id']), opened)
        self.assertEqual((opened['status'], opened['holder'], opened['scope']),
                         ('open', 'worker', item['scope']))
        self.assertEqual(proof, {'wait_rev': item['rev'], 'wait_digest': digest(canonical(item['wait'])),
            'kind': 'due', 'resolved_at': opened['updated_at'],
            'evidence': {'snapshot_id': snapshot['id'], 'code_digest': snapshot['code_digest']}})
        self.assertIsNone(opened['wait'])
        self.assertEqual(canonical(history_record(self.project, item['id'], 2)), original)
        self.assertEqual(self.store.explain(item['id'])['history'][-1], opened)
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), opened)
        self.assertEqual(self.store.page_open()['items'][0]['wait_resolution'], proof)
        # Replay uses the original binding even with an explicit opt-out and after a revert.
        self.revert()
        (self.project.root / 'project.toml').write_text(
            'roles = ["worker"]\n[published_content_change]\n'
            'register = false\nreopen = false\nsole_writer_actionable = false\n')
        forget_ledger(self.project.root)
        fresh = Project(self.config, 'sample').work_items
        self.assertEqual(fresh.get(item['id']), opened)
        self.assertEqual(fresh.explain(item['id'])['history'][-1], opened)
        with self.assertRaisesRegex(Denied, 'not subscribed'):
            fresh.transition(item['id'], expected_rev=opened['rev'], status='blocked',
                             actor='worker', wait={'kind': 'code_change'})

    def revert(self):
        (self.project.workspace / 'change.txt').unlink()
        snapshots = self.project.snapshots
        reverted = snapshots.create(snapshots.capture_files(self.project.workspace), goal='Goal',
                                    state='State', run=None, outcome='wait', summary='Revert')
        snapshots.publish(reverted)
        self.assertEqual(reverted['code_digest'], self.baseline['code_digest'])

    def test_locked_recheck_rejects_change_reverted_after_discovery(self):
        item = self.block()
        self.snapshot()
        locked = resolutions.resolve_locked

        def race(store, item_id, expected_rev, actor, selection):
            self.revert()
            return locked(store, item_id, expected_rev, actor, selection)

        with patch.object(resolutions, 'resolve_locked', side_effect=race):
            self.assertEqual(self.reconcile(), 1)
        self.assertEqual(self.store.get(item['id']), item)

    def test_read_projections_and_tool_reads_do_not_resolve(self):
        item = self.block()
        self.snapshot()
        before = {rev: history_message_path(self.project, item['id'], rev).read_bytes()
                  for rev in range(1, item['rev'] + 1)}
        open_pages.page_ready(self.store, role_name='worker')
        self.store.page_open()
        open_pages.page(self.store, cursor=None, limit=25)
        prompt_for(self.context())
        self.store.explain(item['id'])
        self.context().handle('work_items_read', {'id': item['id']})
        after = {rev: history_message_path(self.project, item['id'], rev).read_bytes()
                 for rev in range(1, item['rev'] + 1)}
        self.assertEqual(before, after)
        self.assertEqual(self.store.get(item['id']), item)

    def test_plan_rechecks_local_waits_without_ci_probes(self):
        blocked = self.block()
        other = self.block('other', actor='reviewer')
        doing = self.block('doing')
        self.store.transition(doing['id'], expected_rev=doing['rev'], actor='worker',
                              status='doing', wait={'kind': 'code_change'})
        publication = self.block('publication', kind='publication_ci')
        receipt = self.receipt(self.baseline)
        ci = self.store.create(actor='worker', idempotency_key='ci', title='CI')['record']['work_item']
        self.store.transition(ci['id'], expected_rev=ci['rev'], actor='worker', status='blocked',
                              wait={'kind': 'ci', 'publication_id': receipt['publication_id'], 'checks': ['unit']})
        ctx = self.context()
        generation = work_review.frozen_generation(ctx)

        def record(item):
            return work_order.write_plan(self.project, actor='worker', run=ctx.run_dir.name,
                items=[item['id']], rationale='next', expected_rev=0,
                expected_generation=generation, opening_generation=generation)

        with patch.object(self.store, '_ci_unreachable_hints') as probes:
            with self.assertRaisesRegex(Denied, 'not actionable'):
                record(blocked)  # Pending, even though the sole writer can resolve it.
            self.snapshot()
            for item in (doing, other, publication, ci):
                with self.subTest(item=item['id']), self.assertRaisesRegex(Denied, 'not actionable'):
                    record(item)
            self.assertEqual(record(blocked)['items'], [blocked['id']])
            probes.assert_not_called()

    def test_scheduler_reconciles_before_projections_once_and_requires_existing_grants(self):
        from mizu.runtime import Engine
        item = self.block()
        self.snapshot()
        context = self.context()
        with patch.object(resolutions, 'resolve_locked', wraps=resolutions.resolve_locked) as locked:
            Engine(self.config)._dispatch_state(
                self.project, 'worker', context.role, event_trigger=False)
            opening = json.loads(prompt_for(context))
            prompt_for(context)
        self.assertTrue(queue_facts.due(self.project, 'worker'))
        self.assertEqual(locked.call_count, 1)
        self.assertEqual(opening['open_work_items']['items'][0]['status'], 'open')
        self.assertEqual(opening['ready_work']['items'][0]['id'], item['id'])
        self.assertTrue(work_review.plan_eligible(self.store, 'worker', item['id'], None))
        self.assertFalse(work_review.plan_eligible(self.store, 'reviewer', item['id'], None))
        second = self.block('second')
        self.snapshot('next')
        context = self.context()
        context.role = dataclasses.replace(context.role, capabilities=tuple(
            c for c in context.role.capabilities if c != 'work_items_transition'))
        Engine(self.config)._dispatch_state(self.project, 'worker', context.role, event_trigger=False)
        self.assertEqual(self.store.get(second['id'])['status'], 'blocked')

    def parked(self, signature, *, outcome='done'):
        from mizu_development.finish import progress_record
        current = self.project.snapshots.get()
        progress = progress_record(current, "worker", self.config.limits.progress_signals, {},
                                   ready_work=True, ready_work_signature=signature,
                                   ready_inventory={"status": "unknown"})
        snapshot = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=self.project.goal, state="Now: Parked", run=None, outcome=outcome,
            summary="Inputs already delivered", progress=progress,
            wake_generation=self.project.control()["wake_generation"], parent=current['id'])
        self.project.snapshots.publish(snapshot)
        return self.project.snapshots.get()

    def test_actual_daemon_gate_reconciles_hidden_wait_before_ready_observation(self):
        from mizu.runtime import should_run
        filler = self.store.create(actor='worker', idempotency_key='first', title='Earlier item')[
            'record']['work_item']
        item = self.block(kind='publication_ci')
        self.receipt(self.snapshot())
        page = open_pages.page_ready(self.store, role_name='worker', limit=1)
        self.assertEqual(page['total'], 1)
        self.assertEqual(page['items'][0]['id'], filler['id'])
        parked = self.parked(page['signature'])
        self.assertTrue(should_run(self.project, parked, role_name='worker'))
        self.assertEqual(self.store.get(item['id'])['status'], 'open')
        page = open_pages.page_ready(self.store, role_name='worker', limit=1)
        self.assertEqual(page['items'][0]['id'], filler['id'])
        self.assertEqual(page['total'], 2)
        self.assertTrue(queue_facts.due(self.project, 'worker'))

    def test_idle_admission_never_decodes_unrelated_items(self):
        from mizu.runtime import should_run
        self.store.create(actor='worker', idempotency_key='unrelated-open',
                          title='Unrelated open work')
        self.block('other-holder', actor='reviewer')
        parked = self.parked(open_pages.page_ready(self.store, role_name='worker')['signature'],
                             outcome='wait')
        with patch.object(self.store, '_decode', wraps=self.store._decode) as decode:
            self.assertFalse(should_run(self.project, parked, role_name='worker'))
            decode.assert_not_called()

    def test_daemon_unproven_wait_and_reconciliation_failure_preserve_other_wakes(self):
        from mizu.runtime import should_run
        item = self.block(kind='publication_ci')
        parked = self.parked(open_pages.page_ready(self.store, role_name='worker')['signature'],
                             outcome='wait')
        self.assertFalse(should_run(self.project, parked, role_name='worker'))
        self.assertEqual(self.store.get(item['id']), item)
        self.store.create(actor='worker', idempotency_key='unrelated', title='Unrelated work')
        with patch.object(self.store, 'current_items', side_effect=Denied('Unavailable proof')):
            self.assertFalse(should_run(self.project, parked, role_name='worker'))
            # Terminal work items no longer wake roles; an authorized wake now
            # arrives through a generic queue the role is woken by.
            self.project.kernel_queues.append("notices", {"body": "operator fact wakes worker"},
                                              actor="host")
            self.assertTrue(should_run(self.project, parked, role_name='worker'))
        self.assertEqual(self.store.get(item['id']), item)

    def test_missing_holder_route_skips_reconciliation_without_scanning(self):
        item = self.block()
        self.snapshot()
        saved = (self.config, self.project, self.store)
        try:
            queues = dict(self.config.queues)
            del queues['worker_resolutions']
            self.config = dataclasses.replace(self.config, queues=queues)
            self.project = Project(self.config, 'sample')
            self.store = self.project.work_items
            with patch.object(self.store, 'current_items') as scan:
                self.assertIsNone(self.reconcile())
                scan.assert_not_called()
        finally:
            self.config, self.project, self.store = saved
        self.assertEqual(self.store.get(item['id']), item)

    def test_preparation_requires_project_and_effective_holder_grants(self):
        original = self.config.roles['worker']
        changes = [dict(event_wakes=()), dict(context_exclude=('queues',))]
        for missing in ('work_order', 'work_items_transition', 'queues'):
            changes.append(dict(capabilities=tuple(c for c in original.capabilities if c != missing)))
        with patch.object(self.store, 'current_items', return_value=[]) as scan:
            for change in changes:
                restricted = dataclasses.replace(original, **change)
                effective = dataclasses.replace(self.config, roles={'worker': restricted})
                self.project.prepare_queues('worker', effective)
                self.project.prepare_queues('worker', self.config, role=restricted)
                with patch.dict(self.config.roles, worker=restricted):
                    granted = dataclasses.replace(self.config, roles={'worker': original})
                    self.project.prepare_queues('worker', granted, role=original)
                scan.assert_not_called()
            self.project.prepare_queues('worker', self.config, role=original)
            scan.assert_called_once()

    def test_restart_completes_interrupted_development_notice(self):
        from mizu_development import work_notices
        item = self.block()
        self.snapshot()
        with patch.object(self.store, 'current_items') as scan:
            with patch.object(self.store, 'wait_settings',
                              return_value={'work_item_wait_resolution': 'manual'}):
                self.assertIsNone(self.reconcile())
            self.assertIsNone(self.reconcile(role='reviewer'))
            scan.assert_not_called()
        with patch.object(work_notices, '_publish', side_effect=Denied('interrupted')):
            self.assertEqual(self.reconcile(), 1)
        self.assertFalse(queue_facts.due(self.project, 'worker'))
        restarted = Project(self.config, 'sample')
        self.assertTrue(queue_facts.due(restarted, 'worker'))
        self.assertEqual(restarted.work_items.get(item['id'])['status'], 'open')

    def test_daemon_reconciliation_requires_work_and_queue_grants(self):
        from mizu.runtime import should_run
        item = self.block(kind='publication_ci')
        self.receipt(self.snapshot())
        parked = self.parked(open_pages.page_ready(self.store, role_name='worker')['signature'])
        original = self.config.roles['worker']
        for missing in ('work_order', 'work_items_transition', 'queues'):
            self.config.roles['worker'] = dataclasses.replace(original, capabilities=tuple(
                cap for cap in original.capabilities if cap != missing))
            self.assertIsNone(self.reconcile())
            self.assertFalse(should_run(self.project, parked, role_name='worker'))
            self.assertEqual(self.store.get(item['id']), item)
        self.config.roles['worker'] = dataclasses.replace(
            original, workspace='read', capabilities=('work_order', 'work_items_transition', 'queues'))
        project = Project(self.config, 'sample')
        from mizu.runtime import Engine
        Engine(self.config)._dispatch_state(project, 'worker', self.config.roles['worker'], event_trigger=False)
        reopened = project.work_items.get(item['id'])
        self.assertEqual((reopened['status'], reopened['holder']), ('open', 'worker'))
        self.assertTrue(queue_facts.due(project, 'worker'))

    def test_bounded_notices_resume_after_omission_without_losing_overflow(self):
        self.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, queue_opening_messages=1))
        self.project = Project(self.config, 'sample')
        self.store = self.project.work_items
        pending = {self.block(str(n))['id'] for n in range(3)}
        self.snapshot()
        first = self.dispatch_notice(ack=False)
        self.assertFalse(queue_facts.due(self.project, 'reviewer'))
        self.assertEqual(self.project.kernel_queues.read('resolution_acks', 'host', cursor=0)['messages'], [])
        self.project = Project(self.config, 'sample')
        self.store = self.project.work_items
        tokens = set()
        for _ in range(3):
            self.assertTrue(queue_facts.due(self.project, 'worker'))
            message = self.dispatch_notice(ack=True)
            pending.remove(message['body']['item'])
            tokens.add(message['ack_token'])
        self.assertFalse(pending)
        self.assertIn(first['ack_token'], tokens)
        receipts = self.project.kernel_queues.read('resolution_acks', 'host', cursor=0)['messages']
        self.assertCountEqual([row['body']['ack_token'] for row in receipts], tokens)
        self.assertFalse(queue_facts.due(self.project, 'worker'))

        # A fresh wait on the same head needs a distinct acknowledgement.
        item = self.store.get(first['body']['item'])
        self.store.transition(item['id'], expected_rev=item['rev'], status='blocked',
                              actor='worker', wait={'kind': 'code_change'})
        self.snapshot('new wait due')
        replacement = self.dispatch_notice(ack=False)
        self.assertEqual(replacement['body']['item'], item['id'])
        self.assertNotIn(replacement['ack_token'], tokens)
        current = self.store.get(item['id'])
        self.store.transition(item['id'], expected_rev=current['rev'], status='dropped',
                              actor='worker', reason='Retire resolved work')
        self.assertFalse(queue_facts.due(self.project, 'worker'))

    def test_held_open_visibility_authorization_and_ordinary_release(self):
        item = self.block()
        self.snapshot()
        self.reconcile()
        opened = self.store.get(item['id'])
        self.assertEqual(open_pages.page_ready(self.store, role_name='reviewer')['total'], 0)
        self.assertEqual(open_pages.page_ready(self.store, role_name='worker')['items'][0]['holder'], 'worker')
        for status in ('open', 'doing', 'blocked', 'dropped'):
            with self.subTest(status=status), self.assertRaises(Denied):
                self.store.transition(item['id'], expected_rev=opened['rev'], status=status,
                    actor='reviewer', reason='Cannot take held work', wait={'kind': 'code_change'} if status == 'blocked' else None)
        doing = self.store.transition(item['id'], expected_rev=opened['rev'], status='doing', actor='worker')
        self.assertNotIn('wait_resolution', doing)
        released = self.store.transition(item['id'], expected_rev=doing['rev'], status='open', actor='worker')
        self.assertIsNone(released['holder'])
        self.assertEqual(open_pages.page_ready(self.store, role_name='reviewer')['total'], 1)

    def test_holder_can_explicitly_release_held_open_without_a_scope_change(self):
        item = self.block()
        self.snapshot()
        self.reconcile()
        opened = self.store.get(item['id'])
        released = self.store.transition(item['id'], expected_rev=opened['rev'], status='open',
                                         actor='worker', reason='Release ownership')
        self.assertIsNone(released['holder'])
        self.assertNotIn('wait_resolution', released)
        self.assertEqual(released['scope'], item['scope'])
        self.assertEqual(open_pages.page_ready(self.store, role_name='reviewer')['total'], 1)

    def test_reconciliation_bound_and_current_role_only(self):
        items = [self.block(str(n)) for n in range(3)]
        other = self.block('other', actor='reviewer')
        self.snapshot()
        with patch.object(resolutions, 'resolve_locked', wraps=resolutions.resolve_locked) as locked:
            self.reconcile(limit=1)
        self.assertEqual(locked.call_count, 1)
        self.assertEqual(sum(self.store.get(i['id'])['status'] == 'open' for i in items), 1)
        self.assertEqual(self.store.get(other['id']), other)

    def test_multiple_pending_code_change_waits_share_one_published_observation(self):
        snapshots = self.project.snapshots

        with patch.object(snapshots, 'get', wraps=snapshots.get) as current:
            self.reconcile()
            current.assert_not_called()
        pending = [self.block(f'pending-{n}') for n in range(3)]
        for failure in (None, Denied('Unavailable')):
            with patch.object(snapshots, 'get', wraps=snapshots.get, side_effect=failure) as current:
                self.reconcile()
                current.assert_called_once_with()
                current.reset_mock()
                open_pages.page_ready(self.store, role_name='worker')
                current.assert_called_once_with()
        changed = self.snapshot('changed')
        self.reconcile()
        for row in pending:
            opened = self.store.get(row['id'])
            self.assertEqual(opened['wait_resolution']['evidence']['snapshot_id'], changed['id'])

    def assert_pending_prefix_does_not_starve(self, kind):
        item = self.block('resolvable', kind=kind)
        newer = self.snapshot()
        self.receipt(newer)
        self.baseline = newer
        pending = [self.block(f'pending-{n}', kind=(
            'code_change' if n % 2 else 'publication_ci')) for n in range(4)]
        pending_ids = {row['id'] for row in pending}
        # Supersession is not a terminal CI result and is absent from ready pages.
        if kind == 'publication_ci':
            self.assertNotIn(item['id'], {row['id'] for row in open_pages.page_ready(self.store)['items']})
        real_candidates = self.store.__class__.current_items

        def pending_first(**filters):
            rows = real_candidates(self.store, **filters)
            rows.sort(key=lambda entry: entry['id'] not in pending_ids)
            return rows

        with patch.object(self.store, 'current_items', side_effect=pending_first), \
                patch.object(resolutions, 'resolve_locked', wraps=resolutions.resolve_locked) as locked:
            self.reconcile(limit=2)
            page = self.store.page_open(limit=2)
        self.assertEqual(locked.call_count, 1)
        self.assertEqual(self.store.get(item['id'])['status'], 'open')
        self.assertEqual(len(page['items']), 2)
        for row in pending:
            self.assertEqual(self.store.get(row['id']), row)

    def test_pending_waiters_share_one_listing_per_candidate_digest_per_scan(self):
        items = [self.block(f'pending-{n}', kind='publication_ci') for n in range(5)]
        descendants = [self.snapshot(f'descendant-{n}') for n in range(6)]
        expected = {(items[0]['wait']['branch'], row['code_digest']) for row in descendants}
        # More pending waiters than the page limit: all are scanned, none resolve.
        # A second reconciliation must start with an empty advisory cache.
        for _ in range(2):
            with patch.object(Publication, 'receipt_for_key',
                              wraps=Publication.receipt_for_key) as lookups:
                self.reconcile(limit=2)
            self.assertEqual(lookups.call_count, len(expected))
            self.assertEqual({(call.args[1], call.args[2])
                              for call in lookups.call_args_list}, expected)
            for item in items:
                self.assertEqual(self.store.get(item['id']), item)

    def test_observation_reuses_only_two_ancestry_checkers_for_multiple_candidates(self):
        item = self.block(kind='publication_ci')
        descendants = [self.snapshot(f'descendant-{n}') for n in range(4)]
        snapshots = self.project.snapshots
        # No receipts: every candidate goes through discovery, delivery and
        # receipt resolution. A new observation must build fresh checkers.
        for _ in range(2):
            with patch.object(snapshots, '_descendant_distance_from',
                              wraps=snapshots._descendant_distance_from) as checkers, \
                    patch.object(snapshots, 'get', wraps=snapshots.get) as manifests, \
                    patch.object(Publication, 'receipt_for_key',
                                 wraps=Publication.receipt_for_key) as lookups:
                self.assertIsNone(resolutions.observe(self.store, item))
            self.assertEqual(checkers.call_args_list, [
                unittest.mock.call(item['wait']['snapshot_id']),
                unittest.mock.call(item['delivery']['snapshot_id'])])
            self.assertEqual([call.args[2] for call in lookups.call_args_list],
                             [row['code_digest'] for row in reversed(descendants)])
            # Even cached ancestry never substitutes for candidate manifests.
            for row in descendants:
                self.assertGreaterEqual(manifests.call_args_list.count(
                    unittest.mock.call(row['id'])), 2)

    def test_advisory_cache_is_exact_bounded_and_does_not_cache_exceptions(self):
        from mizu_development.ci_waits import _resolved
        item = self.block(kind='publication_ci')
        newer = self.snapshot()
        observed = {'snapshot_id': newer['id'], 'code_digest': newer['code_digest']}
        cache = {}
        with patch.object(Publication, 'receipt_for_key', side_effect=Denied('Uncertain evidence')):
            with self.assertRaises(Denied):
                _resolved(self.store, item['wait'], observed, receipt_cache=cache)
        self.assertEqual(cache, {})
        with patch.object(self.store.snapshots, 'history_index', 1), \
                patch.object(Publication, 'receipt_for_key',
                             wraps=Publication.receipt_for_key) as lookups:
            for _ in range(2):
                self.assertIsNone(_resolved(self.store, item['wait'], observed, receipt_cache=cache))
            self.assertEqual(lookups.call_count, 1)
            self.assertEqual(cache, {(item['wait']['branch'], newer['code_digest']): None})
            # Neither a different pinned branch nor a different digest can hit
            # that entry, and a full cache does not grow or authorize anything.
            self.assertIsNone(_resolved(self.store, {**item['wait'], 'branch': 'other'},
                                        observed, receipt_cache=cache))
            self.assertIsNone(_resolved(self.store, item['wait'], receipt_cache=cache))
            self.assertEqual(lookups.call_count, 3)
            self.assertEqual(len(cache), 1)

    def test_locked_transition_rejects_new_ambiguity_after_advisory_cache_fill(self):
        item = self.block(kind='publication_ci')
        newer = self.snapshot()
        self.receipt(newer)
        locked = resolutions.resolve_locked

        def race(store, item_id, expected_rev, actor, selection):
            self.receipt(newer, source='e' * 40)
            return locked(store, item_id, expected_rev, actor, selection)

        with patch.object(resolutions, 'resolve_locked', side_effect=race), \
                patch.object(Publication, 'receipt_for_key',
                             wraps=Publication.receipt_for_key) as lookups:
            self.reconcile()
        # Advisory discovery, the unlocked CI hint and the locked transition
        # each consult the exact receipt; no stale advisory cache authorizes it.
        self.assertEqual([call.args[2] for call in lookups.call_args_list],
                         [newer['code_digest'], item['wait']['code_digest'], newer['code_digest']])
        self.assertEqual(self.store.get(item['id']), item)

    def test_supersession_lists_only_newest_receipt_per_observation(self):
        item = self.block(kind='publication_ci')
        for n in range(6):
            newest = self.snapshot(f'descendant-{n}')
        receipt = self.receipt(newest)
        with patch.object(Publication, 'receipt_for_key',
                          wraps=Publication.receipt_for_key) as lookups:
            self.reconcile()
        # Advisory discovery, the unlocked CI hint and the locked transition
        # each need one exact lookup, not one for every older unpublished
        # descendant. The hint resolves the wait's own pinned publication;
        # both others observe the superseding head.
        self.assertEqual([call.args[2] for call in lookups.call_args_list],
                         [newest['code_digest'], item['wait']['code_digest'], newest['code_digest']])
        for call in lookups.call_args_list:
            self.assertEqual(call.args[1], item['wait']['branch'])
        opened = self.store.get(item['id'])
        self.assertEqual(opened['status'], 'open')
        self.assertEqual(opened['wait_resolution']['evidence'], {
            'snapshot_id': newest['id'], 'code_digest': newest['code_digest'],
            'publication_id': receipt['publication_id'],
            'receipt_digest': digest(canonical(receipt))})

    def test_pending_prefix_does_not_starve_due_wait(self):
        self.assert_pending_prefix_does_not_starve('code_change')

    def test_pending_prefix_does_not_starve_superseded_wait(self):
        self.assert_pending_prefix_does_not_starve('publication_ci')

    @unittest.skipIf(IS_WINDOWS, 'Projection reuse is disabled on Windows')
    def test_missing_finish_probe_does_not_rotate_for_another_roles_held_open_work(self):
        from mizu.runtime import session_prompt
        item = self.block()
        self.snapshot()
        self.reconcile()
        self.assertEqual(self.store.get(item['id'])['status'], 'open')
        context = self.context('reviewer')
        context.role = dataclasses.replace(self.config.roles['worker'], name='reviewer')
        write_json(self.project.root / 'health/reviewer.json', {'consecutive_missing_finish': 2})
        run_dir = context.run_dir
        self.assertIsNone(session_prompt(context, context.role, run_dir)[3])
        opened = self.store.get(item['id'])
        self.store.transition(item['id'], expected_rev=opened['rev'], status='open', actor='worker')
        rotation = session_prompt(context, context.role, run_dir)[3]
        self.assertIn('missing-finish', rotation['reason'])

    @unittest.skipIf(IS_WINDOWS, 'Projection reuse is disabled on Windows')
    @unittest.skipIf(IS_WINDOWS, 'Sidecar reuse is disabled on Windows')
    @unittest.skipIf(IS_WINDOWS, 'Projection reuse is disabled on Windows')
    def test_unavailable_or_incomplete_snapshot_cannot_resolve_wait(self):
        item = self.block()
        for failure in (Denied('Unavailable'), {'code_digest': 'e' * 64}):
            with patch.object(self.project.snapshots, 'get', side_effect=[failure, failure]):
                self.assertEqual(self.reconcile(), 0)
                live = open_pages.blocked_liveness(self.store)['items'][0]
                self.assertEqual((live['state'], live['reason']), ('unknown', 'snapshot_unavailable'))
        self.assertEqual(self.store.get(item['id']), item)
        snapshot = self.snapshot()
        path = self.project.root / 'snapshots' / (snapshot['id'] + '.json')
        record = read_json(path)
        write_json(path, {**record, 'code_digest': 'e' * 64})
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), item)

    def test_stale_cas_cannot_append_resolution(self):
        item = self.block()
        self.snapshot()
        locked = resolutions.resolve_locked
        def race(store, item_id, expected_rev, actor, selection):
            store.transition(item_id, expected_rev=item['rev'], status='open', actor='worker', reason='Manual replan')
            return locked(store, item_id, expected_rev, actor, selection)
        with patch.object(resolutions, 'resolve_locked', side_effect=race):
            self.reconcile(limit=20)
            page = self.store.page_open(limit=20)
        current = self.store.get(item['id'])
        self.assertEqual(current['rev'], item['rev'] + 1)
        self.assertIsNone(current['holder'])
        self.assertNotIn('wait_resolution', current)
        self.assertFalse(queue_facts.due(self.project, 'worker'))
        row = next(row for row in page['items'] if row['id'] == item['id'])
        self.assertEqual((row['status'], row['rev'], row['holder']),
                         ('open', current['rev'], None))

    def test_concurrent_terminal_transition_is_not_returned_in_open_projection(self):
        item = self.block()
        self.snapshot()
        locked = resolutions.resolve_locked

        def race(store, item_id, expected_rev, actor, selection):
            store.transition(item_id, expected_rev=item['rev'], status='dropped', actor='worker',
                       reason='Concurrent decision')
            return locked(store, item_id, expected_rev, actor, selection)

        with patch.object(resolutions, 'resolve_locked', side_effect=race):
            self.reconcile(limit=20)
            page = self.store.page_open(limit=20)
        self.assertEqual(self.store.get(item['id'])['status'], 'dropped')
        self.assertEqual(page['items'], [])

    def test_consumer_accepts_only_named_shipped_evaluators(self):
        text = self.file.read_text()
        start = text.index('[queue_consumers.worker_resolutions]')
        end = text.index('[queues.resolution_acks]')
        declaration = text[start:end]
        prefix = text[:text.index('evaluators =', start)]
        for bad in ('[]', '"code_change"', '[1]', '["worker.py:run"]',
                    '["code_change", "code_change"]', '["code_change"]\ncommand = "run"'):
            with self.subTest(bad=bad), self.assertRaisesRegex(ConfigError, 'queue_consumers'):
                self.file.write_text(prefix + 'evaluators = ' + bad + '\n' + text[end:])
                load(self.file)
        for value in (declaration.replace('work_history', 'work'),
                      declaration.replace('worker_resolutions', 'notices')):
            self.file.write_text(text[:start] + value + text[end:])
            with self.assertRaisesRegex(ConfigError, 'queue_consumers'):
                load(self.file)

    def test_consumer_rechecked_before_scan_and_under_lock(self):
        item = self.block()
        self.snapshot()
        with (patch.object(self.store, 'current_items') as scan,
              patch.object(self.store, 'wait_settings', side_effect=AssertionError('unbound'))):
            for name in ('work_history', 'resolution_acks', 'worker_resolutions'):
                queues = dict(self.config.queues)
                del queues[name]
                self.project.prepare_queues('worker', dataclasses.replace(self.config, queues=queues))
            self.project.prepare_queues('worker', dataclasses.replace(self.config, queue_consumers={}))
            scan.assert_not_called()
        locked = resolutions.resolve_locked

        def revoke(*args):
            with patch.dict(self.config.queue_consumers, clear=True):
                return locked(*args)

        with patch.object(resolutions, 'resolve_locked', side_effect=revoke):
            self.assertEqual(self.reconcile(), 1)
        self.assertEqual(self.store.get(item['id']), item)

    def test_consumer_restart_binds_exact_wait_request(self):
        item = self.block()
        self.snapshot()
        text = self.file.read_text()
        start = text.index('[queue_consumers.worker_resolutions]')
        end = text.index('[queues.resolution_acks]')
        self.file.write_text(text[:start] + text[end:])
        omitted = load(self.file)
        manual = Project(omitted, 'sample')
        with patch.object(manual.work_items, 'current_items') as scan:
            self.assertIsNone(manual.prepare_queues('worker', self.config))
            scan.assert_not_called()
        prefix = text[:text.index('evaluators =', start)]
        self.file.write_text(prefix + 'evaluators = ["object_resolved"]\n' + text[end:])
        restricted = Project(load(self.file), 'sample')
        with patch.object(restricted.work_items, 'current_items', wraps=restricted.work_items.current_items) as scan:
            self.assertIsNone(restricted.prepare_queues('worker', self.config))
            self.assertEqual(restricted.prepare_queues('worker'), 0)
            scan.assert_called_once_with(statuses=('blocked',), wait_kinds=('object_resolved',),
                                         holder='worker', include_blocked_since=True)
        self.file.write_text(prefix + 'evaluators = ["code_change"]\n' + text[end:])
        active = Project(load(self.file), 'sample')
        with patch('mizu_development.ci_waits._receipt_keys', side_effect=AssertionError('unselected CI')):
            self.assertEqual(active.prepare_queues('worker'), 1)
        self.project = Project(omitted, 'sample')
        self.store = self.project.work_items
        self.assertTrue(queue_facts.due(self.project, 'worker'))
        opened = self.store.get(item['id'])
        self.assertEqual(opened['status'], 'open')
        message = history_message(self.project, item['id'], opened['rev'])
        result = json.loads(message['body']['record'])['wait_result']
        self.assertEqual(result['request_digest'], digest(canonical(item)))
        path = history_message_path(self.project, item['id'], opened['rev'])
        write_json(path, {**message, 'refs': []})
        with self.assertRaises(Denied):
            history_record(self.project, item['id'], opened['rev'])

    def test_resolution_history_refuses_tampering_and_cannot_be_carried_forward(self):
        item = self.block()
        self.snapshot()
        self.reconcile()
        opened = self.store.get(item['id'])
        message = history_message(self.project, item['id'], opened['rev'])
        result = json.loads(message['body']['record'])['wait_result']
        # Same holder and wait, different request bytes.
        raw = json.loads(history_message(self.project, item['id'], item['rev'])['body']['record'])
        corrupt_history_record(self.project, item['id'], item['rev'],
                               record={'wait_request': {**raw['wait_request'], 'reason': 'Changed'}})
        with self.assertRaisesRegex(Denied, 'request binding'):
            history_record(self.project, item['id'], opened['rev'])
        corrupt_history_record(self.project, item['id'], item['rev'], record=item)
        for change in ({'request_digest': '0' * 64}, {'holder': 'worker'}, {'evidence': {}}):
            corrupt_history_record(self.project, item['id'], opened['rev'],
                                   record={'wait_result': {**result, **change}})
            with self.subTest(change=change), self.assertRaises(Denied):
                Project(self.config, 'sample').work_items.explain(item['id'])
        # Legacy full revisions still validate their own proof fields.
        for key, bad in [('wait_rev', True), ('wait_digest', 'e' * 64), ('kind', 'terminal'),
                         ('resolved_at', 'not-a-timestamp'),
                         ('resolved_at', '2026-01-01T00:00:00+00:0'),
                         ('resolved_at', '2026-01-01T00:00:00+00:000'), ('evidence', {})]:
            broken = copy.deepcopy(opened)
            broken['wait_resolution'][key] = bad
            corrupt_history_record(self.project, item['id'], opened['rev'], record=broken)
            with self.subTest(key=key), self.assertRaises(Denied):
                Project(self.config, 'sample').work_items.explain(item['id'])
        corrupt_history_record(self.project, item['id'], opened['rev'], record=opened)
        self.assertEqual(Project(self.config, 'sample').work_items.get(item['id']), opened)
        next_event = {**opened, 'rev': opened['rev'] + 1, 'status': 'doing',
                      'transition': {'from': 'open', 'to': 'doing'}}
        with self.assertRaises(Denied):
            lifecycle.validate_transition(self.store, opened, next_event)

    def test_superseded_publication_requires_delivery_descendant_and_exact_pinned_receipt(self):
        item = self.block(kind='publication_ci')
        snapshot = self.snapshot()
        self.receipt(snapshot, branch='wrong-branch')
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), item)
        receipt = self.receipt(snapshot)
        with patch('mizu_development.vcs_responses.read_via', side_effect=AssertionError('No hosted CI request')):
            self.reconcile()
        opened = self.store.get(item['id'])
        self.assertEqual(opened['delivery'], item['delivery'])
        self.assertEqual(opened['wait_resolution']['evidence'], {
            'snapshot_id': snapshot['id'], 'code_digest': snapshot['code_digest'],
            'publication_id': receipt['publication_id'], 'receipt_digest': digest(canonical(receipt))})
        self.assertEqual(opened['wait_resolution']['kind'], 'superseded')
        # Replay refuses a changed exact receipt even after warming projections.
        open_pages.page_ready(self.store, role_name='worker')
        path = self.project.root / 'evidence/publications' / f"{receipt['publication_id']}.receipt.json"
        raw = path.read_bytes()
        path.write_text('{}')
        forget_ledger(self.project.root)  # Rebuilding validates the pinned receipt again.
        with self.assertRaises(Denied):
            self.store.explain(item['id'])
        path.write_bytes(raw)
        # Later ambiguity does not rewrite or invalidate the original immutable observation.
        self.receipt(snapshot, source='e' * 40)
        self.assertEqual(Project(self.config, 'sample').work_items.get(item['id']), opened)

    def test_unknown_newest_ancestry_does_not_fall_back_to_older_receipt(self):
        item = self.block(kind='publication_ci')
        older = self.snapshot('older-published-descendant')
        older_receipt = self.receipt(older)
        newest = self.snapshot('newest-published-descendant')
        self.receipt(newest)
        checker = self.project.snapshots._descendant_distance_from
        for uncertain in ('wait', 'delivery'):
            for error in (Denied, LimitExceeded, OSError, ValueError):
                with self.subTest(ancestry=uncertain, error=error):
                    calls = []

                    def uncertain_checker(ancestor):
                        distance = checker(ancestor)
                        kind = 'wait' if not calls else 'delivery'
                        calls.append(kind)

                        def check(candidate):
                            if kind == uncertain and candidate == newest['id']:
                                raise error('Ancestry is unverifiable')
                            return distance(candidate)

                        return check

                    with patch.object(self.project.snapshots, '_descendant_distance_from',
                                      side_effect=uncertain_checker):
                        self.reconcile()
                    self.assertEqual(self.store.get(item['id']), item)
                    self.assertEqual(calls, ['wait', 'delivery'])
        # The older receipt really could resolve the wait if it were the newest.
        with patch.object(self.project.snapshots, '_history_ids',
                          return_value=[self.baseline['id'], older['id']]):
            self.reconcile()
        self.assertEqual(self.store.get(item['id'])['wait_resolution']['evidence']['publication_id'],
                         older_receipt['publication_id'])

    def test_older_wait_skips_candidates_before_delivery_and_records_exact_supersession(self):
        before_delivery = self.snapshot('before-delivery')
        self.receipt(before_delivery)
        delivery = self.snapshot('delivery')
        item = self.store.create(actor='worker', idempotency_key='older-wait',
                                 title='Wait on older baseline')['record']['work_item']
        item = bind_delivery(self.project, item['id'], delivery['id'])
        item = self.store.transition(item['id'], expected_rev=item['rev'], status='blocked',
            actor='worker', wait={'kind': 'publication_ci',
                                 'snapshot_id': self.baseline['id'], 'checks': ['unit']})
        # A newer-than-wait but pre-delivery receipt is not supersession.
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), item)
        snapshot = self.snapshot('published-descendant')
        receipt = self.receipt(snapshot)
        self.reconcile()
        opened = self.store.get(item['id'])
        self.assertEqual((opened['status'], opened['holder'], opened['delivery']),
                         ('open', 'worker', item['delivery']))
        self.assertEqual(opened['wait_resolution'], {
            'wait_rev': item['rev'], 'wait_digest': digest(canonical(item['wait'])),
            'kind': 'superseded', 'resolved_at': opened['updated_at'],
            'evidence': {'snapshot_id': snapshot['id'], 'code_digest': snapshot['code_digest'],
                         'publication_id': receipt['publication_id'],
                         'receipt_digest': digest(canonical(receipt))}})
        self.assertEqual(Project(self.config, 'sample').work_items.explain(item['id'])['history'][-1],
                         opened)

    def test_same_tree_missing_delivery_false_descendant_and_unretained_candidate_remain_pending(self):
        item = self.block(kind='publication_ci')
        self.receipt(self.baseline)
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), item)
        unretained = self.snapshot('unretained', publish=False)
        self.receipt(unretained)
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), item)
        # A retained-list position is not ancestry; a fork cannot contain a later delivery.
        delivery = self.snapshot('delivery')
        self.baseline = delivery
        second = self.block('later-delivery', kind='publication_ci')
        fork = self.snapshot('fork', parent=item['wait']['snapshot_id'], publish=False)
        self.receipt(fork)
        with patch.object(self.project.snapshots, '_history_ids', return_value=[delivery['id'], fork['id']]):
            self.reconcile()
        self.assertEqual(self.store.get(second['id']), second)
        no_delivery = self.block('no-delivery', kind='publication_ci', delivery=False)
        snapshot = self.snapshot('newer')
        self.receipt(snapshot)
        self.reconcile()
        self.assertEqual(self.store.get(no_delivery['id']), no_delivery)

    def test_ambiguous_corrupt_and_incomplete_receipt_scans_remain_pending(self):
        item = self.block(kind='publication_ci')
        snapshot = self.snapshot()
        receipt = self.receipt(snapshot)
        self.receipt(snapshot, source='e' * 40)
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), item)
        path = self.project.root / 'evidence/publications' / f"{receipt['publication_id']}.receipt.json"
        path.write_text('{}')
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), item)
        with patch.object(Publication, 'receipt_for_key', return_value=None):
            self.reconcile()
        self.assertEqual(self.store.get(item['id']), item)

    def test_exact_ci_result_and_unrelated_absent_wait_are_unchanged(self):
        from mizu_development import ci_waits
        item = self.block(kind='publication_ci')
        self.receipt(self.baseline)
        data = {'checks': [{'check': 'unit', 'sha': 'b' * 40, 'state': 'success'}]}
        ci_waits.poll(self.config, self.project, {}, now=1000, interval=15,
                      reader=lambda *args: data)
        evidence = ci_waits.terminal_evidence(self.store, item)
        self.assertIsNotNone(evidence)
        self.reconcile()
        self.assertEqual(self.store.get(item['id']), item)
        self.assertEqual(ci_waits.terminal_evidence(self.store, item), evidence)
        unrelated = self.store.create(actor='worker', idempotency_key='other', title='Other')['record']['work_item']
        blocked = self.store.transition(unrelated['id'], expected_rev=1, actor='worker', status='blocked')
        self.reconcile()
        self.assertEqual(self.store.get(blocked['id']), blocked)

    @patch("mizu_development.work_bounds.MAX_PAGE_ROWS", 8)
    def test_long_held_open_item_can_be_dropped_by_its_holder(self):
        history_revisions = work_bounds.MAX_PAGE_ROWS + 1
        item = self.block()
        for rev in range(item['rev'] + 1, history_revisions + 1):
            item = {**item, 'rev': rev, 'scope': f'Scope {rev}', 'reason': 'Revise scope',
                    'transition': {'from': 'blocked', 'to': 'blocked'}}
            self.store._append_history(item['id'], rev, item)
        forget_ledger(self.project.root)
        self.snapshot()
        self.reconcile(limit=8)
        opened = self.store.get(item['id'])
        self.assertEqual((opened['rev'], opened['status'], opened['holder']),
                         (history_revisions + 1, 'open', 'worker'))
        self.reconcile(limit=8)
        with self.assertRaises(Denied):
            self.store.transition(item['id'], expected_rev=history_revisions + 1, status='dropped',
                                  actor='reviewer', reason='Cannot take')
        dropped = self.store.transition(item['id'], expected_rev=history_revisions + 1, status='dropped',
                                        actor='worker', reason='No longer needed')
        self.assertEqual((dropped['rev'], dropped['status']), (history_revisions + 2, 'dropped'))

    def test_resolution_growth_is_exact_and_snapshot_is_a_storage_root(self):
        from mizu.storage import audit
        item = self.block()
        snapshot = self.snapshot()
        self.reconcile()
        opened = self.store.get(item['id'])
        base = {key: value for key, value in opened.items() if key != 'wait_resolution'}
        self.assertLessEqual(len(canonical(opened)) - len(canonical(base)), resolutions.MAX_RESOLUTION_BYTES)
        maximum = {'wait_rev': 255, 'wait_digest': 'f' * 64, 'kind': 'superseded',
                   'resolved_at': '9999-12-31T23:59:59+00:00',
                   'evidence': {key: 'f' * 64 for key in
                                ('snapshot_id', 'code_digest', 'publication_id', 'receipt_digest')}}
        self.assertEqual(len(canonical({'a': 1, 'wait_resolution': maximum})) - len(canonical({'a': 1})),
                         resolutions.MAX_RESOLUTION_BYTES)
        result = {key: maximum[key] for key in ('kind', 'resolved_at', 'evidence')}
        result['request_digest'] = maximum['wait_digest']
        self.assertLessEqual(len(canonical({'wait_result': result})), resolutions.MAX_RESOLUTION_BYTES)
        self.assertEqual(MAX_EVENT_BYTES, PREVIEW_BYTES + resolutions.MAX_RESOLUTION_BYTES)
        # A current pointer is not the only reason this exact proof must survive reclamation.
        self.snapshot('later')
        report = audit(self.project)
        self.assertGreaterEqual(report['references']['work_item_snapshots'], 1)

    def test_code_change_baseline_stays_current_through_append_and_holder_can_resume(self):
        from mizu.errors import Busy
        from mizu.fs import lock
        append = self.store._append_history

        def guarded(item_id, ordinal, record):
            if record.get('wait'):
                with self.assertRaises(Busy), lock(self.project.root / 'locks/publication.lock', blocking=False):
                    self.fail('Publish could race baseline registration')
            return append(item_id, ordinal, record)

        with patch.object(self.store, '_append_history', side_effect=guarded):
            item = self.block()
            self.assertEqual(item['wait']['digest'], self.baseline['code_digest'])
            resumed = self.store.transition(item['id'], expected_rev=item['rev'], status='doing',
                                            actor='worker', reason='Resume before change')
            self.assertEqual((resumed['holder'], resumed['wait']), ('worker', None))
            self.assertNotIn('wait_resolution', resumed)
            pinned = self.store.transition(item['id'], expected_rev=resumed['rev'], status='doing',
                                           actor='worker', wait={'kind': 'code_change'})
            self.assertEqual(pinned['wait']['digest'], self.baseline['code_digest'])
        with patch.object(self.project.snapshots, 'get', return_value={'code_digest': 'bad'}):
            with self.assertRaisesRegex(Denied, 'published snapshot baseline'):
                self.store.transition(item['id'], expected_rev=pinned['rev'], status='blocked',
                                      actor='worker', wait={'kind': 'code_change'})
        self.assertEqual(self.store.get(item['id']), pinned)
