"""Offline writer wait fallback: bounded local evidence, no provider calls."""
import dataclasses
import datetime as dt
import json
from unittest.mock import patch

from support import external_wait, Fixture, ScriptDriver, forget_ledger
from test_ci_waits import CiWaitFixture, SHA
from mizu.ci_requests import CiRequests, request_id
from mizu.config import wait_writer_roles
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import now, read_json
from support import history_write_json as write_json
from mizu.runtime import (Engine, _progress_self_admits, _ready_work_observation,
                           _writer_wait_liveness, _writer_wait_sources, prompt_for, should_run)
from mizu.work_item_waits import holder_only


class WriterWaitTests(Fixture):
    def role(self):
        return self.config.roles['worker']

    def block(self, key, wait):
        store = self.project.work_items
        item = store.create(actor='worker', idempotency_key=key, title=key)['record']['work_item']
        return store.transition(item['id'], expected_rev=1, actor='worker',
                                status='blocked', wait=wait)

    def delegated_writers(self):
        for name in ('searcher', 'reviewer', 'consult'):
            self.config.roles[name] = dataclasses.replace(
                self.config.roles[name], workspace='write', event_wakes=(),
                daemon=False, interval_seconds=0, calendar=())

    def test_delegated_code_wait_is_holder_ready_without_satisfying_wait(self):
        self.delegated_writers()
        self.config.roles['worker'] = dataclasses.replace(self.role(), on_change=True)
        self.assertEqual(wait_writer_roles(self.config, self.project.roles), frozenset({'worker'}))
        # A configured scheduled writer not assigned to this project is not its authority.
        self.assertEqual(self.config.roles['maintainer'].workspace, 'write')
        self.assertNotIn('maintainer', self.project.roles)
        item = self.block('self code', {'kind': 'code_change'})
        store = self.project.work_items
        self.assertEqual(item['wait']['digest'], self.project.snapshots.get()['code_digest'])
        self.assertEqual(_writer_wait_sources(self.project, self.role()), False)
        page = store.page_ready(role_name='worker')
        self.assertEqual(page['total'], 1)
        self.assertEqual(page['items'][0]['id'], item['id'])
        self.assert_holder_only_open(item)
        projected = json.loads(prompt_for(self.context()))['ready_work']['items'][0]
        self.assertEqual(projected['status'], 'open')
        self.assertNotIn('wait_satisfied', projected)
        # Ordinary held-open visibility: the holder's page and the unscoped
        # read see it; other named roles do not.
        self.assertEqual(store.page_ready()['total'], 1)
        self.assertEqual(store.page_ready(role_name='reviewer')['total'], 0)
        # Bare stores retain their old behavior unless authority is supplied.
        from mizu.work_items import WorkItems
        bare = WorkItems(store.root, self.project.snapshots, self.project.ledger)
        self.assertEqual(bare.page_ready(role_name='worker')['total'], 0)
        self.assertEqual(bare.page_ready(role_name='worker', writer_roles={'worker'})['total'], 1)

        for outcome in ('wait', 'blocked'):
            with self.subTest(outcome=outcome):
                # Unchanged holder-ready work is not a wake: each disposition
                # needs its own independent trigger, even across outcomes.
                self.project.set_control(wake_generation=f'delegated-{outcome}')
                def finish(ctx, *_):
                    result = ctx.handle('finish', {'outcome': outcome, 'summary': 'Replan code work',
                                                   'state': 'Now: prerequisite work remains'})
                    self.assertTrue(result['sealed'])
                result = Engine(self.config, driver=ScriptDriver(finish)).run(self.project, 'worker')
                self.assertEqual(result['status'], 'completed')
                if outcome == 'wait':
                    self.assertIs(result['finish']['wait_liveness'], False)
                snapshot = self.project.snapshots.get()
                self.assertIs(snapshot['progress']['ready_work'], True)
                self.assertEqual(snapshot['progress']['ready_work_signature'],
                                 store.page_ready(role_name='worker')['signature'])
                self.assertFalse(should_run(self.project, snapshot, role_name='worker'))
                self.assert_holder_only_open(item)

        # Editing alone does not satisfy the wait; only a published digest does.
        (self.project.workspace / 'changed.txt').write_text('changed\n')
        self.assert_holder_only_open(item)
        snapshot = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace), goal=self.project.goal,
            state='Changed code', run=None, outcome='wait', summary='Publish prerequisite work',
            parent=snapshot['id'])
        self.project.snapshots.publish(snapshot)
        self.assertEqual(self.blocked_row(item)['state'], 'due')
        self.assertEqual(store.page_ready(role_name='worker')['items'][0]['wait_liveness']['state'], 'due')
        self.assertEqual(store.get(item['id']), item)

    def test_independent_writer_prevents_holder_actionability(self):
        self.delegated_writers()
        item = self.block('external code', {'kind': 'code_change'})
        child = self.config.roles['reviewer']
        for route in ({'event_wakes': self.role().event_wakes}, {'daemon': True},
                      {'interval_seconds': 60}, {'calendar': ('09:00',)}):
            with self.subTest(route=route):
                self.config.roles['reviewer'] = dataclasses.replace(child, **route)
                self.assertEqual(wait_writer_roles(self.config, self.project.roles), frozenset({'worker', 'reviewer'}))
                self.assertIsNone(self.blocked_row(item)['self_resolvable'])
                self.assertEqual(self.blocked_row(item)['state'], 'pending')
                self.assertIs(_writer_wait_liveness(self.project, self.role()), True)
                self.assertEqual(self.project.work_items.page_ready(role_name='worker')['total'], 0)
                self.assertEqual(self.project.work_items.get(item['id']), item)

    def blocked_row(self, item):
        return next(row for row in self.project.status()['blocked_work']['items']
                    if row['id'] == item['id'])

    def assert_holder_only_open(self, item):
        """Holder-only waits read as ordinary held-open work, never as blocked."""
        store = self.project.work_items
        self.assertEqual(store.get(item['id'])['status'], 'blocked')
        ready = store.page_ready(role_name='worker')
        row = next(row for row in ready['items'] if row['id'] == item['id'])
        self.assertEqual(row['status'], 'open')
        for absent in ('wait', 'wait_liveness', 'blocked_since', 'blocked_age_seconds'):
            self.assertNotIn(absent, row)
        self.assertNotIn(item['id'], [row['id'] for row in
                                      self.project.status()['blocked_work']['items']])
        self.assertEqual(store.get(item['id']), item)
        return row

    def test_self_wait_inventory_must_be_complete_and_safe(self):
        item = self.block('self code', {'kind': 'code_change'})
        Engine(self.config, driver=ScriptDriver()).run(self.project, 'worker')
        status = self.project.work_items.open_state_readonly(
            limit=self.config.limits.work_items_prompt, writer_roles={'worker'})
        for field, value in (('coverage_complete', False), ('truncated', True)):
            blocked = {**status['blocked_work'], field: value}
            with self.subTest(field=field), patch.object(
                    self.project.work_items, 'open_state_readonly',
                    return_value={**status, 'blocked_work': blocked}):
                self.assertIsNone(_writer_wait_liveness(self.project, self.role()))
        (self.project.root / 'work-items' / item['id'] / 'broken.json').write_text('{')
        forget_ledger(self.project.root)
        self.assertIsNone(_writer_wait_liveness(self.project, self.role()))

    def test_owned_check_liveness_and_terminal_check_finish(self):
        self.block('self code', {'kind': 'code_change'})
        role = dataclasses.replace(self.role(), capabilities=(*self.role().capabilities, 'check_job'))
        identity = 'a' * 64
        for owner, status, live in (
                ('reviewer', 'running', False), ('worker', 'queued', True),
                ('worker', 'running', True), ('worker', 'completed', False),
                ('worker', 'cancelled', False), ('worker', 'interrupted', False)):
            job = {'id': identity, 'role': owner, 'status': status}
            with self.subTest(owner=owner, status=status), patch(
                    'mizu.acceptance.discover', return_value=({identity: job}, {})), patch(
                    'mizu.runtime.check_jobs.read', return_value=job):
                self.assertIs(_writer_wait_liveness(self.project, role), live)
                ctx = self.context()
                ctx.role = role
                args = {'outcome': 'wait', 'summary': 'Save check wait', 'state': 'Waiting',
                        'wait_for_check': identity}
                if owner != role.name:
                    with self.assertRaises(Denied):
                        ctx.handle('finish', args)
                else:
                    ctx.handle('finish', args)
                    self.assertIs(ctx.finished['wait_liveness'], live)
                    self.assertEqual(ctx.finished['wait_seconds'], self.config.limits.default_wait_seconds)
                    self.assertIs(read_json(ctx.run_dir / 'finish-intent.json')['wait_liveness'], live)
                    if live:
                        self.assertIs(_writer_wait_liveness(self.project, role, releases=[identity]), False)
        with patch('mizu.acceptance.discover', return_value=({}, {identity: 'invalid'})):
            self.assertIsNone(_writer_wait_liveness(self.project, role))

    def test_disabled_override_malformed_progress_and_partial_inventory_fail_closed(self):
        engine = Engine(self.config, driver=ScriptDriver())
        engine.run(self.project, 'worker')
        snapshot = self.project.snapshots.get()
        stamp = dt.datetime.fromisoformat(snapshot['progress']['recorded_at']).timestamp()
        due = stamp + 600
        # A wait outcome never self-admits, with any backoff override or role shape.
        for workspace in ('write', 'read'):
            role = dataclasses.replace(self.role(), workspace=workspace)
            config = dataclasses.replace(
                self.config, roles={**self.config.roles, 'worker': role})
            self.assertFalse(_progress_self_admits(snapshot, config, 'worker', due))
        self.assertFalse(_progress_self_admits(
            {**snapshot, 'progress': {}}, self.config, 'worker', due))
        self.assertFalse(_progress_self_admits(
            {**snapshot, 'outcome': 'continue', 'progress': {}}, self.config, 'worker', due))
        for key in ('truncated', 'coverage_complete'):
            status = self.project.work_items.open_state_readonly(
                limit=self.config.limits.work_items_prompt, writer_roles={'worker'})
            status['blocked_work'][key] = key == 'truncated'
            with patch.object(self.project.work_items, 'open_state_readonly', return_value=status):
                self.assertIsNone(_writer_wait_liveness(self.project, self.role()))
        for error in (OSError, Busy, LimitExceeded):
            with patch.object(self.project.work_items, 'open_state_readonly', side_effect=error('fixture')):
                self.assertIsNone(_writer_wait_liveness(self.project, self.role()))


class HolderOnlyTests(Fixture):
    """Positive holder-only witness shared by write path and readiness."""

    def block(self, key, wait):
        store = self.project.work_items
        item = store.create(actor='worker', idempotency_key=key, title=key)['record']['work_item']
        return store.transition(item['id'], expected_rev=1, actor='worker',
                                status='blocked', wait=wait)

    def test_holder_only_sole_writer_code_change(self):
        item = self.block('holder-only code', {'kind': 'code_change'})
        store = self.project.work_items
        snapshot = self.project.snapshots.get()
        fresh = store.get(item['id'])
        self.assertEqual(fresh['holder'], 'worker')
        self.assertEqual(holder_only(store, fresh, snapshot, writer_roles={'worker'}),
                         'sole_writer_code_change')
        self.assertEqual(holder_only(store, fresh, snapshot, writer_roles=frozenset({'worker'})),
                         'sole_writer_code_change')

    def test_holder_only_second_writer_denies(self):
        item = self.block('holder-only shared', {'kind': 'code_change'})
        store = self.project.work_items
        snapshot = self.project.snapshots.get()
        fresh = store.get(item['id'])
        self.assertIsNone(holder_only(store, fresh, snapshot,
                                       writer_roles={'worker', 'reviewer'}))
        self.assertIsNone(holder_only(store, fresh, snapshot,
                                       writer_roles=frozenset({'worker', 'reviewer'})))

    def test_holder_only_due_code_change_is_none(self):
        item = self.block('holder-only due', {'kind': 'code_change'})
        store = self.project.work_items
        snapshot = self.project.snapshots.get()
        fresh = store.get(item['id'])
        self.assertEqual(holder_only(store, fresh, snapshot, writer_roles={'worker'}),
                         'sole_writer_code_change')
        (self.project.workspace / 'changed.txt').write_text('changed\n')
        published = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace), goal=self.project.goal,
            state='Changed code', run=None, outcome='wait', summary='Publish prerequisite work',
            parent=snapshot['id'])
        self.project.snapshots.publish(published)
        current = self.project.snapshots.get()
        fresh = store.get(item['id'])
        from mizu.work_item_waits import liveness as wait_liveness
        self.assertEqual(wait_liveness(store, fresh['wait'], current, item=fresh,
                                       writer_roles={'worker'})['state'], 'due')
        self.assertIsNone(holder_only(store, fresh, current, writer_roles={'worker'}))

    def test_holder_only_ci_requires_more_than_no_terminal_evidence(self):
        store = self.project.work_items
        snapshot = self.project.snapshots.get()
        waits = [
            {'kind': 'ci', 'publication_id': 'a' * 40, 'checks': ['unit']},
            {'kind': 'publication_ci', 'snapshot_id': 'a' * 64, 'code_digest': 'b' * 64,
             'branch': 'main', 'checks': ['unit']},
        ]
        for wait in waits:
            with self.subTest(wait_kind=wait['kind']):
                item = {'status': 'blocked', 'holder': 'worker', 'wait': wait}
                self.assertIsNone(holder_only(store, item, snapshot, writer_roles={'worker'}))

    def test_holder_only_status_holder_wait_is_none(self):
        store = self.project.work_items
        snapshot = self.project.snapshots.get()
        item = self.block('holder-only shape', {'kind': 'code_change'})
        fresh = store.get(item['id'])
        valid_wait = fresh['wait']
        cases = {
            'open': {**fresh, 'status': 'open'},
            'no_holder': {**fresh, 'holder': None},
            'no_wait': {'status': 'blocked', 'holder': 'worker', 'wait': None},
            'missing_wait': {'status': 'blocked', 'holder': 'worker'},
            'not_dict': None,
        }
        for name, candidate in cases.items():
            with self.subTest(case=name):
                self.assertIsNone(holder_only(store, candidate, snapshot,
                                               writer_roles={'worker'}))
        self.assertEqual(holder_only(store, {**fresh, 'status': 'doing'}, snapshot,
                                     writer_roles={'worker'}), 'sole_writer_code_change')
        for name, roles in (('none', None), ('empty', set()), ('missing_holder', {'reviewer'}),
                            ('list', ['worker'])):
            with self.subTest(roles=name):
                self.assertIsNone(holder_only(store, fresh, snapshot, writer_roles=roles))
        self.assertIsNone(holder_only(store, {'status': 'blocked', 'holder': 'worker',
                                               'wait': valid_wait},
                                       snapshot, writer_roles={'worker', 'reviewer'}))

    def test_holder_only_unreadable_evidence_fails_closed(self):
        item = self.block('holder-only unreadable', {'kind': 'code_change'})
        store = self.project.work_items
        snapshot = self.project.snapshots.get()
        fresh = store.get(item['id'])
        self.assertEqual(holder_only(store, fresh, snapshot, writer_roles={'worker'}),
                         'sole_writer_code_change')
        # An invalid snapshot digest is unknown, never holder-only.
        self.assertIsNone(holder_only(store, fresh, {'code_digest': 'bad'},
                                       writer_roles={'worker'}))
        # A store that cannot be read also fails closed.
        with patch.object(store.snapshots, 'get', side_effect=OSError('unavailable')):
            self.assertIsNone(holder_only(store, fresh, None, writer_roles={'worker'}))
        self.assertIsNone(holder_only(None, fresh, snapshot, writer_roles={'worker'}))


class WriterCiWaitTests(CiWaitFixture):
    def dispatch(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        CiRequests(self.project.root, self.config.ci_requests).mark_dispatch(identity, {
            "request_id": identity, "publication_id": self.receipt["publication_id"],
            "sha": SHA, "workflows": ["ci"], "dispatched_at": now()})
        return identity

    def ready_item(self, key="independent-ready"):
        return self.store.create(actor="worker", idempotency_key=key,
                                 title="Independent ready work")["record"]["work_item"]

    def test_terminal_no_dispatch_does_not_claim_remote_ci_wait_liveness(self):
        self.block()
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        store = CiRequests(self.project.root, self.config.ci_requests)
        marker = {"request_id": identity, "publication_id": self.receipt["publication_id"],
                  "sha": SHA, "workflows": ["ci"], "dispatched_at": now(), "attempt": 1}
        store.mark_dispatch(identity, marker)
        store.record_outcome(identity, {
            "request_id": identity, "publication_id": self.receipt["publication_id"],
            "sha": SHA, "workflows": ["ci"], "runs": [], "requested_at": now(),
            "attempt": 1, "outcome": "not_dispatched", "reason_code": "provider_rejected"})
        self.assertIs(_writer_wait_sources(
            self.project, self.config.roles["worker"]), None)

    def test_exact_request_index_uses_configured_policy_and_caches_same_pair(self):
        self.block(key="exact-index-one")
        self.block(key="exact-index-two")
        observations = []
        exact_request_state = CiRequests.exact_request_state

        def observe(store, publication_id, sha):
            observations.append((store.policy, publication_id, sha))
            return exact_request_state(store, publication_id, sha)

        with patch.object(CiRequests, "daily",
                          side_effect=AssertionError("global request scan")), \
                patch.object(CiRequests, "exact_request_state", autospec=True,
                             side_effect=observe) as exact:
            self.assertIs(_writer_wait_sources(
                self.project, self.config.roles["worker"]), None)

        self.assertEqual(observations, [(self.config.ci_requests,
                                        self.receipt["publication_id"], SHA)])
        exact.assert_called_once()

    def test_exact_request_state_mapping_is_fail_closed(self):
        self.block()
        identity = "a" * 64
        cases = (
            ("unresolved", [identity], True),
            ("resolved", [identity], True),
            ("not_dispatched", [identity], None),
            ("not_requested", [], None),
            ("unknown", [identity], None),
            ("unresolved", [], None),
            ("resolved", ["invalid"], None),
            ("unresolved", [identity, identity], None),
        )
        for state, request_ids, expected in cases:
            result = {"state": state, "request_ids": request_ids, "truncated": False}
            with self.subTest(state=state, request_ids=request_ids), \
                    patch.object(CiRequests, "daily",
                                 side_effect=AssertionError("global request scan")), \
                    patch.object(CiRequests, "exact_request_state", return_value=result):
                self.assertIs(_writer_wait_sources(
                    self.project, self.config.roles["worker"]), expected)

        malformed = {"state": "resolved", "request_ids": [identity]}
        with patch.object(CiRequests, "daily",
                          side_effect=AssertionError("global request scan")), \
                patch.object(CiRequests, "exact_request_state", return_value=malformed):
            self.assertIsNone(_writer_wait_sources(
                self.project, self.config.roles["worker"]))
        with patch.object(CiRequests, "daily",
                          side_effect=AssertionError("global request scan")), \
                patch.object(CiRequests, "exact_request_state",
                             side_effect=OSError("unreadable request index")):
            self.assertIsNone(_writer_wait_sources(
                self.project, self.config.roles["worker"]))

    def test_unknown_ci_inventory_records_unknown_only_for_its_holder(self):
        self.block(key="other-unknown", actor="reviewer")
        args = {"outcome": "wait", "summary": "Waiting on external results",
                "state": "Now: no eligible ready work"}
        unknown = {"state": "unknown", "reason": "unavailable", "wait_kind": "ci"}
        with patch("mizu.work_items.liveness", return_value=unknown):
            self.assertTrue(self.context().handle("finish", args)["sealed"])
            self.block(key="own-unknown")
            ctx = self.context()
            page = self.store.page_ready(role_name="worker")
            self.assertEqual(page["total"], 0)
            self.assertFalse(page["coverage_complete"])
            self.assertTrue(ctx.handle("finish", args)["sealed"])
            self.assertIsNone(ctx.finish_ready_work)
            self.assertEqual(ctx.finish_ready_inventory, {"status": "unknown"})

    def test_exact_held_ci_request_and_terminal_evidence(self):
        # Keep code waits self-resolvable so they do not mask unknown CI evidence.
        self.config.roles.pop('maintainer')
        role = self.config.roles['worker']
        item = self.block()
        code = self.store.create(actor='worker', idempotency_key='self-code',
                                 title='Self code wait')['record']['work_item']
        self.store.transition(code['id'], expected_rev=1, actor='worker', status='blocked',
                              wait={'kind': 'code_change'})
        self.assertIsNone(_writer_wait_liveness(self.project, role))
        requests = CiRequests(self.project.root)
        wrong_sha = 'a' * 40
        self.assertNotEqual(wrong_sha, SHA)
        for sha in (wrong_sha, SHA):
            identity = request_id(self.receipt['publication_id'], sha, ['ci'])
            requests.mark_dispatch(identity, {
                'request_id': identity, 'publication_id': self.receipt['publication_id'],
                'sha': sha, 'workflows': ['ci'], 'dispatched_at': now()})
            self.assertIs(_writer_wait_liveness(self.project, role), None if sha != SHA else True)
        # A request on another role's held publication is not this writer's source.
        self.assertIs(_writer_wait_liveness(self.project, self.config.roles['reviewer']), False)
        self.poll()
        self.assertIs(_writer_wait_liveness(self.project, role), False)
        self.assertEqual(self.store.get(item['id'])['status'], 'blocked')


class WriterParkingTests(Fixture):
    def ready(self, key):
        return self.project.work_items.create(
            actor="worker", idempotency_key=key, title=key)["record"]["work_item"]

    def quiet_baseline(self):
        """Publish the current ready set as the input-quiet opening snapshot."""
        current = self.project.snapshots.get()
        baseline = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace), goal=self.project.goal,
            state="Now: Ready work is visible.\nNext: Inspect it", run=None, outcome="wait",
            summary="Input-quiet baseline", wake_at=dt.datetime.now(dt.timezone.utc).timestamp() + 3600,
            
            wake_generation=self.project.control()["wake_generation"], parent=current["id"])
        self.project.snapshots.publish(baseline)

    def finish(self, ctx, outcome="wait", **extra):
        return ctx.handle("finish", {"outcome": outcome, "summary": "Disposition check",
                                    "state": "Now: observed.\nNext: Inspect the remaining work",
                                    **({"next_step": "Inspect the remaining work"} if outcome == "continue" else {}),
                                    **extra})

    def assert_unsealed(self, ctx):
        self.assertIsNone(ctx.finished)
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())

    def test_no_progress_continue_records_ready_work_without_refusal(self):
        item = self.ready("ready")
        for status in ("open", "doing"):
            if status == "doing":
                item = self.project.work_items.transition(
                    item["id"], expected_rev=item["rev"], actor="worker", status=status)
            for outcome in ("wait", "blocked"):
                with self.subTest(status=status, outcome=outcome):
                    ctx = self.context()
                    self.assertTrue(self.finish(ctx, outcome)["sealed"])
            ctx = self.context()
            with self.subTest(status=status, outcome="continue"):
                self.assertTrue(self.finish(ctx, "continue")["sealed"])
                self.assertFalse(ctx._finish_progress(ctx.snapshot, ctx.finished)["has_progress"])
                self.assertEqual(ctx.finish_ready_inventory["items"][0]["id"], item["id"])
        self.assertEqual(self.project.work_items.get(item["id"])["status"], "doing")

    def test_wait_with_ready_work_parks_until_new_work_without_item_transition(self):
        item = self.ready("pending work")
        runs = []
        def finish_wait(ctx, *_):
            runs.append(ctx.run_dir.name)
            self.finish(ctx, "wait")
        engine = Engine(self.config, driver=ScriptDriver(finish_wait))
        self.assertEqual(engine.run(self.project, "worker")["status"], "completed")
        snapshot = self.project.snapshots.get()
        self.assertIs(snapshot["progress"]["ready_work"], True)
        signature = self.project.work_items.page_ready(role_name="worker")["signature"]
        self.assertEqual(snapshot["progress"]["ready_work_signature"], signature)
        self.assertNotIn('_earliest_deferred_until',
                         self.project.work_items.page_ready(role_name="worker"))
        self.assertEqual(self.project.work_items.get(item["id"])["status"], "open")
        # The real input identity is recorded: the row is still shown, but an
        # unchanged set is not a fresh wake in either admission gate.
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
        # Both the daemon gate and engine dispatch consume this same fact.
        self.assertFalse(_ready_work_observation(
            self.project, snapshot, self.config.roles["worker"])[0])
        self.assertEqual(engine.run(self.project, "worker", event_trigger=True)["skipped"],
                         "no-event")
        self.assertEqual(len(runs), 1)
        self.assertTrue(json.loads(prompt_for(self.context()))["ready_work"]["items"])
        # New independent work changes the identity but is not a writer wake.
        extra = self.ready("new independent work")
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
        self.assertEqual(engine.run(self.project, "worker", event_trigger=True)["skipped"],
                         "no-event")
        self.assertEqual(len(runs), 1)
        self.assertTrue(json.loads(prompt_for(self.context()))["ready_work"]["items"])
        # An explicit operator wake can still re-evaluate the unchanged task.
        self.project.set_control(wake_generation="new-independent-work")
        self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
        self.assertEqual(engine.run(self.project, "worker")["status"], "completed")
        self.assertEqual(len(runs), 2)
        for row in (item, extra):
            self.assertEqual(self.project.work_items.get(row["id"])["status"], "open")

    def test_parked_ready_work_is_recorded_when_finish_probe_is_unreadable(self):
        original = self.project.work_items.page_ready
        for outcome in ("wait", "blocked"):
            with self.subTest(outcome=outcome):
                item = self.ready(f"probe-unreadable-{outcome}")
                self.quiet_baseline()
                signature = self.project.work_items.page_ready(role_name="worker")["signature"]
                unreadable = []
                def probe(*args, **kwargs):
                    if unreadable and kwargs.get("limit") == 1:
                        raise Denied("diagnostic ready probe unavailable")
                    return original(*args, **kwargs)
                def finish(ctx, *_):
                    unreadable.append(True)
                    self.finish(ctx, outcome)
                with patch.object(self.project.work_items, "page_ready", side_effect=probe):
                    engine = Engine(self.config, driver=ScriptDriver(finish))
                    result = engine.run(self.project, "worker")
                self.assertEqual(result["status"], "completed")
                snapshot = self.project.snapshots.get()
                self.assertIs(snapshot["progress"]["ready_work"], True)
                self.assertEqual(snapshot["progress"]["ready_work_signature"], signature)
                self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
                self.assertEqual(engine.run(self.project, "worker", event_trigger=True)["skipped"],
                                 "no-event")
                self.assertEqual(self.project.work_items.get(item["id"])["status"], "open")

    def test_repeated_wait_with_ready_work_counts_recovers_and_parks(self):
        from mizu.project import idle_with_open_work
        from mizu.snapshot import no_progress_recovery_due
        item = self.ready("repeated ready")
        self.quiet_baseline()
        signature = self.project.work_items.page_ready(role_name="worker")["signature"]
        def finish_wait(ctx, *_):
            self.finish(ctx, "wait", state=ctx.snapshot["state"])
        engine = Engine(self.config, driver=ScriptDriver(finish_wait))
        for expected in (1, 2, 3):
            self.assertEqual(engine.run(self.project, "worker")["status"], "completed")
            snapshot = self.project.snapshots.get()
            self.assertEqual(snapshot["progress"]["no_progress_count"], expected)
            self.assertEqual(snapshot["progress"]["ready_work_signature"], signature)
            self.assertIs(snapshot["progress"]["ready_work"], True)
            idle = idle_with_open_work(snapshot)
            self.assertTrue(idle["active"])
            self.assertEqual(idle["reason"], "no_progress_with_ready_work")
            # A counted row stays visible in the prompt and the page, but it
            # is no longer a wake in either admission gate.
            self.assertEqual([row["id"] for row in
                              json.loads(prompt_for(self.context()))["ready_work"]["items"]],
                             [item["id"]])
            self.assertEqual(self.project.work_items.page_ready(role_name="worker")["signature"],
                             signature)
            self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
            self.assertFalse(_ready_work_observation(
                self.project, snapshot, self.config.roles["worker"])[0])
            # The configured fresh-session allowance is reached and retained;
            # it never becomes its own admission.
            self.assertEqual(no_progress_recovery_due(
                snapshot["progress"], "wait", self.config, "worker"), expected >= 2)

    def test_parked_writer_ignores_ready_set_change_but_accepts_operator_wake(self):
        self.ready("parked ready")
        self.quiet_baseline()
        runs = []
        def finish_wait(ctx, *_):
            runs.append(ctx.run_dir.name)
            self.finish(ctx, "wait", state=ctx.snapshot["state"])
        engine = Engine(self.config, driver=ScriptDriver(finish_wait))
        self.assertEqual(engine.run(self.project, "worker")["status"], "completed")
        parked = self.project.snapshots.get()
        self.assertFalse(should_run(self.project, parked, role_name="worker"))

        # New actionable work changes the projection, but is not a writer
        # admission fact and cannot wake an event-only attempt.
        self.ready("independent addition")
        self.assertFalse(should_run(self.project, parked, role_name="worker"))
        self.assertEqual(engine.run(self.project, "worker", event_trigger=True)["skipped"], "no-event")

        # An operator wake is independent of the ready identity and admits once.
        self.project.set_control(wake_generation="recheck-ready")
        self.assertTrue(should_run(self.project, parked, role_name="worker"))
        self.assertEqual(engine.run(self.project, "worker")["status"], "completed")
        self.assertEqual(len(runs), 2)
        woken = self.project.snapshots.get()
        self.assertFalse(should_run(self.project, woken, role_name="worker"))

    def test_ready_set_change_alone_does_not_admit_a_writer(self):
        item = self.ready("then blocked")
        self.quiet_baseline()
        def finish_wait(ctx, *_):
            self.finish(ctx, "wait", state=ctx.snapshot["state"])
        engine = Engine(self.config, driver=ScriptDriver(finish_wait))
        engine.run(self.project, "worker")
        first = self.project.snapshots.get()
        self.project.work_items.transition(item["id"], expected_rev=1, actor="worker",
                                           status="blocked", wait=external_wait(self.project))
        current = self.project.work_items.page_ready(role_name="worker")
        self.assertNotEqual(first["progress"]["ready_work_signature"], current["signature"])
        self.assertFalse(should_run(self.project, first, role_name="worker"))
        self.assertEqual(engine.run(self.project, "worker", event_trigger=True)["skipped"], "no-event")

    def test_delayed_queue_message_wakes_parked_writer_once_after_no_progress(self):
        from mizu import daemon_runtime
        from mizu.project import idle_with_open_work
        from mizu.snapshot import no_progress_recovery_due

        store = self.project.work_items
        item = store.transition(self.ready("pending dependency")["id"], expected_rev=1,
                                actor="worker", status="blocked", wait=external_wait(self.project))
        self.quiet_baseline()
        before = store.page_ready(role_name="worker")
        self.assertEqual(before["total"], 0)
        self.assertNotIn("_earliest_deferred_until", before)
        openings = []

        def finish_wait(ctx, prompt, *_):
            openings.append([m["id"] for row in json.loads(prompt).get("queues", []) for m in row["messages"]])
            self.finish(ctx, "wait", state=ctx.snapshot["state"])

        engine = Engine(self.config, driver=ScriptDriver(finish_wait))
        for count in (1, 2):
            self.assertEqual(engine.run(self.project, "worker")["status"], "completed")
            parked = self.project.snapshots.get()
            progress = parked["progress"]
            self.assertIs(progress["ready_work"], False)
            self.assertEqual(progress["ready_work_signature"], before["signature"])
            self.assertEqual(progress["no_progress_count"], count)
            self.assertEqual(_ready_work_observation(
                self.project, parked, self.config.roles["worker"]), (False, False, False))
            self.assertFalse(should_run(self.project, parked, role_name="worker"))
        self.assertTrue(no_progress_recovery_due(progress, "wait", self.config, "worker"))
        idle = idle_with_open_work(parked)
        self.assertFalse(idle["active"])
        self.assertEqual(idle["reason"], "no_ready_work")
        self.assertIsNone(holder_only(store, item, parked, writer_roles={"worker"}))

        queues = self.project.kernel_queues
        now = dt.datetime.now(dt.timezone.utc)
        delivery = (now + dt.timedelta(minutes=5)).isoformat()
        message = queues.append("notices", {"body": "Recheck"}, "operator", deliver_at=delivery)
        with (patch.object(daemon_runtime.time, "time", return_value=now.timestamp()),
              patch.object(daemon_runtime.time, "monotonic", return_value=1000),
              patch("mizu.probes.next_deadline", return_value=None),
              patch.object(daemon_runtime, "vcs_poll_enabled", return_value=False)):
            self.assertAlmostEqual(daemon_runtime._wake_deadline(
                self.config, self.project, self.project.name, "worker", 0), 1300)
        self.assertFalse(should_run(self.project, parked, role_name="worker"))
        with patch("mizu.kernel.queues.clock", return_value=delivery):
            self.assertTrue(should_run(self.project, parked, role_name="worker"))
            self.assertEqual(engine.run(self.project, "worker", event_trigger=True)["status"], "completed")
            self.assertTrue(queues.delivered("notices", message["seq"], "role:worker"))
            self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name="worker"))
        self.assertEqual(openings, [[], [], [message["id"]]])
        self.assertEqual(store.get(item["id"]), item)

    def test_accepted_message_between_read_and_finish_survives_restart(self):
        from mizu.project import Project
        role = "role:worker"
        notices = dataclasses.replace(self.config.queues["notices"], independent_delivery=True,
                                      write=(role, "operator", "host"))
        config = dataclasses.replace(self.config, queues={**self.config.queues, "notices": notices})
        self.quiet_baseline()
        project = Project(config, self.project.name)
        queues = project.kernel_queues
        future = queues.append("notices", {"body": "later"}, role, deliver_at="2099-01-01T00:00:00Z")
        self.assertFalse(queues.due("notices", role))
        openings, arrived = [], []

        def finish_wait(ctx, prompt, *_):
            openings.append([m["id"] for row in json.loads(prompt).get("queues", []) for m in row["messages"]])
            if not arrived:
                arrived.append(queues.append("notices", {"body": "due"}, role, deliver_at="2000-01-01T00:00:00Z"))
            self.finish(ctx, "wait", state=ctx.snapshot["state"])

        engine = Engine(config, driver=ScriptDriver(finish_wait))
        self.assertEqual(engine.run(project, "worker")["status"], "completed")
        due, = arrived
        self.assertFalse(queues.delivered("notices", due["seq"], role))
        self.assertTrue(should_run(project, project.snapshots.get(), role_name="worker"))
        project = Project(config, project.name)
        self.assertTrue(should_run(project, project.snapshots.get(), role_name="worker"))
        self.assertEqual(engine.run(project, "worker", event_trigger=True)["status"], "completed")
        self.assertEqual(openings, [[], [due["id"]]])
        self.assertTrue(queues.delivered("notices", due["seq"], role))
        self.assertFalse(queues.delivered("notices", future["seq"], role))
        self.assertFalse(should_run(project, project.snapshots.get(), role_name="worker"))

    def test_finish_inventory_uses_api_bound_not_smaller_prompt_page(self):
        self.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, work_items_prompt=1))
        self.project.config = self.config
        self.ready("first ready")
        self.ready("second ready")
        ctx = self.context()
        self.assertTrue(self.finish(ctx, "wait")["sealed"])
        # Two rows are beyond the one-row prompt display but inside the bounded
        # API page; the finish fact records the whole inventory.
        self.assertEqual(ctx.finish_ready_inventory["total"], 2)
        self.assertEqual(ctx.finish_ready_inventory["status"], "observed")

    def test_other_role_held_work_does_not_block_writer(self):
        item = self.ready("other holder")
        self.project.work_items.transition(item["id"], expected_rev=1, actor="reviewer", status="doing")
        self.assertTrue(self.finish(self.context())["sealed"])

    def test_unknown_incomplete_truncated_and_unreadable_inventory_record_unknown(self):
        store = self.project.work_items
        page = store.page_ready(role_name="worker")
        for bad in ({**page, "coverage_complete": False},
                    {**page, "truncated": True}, {**page, "total": None},
                    {**page, "items": [], "total": 1}, {**page, "signature": None}, {}):
            with self.subTest(page=bad), patch.object(store, "page_ready", return_value=bad):
                ctx = self.context()
                self.assertTrue(self.finish(ctx)["sealed"])
                self.assertIsNone(ctx.finish_ready_work)
                self.assertEqual(ctx.finish_ready_inventory, {"status": "unknown"})
        for error in (Denied, Busy, LimitExceeded, OSError):
            with self.subTest(error=error), patch.object(store, "page_ready", side_effect=error("fixture")):
                ctx = self.context()
                self.assertTrue(self.finish(ctx)["sealed"])
                self.assertIsNone(ctx.finish_ready_work)
                self.assertEqual(ctx.finish_ready_inventory, {"status": "unknown"})
        # The finish scan uses the bounded page API maximum, not the smaller
        # prompt display setting; a real 101-row ready set is incomplete.
        from mizu.work_items import MAX_OPEN_PAGE_ROWS
        self.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, work_items_prompt=1))
        self.project.config = self.config
        for index in range(MAX_OPEN_PAGE_ROWS + 1):
            self.ready(f"overflow-{index}")
        ctx = self.context()
        self.assertTrue(self.finish(ctx)["sealed"])
        self.assertEqual(ctx.finish_ready_inventory, {"status": "unknown"})

    def test_next_step_handoff_permits_ready_work_without_progress_gate(self):
        from mizu.runtime import _writer_next_task
        self.ready("handoff")
        def run(ctx, *_):
            (ctx.workspace / "new.py").write_text("VALUE = 1\n")
            self.finish(ctx, "continue")
        self.assertEqual(Engine(self.config, driver=ScriptDriver(run)).run(
            self.project, "worker")["status"], "completed")
        snapshot = self.project.snapshots.get()
        self.assertEqual(_writer_next_task(self.project, snapshot, "worker"), "Inspect the remaining work")
        self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
        # Repeating the exact step remains a valid handoff even after more code changes.
        ctx = self.context()
        (ctx.workspace / "new.py").write_text("VALUE = 2\n")
        self.assertTrue(self.finish(ctx, "continue")["sealed"])

    def test_historical_conversions_validate_but_never_authorize_ready_only_timers(self):
        from mizu.runtime import _progress_record
        from mizu.snapshot import PROGRESS_SIGNALS, validate_progress
        self.config.roles["worker"] = dataclasses.replace(self.config.roles["worker"], on_change=True)
        self.ready("historical ready")
        base = self.project.snapshots.get()
        signature = self.project.work_items.page_ready(role_name="worker")["signature"]
        for schema, kind, reason in (
                (6, "ci", "ready_work_with_pending_structured_wait"),
                (7, None, "ready_work_without_proven_structured_wait")):
            conversion = {"status": "converted", "reason": reason, "wait_kind": kind,
                          "backoff_seconds": 300}
            progress = _progress_record(
                base, "worker", self.config.limits.progress_signals,
                {name: False for name in PROGRESS_SIGNALS}, "wait", ready_work=True,
                ready_work_signature=signature, wait_resolution_tokens=[])
            progress.update(schema=schema, wait_conversion=conversion)
            self.assertEqual(validate_progress(progress)["schema"], schema)
            with self.assertRaises(Denied):
                validate_progress({**progress, "wait_conversion": {**conversion, "backoff_seconds": 0}})
            snapshot = self.project.snapshots.create(
                self.project.snapshots.capture_files(self.project.workspace), goal=self.project.goal,
                state="Historical parked wait", run=None, outcome="wait", summary="Old snapshot",
                wake_at=4102444800, 
                wake_generation=self.project.control()["wake_generation"], progress=progress)
            self.project.snapshots.publish(snapshot)
            due = dt.datetime.fromisoformat(progress["recorded_at"]).timestamp() + 301
            self.assertFalse(should_run(self.project, snapshot, role_name="worker", current_time=due))
            for live in (True, False, None):
                with patch("mizu.work_readiness._writer_wait_sources", return_value=live):
                    self.assertFalse(_progress_self_admits(snapshot, self.config, "worker", due))
                    self.assertFalse(should_run(self.project, snapshot, role_name="worker", current_time=due))
