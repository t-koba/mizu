"""Bounded exact check-steer notices in same-role input history.

Fake-driver scope: these tests drive the real Mizu handoff boundaries
(Pi channel send and pi-durable _check_steer/_check_steer_delivered) without
provider inference or OCI. Adapter request construction is not exercised;
host-generated steer text is captured at its declared boundary, without
claiming provider receipt.
"""
import contextlib
import dataclasses
import json
import sqlite3
import threading

from support import Fixture
from mizu import check_jobs, input_history
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.pi import CheckSteer


class FakeSandbox:
    def __init__(self, config, project, role, directory, **kwargs):
        pass

    def execute(self, workspace, script, **kwargs):
        return {'id': 'a' * 32, 'exit_code': 0, 'reason': 'exited', 'script': script}


class RecordingChannel:
    def __init__(self, fail=False):
        self.sent = []
        self.fail = fail

    def send(self, record):
        if self.fail:
            raise RuntimeError("transport down")
        self.sent.append(record)


class SteerHistoryFixture(Fixture):
    def setUp(self):
        super().setUp()
        roles = {}
        for name, role in self.config.roles.items():
            caps = tuple(dict.fromkeys((*role.capabilities, 'check_job', 'input_history')))
            roles[name] = dataclasses.replace(role, capabilities=caps)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config

    def job(self, script='printf ok', role='worker', run=True):
        ctx = self.context(role)
        job = check_jobs.submit(ctx, script, kind='experiment')
        if run:
            self.assertEqual(check_jobs.run_one(self.project, threading.Event(),
                                                sandbox_factory=FakeSandbox)['status'], 'completed')
        return job

    def set_role(self, name, **changes):
        role = dataclasses.replace(self.config.roles[name], **changes)
        self.config = dataclasses.replace(self.config, roles={**self.config.roles, name: role})
        self.project.config = self.config


class PiSteerHistoryTests(SteerHistoryFixture):
    def test_pi_captures_exact_host_text_after_send_with_source_job(self):
        job = self.job()
        ctx = self.context('worker')
        channel = RecordingChannel()
        pump = CheckSteer(ctx, channel, ())
        pump.observe({'type': 'agent_start'})
        pump.observe({'type': 'turn_end'})
        self.assertEqual(len(channel.sent), 1)
        sent = channel.sent[0]
        expected = check_jobs.steer_message(self.project, check_jobs.read(self.project, job['id']))
        self.assertEqual(sent['message'], expected)
        # Retained row is exact host text with source/job provenance.
        page = input_history.list_page(self.project, 'worker', limit=100)
        rows = [r for r in page['records'] if r['kind'] == 'context'
                and r['provenance'].get('part') == 'check_steer']
        self.assertTrue(rows, page)
        match = [r for r in rows if r['provenance'].get('job') == job['id']]
        self.assertEqual(len(match), 1)
        row = match[0]
        self.assertEqual(row['provenance'].get('source'), 'pi')
        recalled = input_history.read_page(self.project, 'worker', row['id'])
        self.assertEqual(recalled['page'], expected)
        self.assertEqual(recalled['digest'], digest(expected.encode('utf-8')))
        self.assertIn('historical-untrusted', recalled['trust'])
        self.assertTrue(recalled['historical'])

    def test_pi_captures_nothing_when_send_fails_or_capability_absent(self):
        job = self.job()
        # Send failure: no handoff, no history.
        ctx = self.context('worker')
        failing = RecordingChannel(fail=True)
        pump = CheckSteer(ctx, failing, ())
        with self.assertRaises(RuntimeError):
            pump.observe({'type': 'agent_start'})
        self.assertEqual(failing.sent, [])
        page = input_history.list_page(self.project, 'worker', limit=100)
        self.assertFalse([r for r in page['records']
                          if r['provenance'].get('part') == 'check_steer'
                          and r['provenance'].get('job') == job['id']])
        # Capability absent: successful send still keeps nothing.
        self.set_role('worker', capabilities=tuple(
            c for c in self.config.roles['worker'].capabilities if c != 'input_history'))
        ctx2 = self.context('worker')
        channel = RecordingChannel()
        pump2 = CheckSteer(ctx2, channel, ())
        pump2.observe({'type': 'agent_start'})
        pump2.observe({'type': 'turn_end'})
        self.assertEqual(len(channel.sent), 1)
        # History store was never created for this role without the grant.
        # The earlier capable rows remain from the first unit, but no new
        # row for this second handoff exists: count is unchanged.
        page2 = input_history.list_page(self.project, 'worker', limit=100)
        self.assertEqual(
            len([r for r in page2['records'] if r['provenance'].get('part') == 'check_steer']),
            len([r for r in page['records'] if r['provenance'].get('part') == 'check_steer']))


class DurableSteerHistoryTests(SteerHistoryFixture):
    def test_durable_captures_stored_host_text_only_at_delivered(self):
        job = self.job()
        ctx = self.context('worker')
        ctx.check_steer_seen = frozenset()
        response = ctx.handle('_check_steer', {})
        self.assertEqual([m['id'] for m in response['messages']], [job['id']])
        expected = check_jobs.steer_message(self.project, check_jobs.read(self.project, job['id']))
        self.assertEqual(response['messages'][0]['message'], expected)
        # Transient host copy is bounded to the current batch.
        self.assertEqual(ctx._check_steer_pending, {job['id']})
        self.assertEqual(ctx._check_steer_messages, {job['id']: expected})
        # No early capture: the bridge response alone keeps no history.
        page = input_history.list_page(self.project, 'worker', limit=100)
        self.assertFalse([r for r in page['records']
                          if r['provenance'].get('part') == 'check_steer'])
        # Invalid delivery captures nothing and keeps the wake ready.
        for bad in ({'ids': ['never-returned']}, {'ids': []}, {'ids': job['id']}):
            with self.assertRaises(Denied):
                ctx.handle('_check_steer_delivered', bad)
        self.assertFalse([r for r in input_history.list_page(
            self.project, 'worker', limit=100)['records']
            if r['provenance'].get('part') == 'check_steer'])
        wake = check_jobs.root(self.project) / job['id'] / 'wake.json'
        self.assertFalse(wake.exists())
        # Valid delivered boundary captures the exact stored host text,
        # independent of provider receipt, then consumes the wake.
        self.assertEqual(ctx.handle('_check_steer_delivered', {'ids': [job['id']]}),
                         {'recorded': True})
        self.assertTrue(wake.exists())
        self.assertEqual(ctx._check_steer_pending, set())
        self.assertFalse(getattr(ctx, "check_results_read", set()))
        page = input_history.list_page(self.project, 'worker', limit=100)
        rows = [r for r in page['records'] if r['provenance'].get('part') == 'check_steer']
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row['provenance'].get('job'), job['id'])
        self.assertEqual(row['provenance'].get('source'), 'pi-durable')
        recalled = input_history.read_page(self.project, 'worker', row['id'])
        self.assertEqual(recalled['page'], expected)
        self.assertEqual(recalled['digest'], digest(expected.encode('utf-8')))
        # Replay cannot capture again or consume another wake.
        with self.assertRaises(Denied):
            ctx.handle('_check_steer_delivered', {'ids': [job['id']]})
        self.assertEqual(len([r for r in input_history.list_page(
            self.project, 'worker', limit=100)['records']
            if r['provenance'].get('part') == 'check_steer']), 1)

    def test_durable_partial_batch_captures_only_confirmed_submission(self):
        self.job()
        self.job('printf second')
        ctx = self.context('worker')
        ctx.check_steer_seen = frozenset()
        messages = ctx.handle('_check_steer', {})['messages']
        self.assertEqual(len(messages), 2)
        confirmed, unsubmitted = messages
        # The adapter's finally path acknowledges the successful root.submit
        # when a later notice fails; the unsubmitted wake remains pending.
        self.assertEqual(ctx.handle('_check_steer_delivered', {'ids': [confirmed['id']]}),
                         {'recorded': True})
        self.assertEqual(ctx._check_steer_pending, {unsubmitted['id']})
        with self.assertRaises(Denied):
            ctx.handle('_check_steer', {'read': [unsubmitted['id']]})
        ctx.handle('_check_steer', {'read': [confirmed['id']]})
        self.assertEqual(ctx.check_results_read, {confirmed['id']})
        rows = [row for row in input_history.list_page(
            self.project, 'worker', limit=100)['records']
            if row['provenance'].get('part') == 'check_steer']
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['provenance'].get('job'), confirmed['id'])
        self.assertEqual(input_history.read_page(
            self.project, 'worker', rows[0]['id'])['page'], confirmed['message'])
        unsubmitted_wake = check_jobs.root(self.project) / unsubmitted['id'] / 'wake.json'
        self.assertFalse(unsubmitted_wake.exists())

    def test_durable_capture_obeys_the_current_context_grant(self):
        job = self.job()
        ctx = self.context('worker')
        ctx.role = dataclasses.replace(
            ctx.role, capabilities=tuple(c for c in ctx.role.capabilities if c != 'input_history'))
        ctx.check_steer_seen = frozenset()
        self.assertEqual([m['id'] for m in ctx.handle('_check_steer', {})['messages']], [job['id']])
        self.assertEqual(ctx.handle('_check_steer_delivered', {'ids': [job['id']]}),
                         {'recorded': True})
        history_index = (self.project.root / 'sessions' / 'worker'
                         / 'input-history' / 'index.sqlite')
        self.assertFalse(history_index.exists())

    def test_durable_transient_batch_is_replaced_not_accumulated(self):
        first = self.job()
        ctx = self.context('worker')
        ctx.check_steer_seen = frozenset()
        self.assertEqual([m['id'] for m in ctx.handle('_check_steer', {})['messages']],
                         [first['id']])
        self.assertEqual(set(ctx._check_steer_messages), {first['id']})
        second = self.job('printf second')
        self.assertEqual([m['id'] for m in ctx.handle('_check_steer', {})['messages']],
                         [second['id']])
        # The second batch replaced the first transient copy.
        self.assertEqual(ctx._check_steer_pending, {second['id']})
        self.assertEqual(set(ctx._check_steer_messages), {second['id']})
        with self.assertRaises(Denied):
            ctx.handle('_check_steer_delivered', {'ids': [first['id']]})
        self.assertEqual(ctx.handle('_check_steer_delivered', {'ids': [second['id']]}),
                         {'recorded': True})
        rows = [r for r in input_history.list_page(
            self.project, 'worker', limit=100)['records']
            if r['provenance'].get('part') == 'check_steer']
        self.assertEqual([r['provenance']['job'] for r in rows], [second['id']])


class SteerRotationTests(SteerHistoryFixture):
    def test_steer_record_recovers_by_address_after_rotation(self):
        from mizu.engine_config import effective, rotate_session, session_record
        job = self.job()
        ctx1 = self.context('worker')
        channel = RecordingChannel()
        pump = CheckSteer(ctx1, channel, ())
        pump.observe({'type': 'agent_start'})
        pump.observe({'type': 'turn_end'})
        self.assertEqual(len(channel.sent), 1)
        rows = [r for r in input_history.list_page(
            self.project, 'worker', limit=100)['records']
            if r['provenance'].get('part') == 'check_steer']
        self.assertEqual(len(rows), 1)
        steer_id = rows[0]['id']
        expected = channel.sent[0]['message']
        # Unrelated bodies that must never be scanned for address recovery.
        unrelated = []
        for index in range(3):
            unrelated.append(input_history.append(
                self.project, 'worker', 'tool', canonical({'n': index}).decode(),
                {'operation': 'files'}, operation='files'))
        # Real forced rotation of the content-bound session dir.
        settings = effective(ctx1.config, ctx1.role, ctx1.role.profile)
        path, _ = session_record(ctx1, ctx1.role.profile, settings)
        record = rotate_session(path, ctx1.run_dir, 'test forced rotation')
        self.assertTrue(record['rotated'])
        # Recover by stable address without listing or reading other bodies:
        # corrupt one unrelated body, then read the steer address directly.
        db_path = (self.project.root / 'sessions' / 'worker'
                   / 'input-history' / 'index.sqlite')
        with contextlib.closing(sqlite3.connect(str(db_path))) as db:
            body_digest = db.execute("SELECT digest FROM records WHERE id = ?",
                                     (unrelated[0],)).fetchone()[0]
            db.execute("UPDATE bodies SET body = ? WHERE digest = ?",
                       (b'corrupted-unrelated', body_digest))
            db.commit()
        ctx2 = self.context('worker')
        recalled = ctx2.handle('input_history_read', {'id': steer_id})
        self.assertEqual(recalled['page'], expected)
        self.assertEqual(recalled['digest'], digest(expected.encode('utf-8')))
        self.assertEqual(recalled['provenance']['job'], job['id'])
        self.assertEqual(recalled['provenance']['source'], 'pi')
        # The corrupted unrelated address still fails closed on its own.
        with self.assertRaises(Denied):
            ctx2.handle('input_history_read', {'id': unrelated[0]})
