"""Opt-in single-child async delegation: start, join and in-process handback."""
import dataclasses
import json
import os
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from support import Fixture, bind_delegation_fixture
from mizu import delegation_async, platform
from mizu.engine_channel import Channel
from mizu.admission import role_exclusion
from mizu.delegation_jobs import DelegationJobs, digest
from mizu.errors import Busy, Denied
from mizu.fs import lock, lock_timeout
from mizu.config import load
from mizu.platform import current_pipe_poll_interval
from mizu.project import Project
from mizu.protocol import tool_definitions
from mizu.runtime import Engine, slot


def _configured(fixture):
    roles = dict(fixture.config.roles)
    worker = dataclasses.replace(roles['worker'], tools_per_run=2000,
                                 capabilities=(*roles['worker'].capabilities,
                                               'delegate', 'delegate_join'))
    helper = dataclasses.replace(roles['searcher'], name='helper', child_modes=('delegate',),
                                 capabilities=('files', 'read', 'edit', 'finish'))
    return dataclasses.replace(fixture.config,
                               roles={**roles, 'worker': worker, 'helper': helper})


class _Driver:
    requires_sandbox = False

    def __init__(self, work):
        self.work = work

    def execute(self, context, prompt, *, profile=None):
        self.work(context, prompt, profile)
        if context.finished is None:
            seal = {'summary': 'Child sealed'} if context.role.name != 'worker' else {
                'outcome': 'wait', 'summary': 'Parent sealed', 'state': 'done', 'wait_seconds': 1}
            context.handle('finish', seal)
        return {'requests': context.request_count, 'profile': profile or context.role.profile}


def _join_until_terminal(ctx, job_id):
    for _ in range(150):
        result = ctx.handle('delegate_join', {'job_id': job_id})
        if 'result_available' not in result:
            return result
        time.sleep(.02)
    raise AssertionError('async delegation did not hand back')


class AsyncDelegationTests(Fixture):
    def setUp(self):
        super().setUp()
        self.config = _configured(self)
        self.task = 'Implement the focused slice'

    def run_parent(self, work):
        return Engine(self.config, driver=_Driver(work)).run(self.project, 'worker')

    def test_default_delegate_is_unchanged_and_creates_no_job_ledger(self):
        seen = {}
        path = self.project.root / 'delegation-jobs'

        def work(ctx, *_):
            if ctx.role.name == 'worker':
                seen['before'] = path.exists()
                seen['result'] = ctx.handle("child", {"mode": "delegate", 'roles': ['helper'], 'request': self.task})
                seen['after'] = path.exists()
            else:
                seen['finish'] = ctx.finished is None
                ctx.handle('finish', {"summary": 'Sync child done'})

        result = self.run_parent(work)
        self.assertEqual(result['status'], 'completed')
        self.assertFalse(seen['before'])
        self.assertFalse(seen['after'])
        self.assertEqual(seen['result']['answer'], 'Sync child done')
        self.assertEqual(seen['result']['role'], 'helper')
        self.assertTrue(seen['finish'])

    def enable_child_results(self):
        self.file.write_text(self.file.read_text().replace(
            '[roles.worker]', '[roles.worker]\nchild_queue = "results"') +
            '\n[queues.results]\nwrite = ["host"]\nread = ["role:worker"]\n')
        self.config = load(self.file)
        self.config = _configured(self)
        self.replace_project(self.config)

    def test_child_results_are_private_to_the_configured_caller_route(self):
        self.enable_child_results()
        store = self.project.kernel_queues
        results = []

        def work(ctx, *_):
            if ctx.role.name == 'consult':
                raise Denied('private error')
            if ctx.role.name == 'helper':
                ctx.handle('finish', {"summary": 'answer'})
                return
            results.extend(ctx.handle("child", {"mode": "consult", 'roles': ['consult'], 'request': 'private'})['answers'])
            args = {'roles': ['helper'], 'request': self.task}
            results.append(ctx.handle("child", {"mode": "delegate", **args}))
            job = ctx.handle("child", dict(args, mode="delegate", async_mode=True))
            results.append(_join_until_terminal(ctx, job['id']))
            ctx.handle('delegate_join', {'job_id': job['id']})
            for _ in range(100):
                rows = store.pending('results', 'role:worker')['messages']
                if len(rows) >= 3:
                    break
                time.sleep(.01)
            self.assertEqual(len(rows), 3)
            for i, (row, result) in enumerate(zip(rows, results)):
                expected = {key: result[key] for key in ('run', 'role', 'snapshot')}
                expected.update(parent_run=ctx.run_dir.name, status='completed' if i else 'interrupted')
                if i:
                    expected['summary'] = 'answer'
                if i == 2:
                    expected['job_id'] = job['id']
                self.assertEqual(row['author'], 'host')
                self.assertEqual(row['body'], expected)

        self.assertEqual(self.run_parent(work)['status'], 'completed')

    def test_child_summary_never_crosses_a_queue_reader_mismatch(self):
        self.enable_child_results()
        route = dataclasses.replace(self.config.queues['results'], read=('role:reviewer',))
        self.replace_project(dataclasses.replace(self.config, queues={**self.config.queues, 'results': route}))

        def work(ctx, *_):
            if ctx.role.name == 'worker':
                reply = ctx.handle('child', {'mode': 'delegate', 'roles': ['helper'], 'request': self.task})
                self.assertEqual(reply['answer'], 'Child sealed')

        self.run_parent(work)
        self.assertFalse(self.project.kernel_queues.pending('results', 'role:reviewer')['messages'])

    def test_async_mode_without_parent_delegate_join_is_denied_before_reservation(self):
        roles = dict(self.config.roles)
        worker = roles['worker']
        self.config = dataclasses.replace(self.config, roles={
            **roles, 'worker': dataclasses.replace(
                worker, capabilities=tuple(c for c in worker.capabilities if c != 'delegate_join'))})
        ledger = self.project.root / 'delegation-jobs'
        seen = {}

        def work(ctx, *_):
            if ctx.role.name != 'worker':
                return
            seen['capabilities'] = ctx.role.capabilities
            seen['before'] = ledger.exists()
            with self.assertRaisesRegex(Denied, 'async_mode'):
                ctx.handle("child", {"mode": "delegate", 'roles': ['helper'], 'request': self.task,
                                        'async_mode': True})
            seen['after'] = ledger.exists()
            seen['view'] = ctx._reservation_view

        result = self.run_parent(work)
        self.assertEqual(result['status'], 'completed')
        self.assertIn('delegate', seen['capabilities'])
        self.assertNotIn('delegate_join', seen['capabilities'])
        self.assertFalse(seen['before'])
        self.assertFalse(seen['after'])
        self.assertIsNone(seen['view'])
        self.assertIsNone(DelegationJobs.existing_reservation(self.project.root))

    def test_async_start_is_prompt_join_is_pending_then_exact_and_idempotent(self):
        started, release = threading.Event(), threading.Event()
        self.task = "調" * 8000
        answer = "\x01" * 12000
        seen = {}
        script = self.project.workspace / 'script'
        script.write_bytes(b'aaa old')
        script.chmod(0o755)

        def work(ctx, *_):
            if ctx.role.name == 'helper':
                # Exercise handback with a registered native channel, not just
                # an empty proof inventory. On Windows the leader exits first
                # and leaves another process in the private Job Object.
                script_body = "pass"
                if platform.IS_WINDOWS:
                    script_body = ("import subprocess, sys; subprocess.Popen("
                                   "[sys.executable, '-c', 'import time; time.sleep(15)'])")
                channel = Channel(ctx, [sys.executable, '-c', script_body], dict(os.environ),
                                  str(ctx.run_dir), 'child')
                try:
                    self.assertEqual(channel.process.wait(timeout=5), 0)
                    if platform.IS_WINDOWS:
                        self.assertFalse(platform.process_group_absent(channel.process))
                finally:
                    channel.close()
                started.set()
                seen['child_run'] = ctx.run_dir.name
                names = {tool['name'] for tool in tool_definitions(ctx.role.capabilities)}
                self.assertIn('mizu_edit', names)
                self.assertNotIn('mizu_exec', names)
                before = ctx.handle('read', {'path': 'script'})
                edit = dict(path='script', content_id=before['content_id'], match='old', replacement='new')
                with self.assertRaisesRegex(Denied, 'exactly once'):
                    ctx.handle('edit', dict(edit, match='aa'))
                seen['edit'] = ctx.handle('edit', edit)
                with self.assertRaisesRegex(Denied, 'changed'):
                    ctx.handle('edit', edit)
                if not release.wait(5):
                    raise AssertionError('child release timed out')
                ctx.handle('finish', {"summary": answer})
                return
            began = time.monotonic()
            seen['snapshot'] = ctx.snapshot['id']
            accepted = ctx.handle("child", {"mode": "delegate", 'roles': ['helper'], 'request': self.task,
                                               'async_mode': True})
            seen['elapsed'] = time.monotonic() - began
            seen['accepted'] = accepted
            self.assertTrue(started.wait(5))
            seen['pending'] = ctx.handle('delegate_join', {'job_id': accepted['id']})
            release.set()
            activity = ctx.activity_summary()["exclusive_seconds"]
            self.assertIn("tool:delegate_join", activity)
            self.assertNotIn("join:delegate", activity)
            for key in ('result', 'again'):
                page = _join_until_terminal(ctx, accepted['id'])
                chunks = [page['page']]
                while page['next_offset'] is not None:
                    page = ctx.handle('result_read', {'cursor': page['cursor'], 'offset': page['next_offset']})
                    chunks.append(page['page'])
                seen[key] = json.loads(''.join(chunks))

        result = self.run_parent(work)
        self.assertEqual(result['status'], 'completed')
        accepted = seen['accepted']
        self.assertEqual(set(accepted), {'id', 'status', 'reserved', 'run'})
        self.assertEqual(len(accepted['id']), 64)
        self.assertEqual(accepted['run'], seen['child_run'])
        self.assertLess(seen['elapsed'], 1.0)
        self.assertEqual(set(seen['pending']),
                         {'id', 'status', 'reserved', 'result_available', 'run'})
        self.assertEqual(seen['pending']['status'], 'running')
        self.assertEqual(seen['pending']['run'], seen['child_run'])
        self.assertNotIn('answer', seen['pending'])
        self.assertEqual(seen['result'], seen['again'])
        self.assertEqual(script.read_bytes(), b'aaa new')
        self.assertEqual(seen['edit']['content_id'], digest(script.read_bytes()))
        if os.name == 'posix':
            self.assertEqual(script.stat().st_mode & 0o7777, 0o755)
        self.assertEqual(seen['result']['answer'], answer)
        self.assertNotIn(self.task, seen['result'].values())
        self.assertEqual(seen['result']['role'], 'helper')
        self.assertEqual(seen['result']['snapshot'], seen['snapshot'])
        store = DelegationJobs(self.project.root)
        self.assertIsNone(store.reservation())
        self.assertEqual(store.status('worker', accepted['id'])['status'], 'terminal')

    def test_unit_keys_retire_with_the_result_not_the_workspace(self):
        jobs = []
        def work(ctx, *_):
            if ctx.role.name != 'worker':
                if len(jobs) == 1:
                    raise Denied("child interrupted")
                return
            args = {'roles': ['helper'], 'request': self.task, 'async_mode': True}
            job = ctx.handle("child", {"mode": "delegate", **args})
            self.assertNotIn(job['id'], jobs)
            result = _join_until_terminal(ctx, job['id'])
            view = DelegationJobs(self.project.root).status("worker", job["id"])
            self.assertEqual(view["execution"], "failed" if len(jobs) == 1 else "succeeded")
            self.assertEqual(ctx.handle("child", {"mode": "delegate", **args}), result)
            if jobs:
                with self.assertRaises(Denied):
                    ctx.handle('delegate_join', {'job_id': jobs[-1]})
            jobs.append(job['id'])

        with patch('mizu.delegation_jobs.MAX_JOBS', 2):
            for _ in range(3):
                self.run_parent(work)
        self.assertEqual(len(jobs), 3)

    def test_selector_retry_cannot_replay_an_evicted_start(self):
        args = {'roles': ['helper'], 'request': self.task, 'async_mode': True}
        jobs = []

        def work(ctx, *_):
            if ctx.role.name != 'worker':
                return
            job = ctx.handle("child", {"mode": "delegate", **args})
            jobs.append(job['id'])
            _join_until_terminal(ctx, job['id'])
            if len(jobs) == 2:
                raise Denied('peer stopped before publication')
            stack = execute.call_args.args[1]
            release = stack.close
            def race():
                release()
                # A peer can replace the retained answer without changing head.
                with self.assertRaisesRegex(Denied, 'peer stopped'):
                    self.run_parent(work)
            with patch.object(stack, "close", race):
                engine._selection_retry_wait(ctx, self.project, stack, ctx.role, 'worker', 0)
            with self.assertRaises(Denied):
                ctx.handle("child", {"mode": "delegate", **args})

        engine = Engine(self.config, driver=_Driver(work))
        with patch.object(engine, '_execute_loop', wraps=engine._execute_loop) as execute:
            engine.run(self.project, 'worker')
        self.assertEqual(len(set(jobs)), 2)

    def test_child_shares_spend_and_runtime_policy_but_not_collaboration_tools(self):
        self.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, lock_timeout_seconds=7, pipe_poll_interval_ms=17))
        seen = {}

        def work(ctx, *_):
            if ctx.role.name == 'helper':
                seen['policy'] = lock_timeout(), current_pipe_poll_interval()
                seen['spend_child'] = ctx._spend
                seen['tools'] = [tool['name'] for tool in tool_definitions(ctx.role.capabilities)]
                seen['child_injection'] = ctx.request_child
                ctx.handle('finish', {"summary": 'Child'})
                return
            accepted = ctx.handle("child", {"mode": "delegate", 'roles': ['helper'], 'request': self.task,
                                               'async_mode': True})
            seen['spend_parent'] = ctx._spend
            seen['result'] = _join_until_terminal(ctx, accepted['id'])

        self.run_parent(work)
        self.assertEqual(seen['policy'], (7, 0.017))
        self.assertIs(seen['spend_child'], seen['spend_parent'])
        self.assertNotIn('mizu_child', seen['tools'])
        self.assertNotIn('mizu_delegate_join', seen['tools'])
        self.assertIsNone(seen['child_injection'])

    def test_nonterminal_retry_from_fresh_owner_context_keeps_one_child_and_fence(self):
        """A new owner view cannot relaunch or unfence a still-running child."""
        self.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, parallel_runs=2))
        count = []
        release = threading.Event()
        child_started = threading.Event()

        def work(ctx, *_):
            if ctx.role.name == 'helper':
                count.append(ctx.run_dir.name)
                child_started.set()
                release.wait(5)
                ctx.handle('finish', {"summary": 'Child'})
                return
            snap = ctx.snapshot
            args = {"mode": "delegate", 'roles': ['helper'], 'request': self.task, 'async_mode': True}
            # Admission contention cannot consume the one start or fence the parent.
            with slot(self.config), self.assertRaises(Busy):
                ctx.handle('child', args)
            self.assertIsNone(ctx._reservation_view)
            accepted = ctx.handle('child', args)
            self.assertTrue(child_started.wait(5))
            with self.assertRaises(Busy), slot(self.config):
                pass
            # Model a restarted owner: a fresh context with only the durable
            # reservation projection, while the original child is nonterminal.
            fresh = self.context(reservation_view=DelegationJobs.reservation_projection(
                self.project.root))
            retry = delegation_async.start(Engine(self.config), fresh, ctx.run_dir.name, 'helper',
                                           self.task, snap)
            self.assertEqual(retry['id'], accepted['id'])
            self.assertEqual(retry['run'], count[0])
            self.assertFalse(retry.get('result_available', False))
            # The child's helper-role exclusion fence is still held.
            with self.assertRaises(Busy):
                with lock(role_exclusion(self.project.root, 'helper'), blocking=False):
                    pass
            self.assertEqual(count, [accepted['run']])
            self.assertIsNotNone(DelegationJobs(self.project.root).reservation())
            release.set()
            result = _join_until_terminal(ctx, accepted['id'])
            self.assertEqual(result['answer'], 'Child')
            self.assertEqual(result['run'], count[0])
            with slot(self.config):  # The caller is still active; the child has released its slot.
                pass

        self.run_parent(work)
        self.assertEqual(len(count), 1)
        self.assertIsNone(DelegationJobs(self.project.root).reservation())
        # Handback releases the helper-role fence.
        with lock(role_exclusion(self.project.root, 'helper'), blocking=False):
            pass

    def test_process_loss_keeps_reservation_and_never_relaunches(self):
        """A killed owner leaves the durable claim held and join stays pending."""
        source = self.file.read_text().splitlines()
        in_worker = False
        for index, line in enumerate(source):
            if line.startswith('['):
                in_worker = line.strip() == '[roles.worker]'
            if in_worker and line.startswith('capabilities = '):
                grants = json.loads(line.split('=', 1)[1].strip())
                source[index] = 'capabilities = ' + json.dumps(
                    [*grants, 'delegate', 'delegate_join'])
            if in_worker and line.startswith('# tools_per_run'):
                source[index] = 'tools_per_run = 2000'
        config_file = self.root / 'config' / 'process-loss.toml'
        config_file.write_text('\n'.join(source) + '''
[roles.helper]
child_modes = ["delegate"]
profile = "alternate"
policy = ["policies/shared.md", "policies/searcher.md"]
workspace = "read"
capabilities = ["files", "read", "finish"]
''')
        config = load(config_file)
        project = Project(config, 'sample')
        marker = self.root / 'process-loss-markers'
        marker.mkdir()
        child = '''
import json, sys, time
from pathlib import Path
from mizu.config import load
from mizu.project import Project
from mizu.runtime import Engine

config_file, marker_dir = sys.argv[1], Path(sys.argv[2])
config = load(Path(config_file))
project = Project(config, 'sample')
task = 'Implement the focused slice'

class Driver:
    requires_sandbox = False

    def execute(self, ctx, prompt, *, profile=None):
        if ctx.role.name == 'helper':
            (marker_dir / 'child').write_text(ctx.run_dir.name)
            time.sleep(30)
            return
        accepted = ctx.handle("child", {"mode": "delegate", 'roles': ['helper'], 'request': task,
                                           'async_mode': True})
        (marker_dir / 'accepted').write_text(json.dumps({'accepted': accepted, 'parent': ctx.run_dir.name}))
        time.sleep(30)

Engine(config, driver=Driver()).run(project, 'worker')
'''
        environment = dict(os.environ)
        source_root = Path(__file__).resolve().parents[1]
        environment['PYTHONPATH'] = os.pathsep.join(
            [str(source_root / 'tests'), str(source_root / 'src')])
        process = subprocess.Popen([sys.executable, '-c', child, str(config_file), str(marker)],
                                   env=environment, stdout=subprocess.DEVNULL,
                                   stderr=subprocess.PIPE)
        try:
            for _ in range(250):
                if (marker / 'accepted').exists() and (marker / 'child').exists():
                    break
                time.sleep(.02)
            else:
                self.fail('the owner process did not start an async child')
            accepted_info = json.loads((marker / 'accepted').read_text())
            accepted = accepted_info['accepted']
            before = {path.name for path in (project.root / 'runs').iterdir()
                      if (path / 'started.json').exists()}
            process.kill()
            process.wait(timeout=10)
            store = DelegationJobs(project.root)
            reservation = store.reservation()
            self.assertIsNotNone(reservation)
            self.assertEqual(reservation['id'], accepted['id'])
            self.assertEqual(reservation['run_id'], accepted['run'])
            self.assertEqual(reservation['status'], 'running')
            after = {path.name for path in (project.root / 'runs').iterdir()
                     if (path / 'started.json').exists()}
            self.assertEqual(after, before)
            fresh = self.context('worker', reservation_view=DelegationJobs.reservation_projection(
                project.root))
            retry = delegation_async.start(Engine(config), fresh, accepted_info['parent'],
                                           'helper', 'Implement the focused slice',
                                           project.snapshots.get())
            self.assertEqual(retry['id'], accepted['id'])
            self.assertEqual(retry['run'], accepted['run'])
            pending = delegation_async.join(fresh, accepted['id'])
            self.assertFalse(pending.get('result_available', False))
            self.assertEqual(pending['status'], 'running')
            self.assertEqual(pending['run'], accepted['run'])
            self.assertEqual(after, {path.name for path in (project.root / 'runs').iterdir()
                                     if (path / 'started.json').exists()})
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
            if process.stderr is not None:
                process.stderr.close()

    def test_missing_lease_and_wrong_owner_are_typed_refusals(self):
        engine = Engine(self.config)
        ctx = self.context()
        request = {'role': 'helper', 'task': self.task, 'profile': 'fixture',
                   'source_snapshot': self.project.snapshots.get()['id'],
                   'authority_digest': 'b' * 64}
        with self.assertRaisesRegex(Denied, 'Missing admitted workspace lease'):
            engine._reserve_delegation(ctx, 'first', request)
        with self.assertRaises(Denied):
            delegation_async.join(ctx, '0' * 64)
        self.assertFalse((self.project.root / 'delegation-jobs').exists())
        store = DelegationJobs(self.project.root)
        job = store.start('worker', 'first', request)
        with self.assertRaisesRegex(Denied, 'unavailable to owner'):
            store.status('helper', job['id'])
        worker = ctx.role
        with patch.dict(self.config.roles, searcher=dataclasses.replace(worker, name='searcher')):
            with self.assertRaisesRegex(Denied, 'unavailable to owner'):
                delegation_async.join(self.context('searcher'), job['id'])
        for grant in ('delegate', 'delegate_join'):
            reduced = dataclasses.replace(worker, capabilities=tuple(
                c for c in worker.capabilities if c != grant))
            with patch.dict(self.config.roles, worker=reduced), self.assertRaises(Denied):
                ctx.dispatch('delegate_join', {'job_id': job['id']})
            with patch.object(ctx, 'role', reduced), self.assertRaises(Denied):
                ctx.handle('delegate_join', {'job_id': job['id']})
        self.assertEqual(delegation_async.join(ctx, job['id'])['status'], 'queued')

    def test_ineligible_role_does_not_spend_the_only_start(self):
        helper = self.config.roles['helper']
        self.config.roles['unsafe'] = dataclasses.replace(
            helper, name='unsafe', capabilities=(*helper.capabilities, 'driver_tools'))

        def work(ctx, *_):
            if ctx.role.name != 'worker':
                return
            runs = ctx.run_dir.parent
            before = set(runs.iterdir())
            with self.assertRaisesRegex(Denied, 'file-only'):
                ctx.handle("child", {"mode": "delegate", 'roles': ['unsafe'], 'request': self.task, 'async_mode': True})
            self.assertEqual(set(runs.iterdir()), before)
            self.assertIsNone(ctx._reservation_view)
            job = ctx.handle("child", {"mode": "delegate", 'roles': ['helper'], 'request': self.task, 'async_mode': True})
            self.assertEqual(_join_until_terminal(ctx, job['id'])['status'], 'completed')

        self.assertEqual(self.run_parent(work)['status'], 'completed')
        self.assertIsNone(DelegationJobs(self.project.root).reservation())

    def test_external_binding_before_claim_prevents_abort_handback(self):
        claim = DelegationJobs.runner_claim_inprocess
        def bind_first(store, *args, **kwargs):
            bind_delegation_fixture(store, kwargs['authority_digest'])
            return claim(store, *args, **kwargs)

        def work(ctx, *_):
            with patch.object(DelegationJobs, 'runner_claim_inprocess', bind_first), self.assertRaises(Denied):
                ctx.handle("child", {"mode": "delegate", 'roles': ['helper'], 'request': self.task, 'async_mode': True})
            job = DelegationJobs(self.project.root).reservation()
            self.assertIsNotNone(job)
            self.assertIsNotNone(job['binding'])
            self.assertIsNone(job['execution'])
            self.assertTrue((ctx.run_dir.parent / job['run_id']).is_dir())

        with self.assertRaisesRegex(Denied, 'unavailable while the workspace is reserved'):
            self.run_parent(work)

    def test_launch_error_cannot_overflow_handback_or_lose_retry_identity(self):
        def work(ctx, *_):
            args = dict(mode='delegate', roles=['helper'], request=self.task, async_mode=True)
            with patch.object(delegation_async, 'child_start', side_effect=OSError('x' * 140000)), \
                    self.assertRaises(OSError):
                ctx.handle('child', args)
            self.assertIsNone(DelegationJobs(self.project.root).reservation())
            retry = ctx.handle('child', args)
            self.assertEqual(retry['status'], 'interrupted')
            self.assertEqual(retry['role'], 'helper')
            self.assertEqual(retry['snapshot'], ctx.snapshot['id'])
            self.assertTrue(retry['error_truncated'])
            self.assertEqual(len(retry['error']), 2048)

        self.run_parent(work)

    def test_lost_thread_start_ack_cannot_run_after_failed_handback(self):
        started = []
        children = []
        start = threading.Thread.start

        def lose_ack(thread):
            start(thread)
            started.append(thread)
            raise OSError('lost start acknowledgement')

        def work(ctx, *_):
            if ctx.role.name == 'helper':
                children.append(ctx.run_dir.name)
                return
            runs = ctx.run_dir.parent
            before = set(runs.iterdir())
            with patch.object(threading.Thread, 'start', lose_ack), self.assertRaisesRegex(
                    Denied, 'thread did not start'):
                ctx.handle("child", {"mode": "delegate", 'roles': ['helper'], 'request': self.task, 'async_mode': True})
            self.assertEqual(set(runs.iterdir()), before)
            self.assertIsNone(DelegationJobs(self.project.root).reservation())
            ctx.handle('files', {})

        try:
            self.run_parent(work)
        finally:
            for thread in started:
                thread.join(5)
        self.assertEqual(len(started), 1)
        self.assertFalse(started[0].is_alive())
        self.assertFalse(children)

    def test_replaced_run_directory_keeps_the_reservation_held(self):
        self.enable_child_results()
        started = threading.Event()
        seen = {}

        def work(ctx, *_):
            if ctx.role.name == 'helper':
                seen['thread'] = threading.current_thread()
                ctx.run_dir.rename(ctx.run_dir.with_suffix('.original'))
                ctx.run_dir.mkdir()
                started.set()
                ctx.handle('finish', {"summary": 'Child'})
                return
            accepted = ctx.handle("child", {"mode": "delegate", 'roles': ['helper'], 'request': self.task,
                                            'async_mode': True})
            self.assertTrue(started.wait(5))
            seen['thread'].join(5)
            self.assertFalse(seen['thread'].is_alive())
            seen['status'] = ctx.handle('delegate_join', {'job_id': accepted['id']})
            retry = delegation_async.start(Engine(self.config), ctx, ctx.run_dir.name,
                                           'helper', self.task, ctx.snapshot)
            self.assertEqual(retry, seen['status'])
            self.assertNotIn('execution', retry)
            # The parent cannot finish while the failed handback holds the tree.
            with self.assertRaisesRegex(Denied, 'unavailable while the workspace is reserved'):
                ctx.handle('finish', {'outcome': 'wait', 'next_step': 'Continue the work', 'summary': 'cannot seal', 'state': 'x', 'wait_seconds': 1})

        with self.assertRaisesRegex(Denied, 'unavailable while the workspace is reserved'):
            self.run_parent(work)
        self.assertEqual(seen['status']['status'], 'running')
        self.assertIn('run', seen['status'])
        self.assertFalse(self.project.kernel_queues.pending('results', 'role:worker')['messages'])
        self.assertIsNotNone(DelegationJobs(self.project.root).reservation())


if __name__ == '__main__':
    raise SystemExit(unittest.main())
