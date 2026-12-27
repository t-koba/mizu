import contextlib
import dataclasses
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from support import Fixture, ScriptDriver
from support import forget_ledger, history_write_json as write_json
from mizu import acceptance, check_jobs, fs
from mizu.acceptance import discover, write_job
from mizu.admission import check_slot_exclusion
from mizu.bridge import Bridge
from mizu.config import load
from mizu.errors import Busy, ConfigError, Denied
from mizu.fs import held, lock, read_json, MAX_JSON_DEPTH, write_json as write_indexed_json
from mizu.mcp_proxy import forward
from mizu.process import Result
from mizu.runtime import Engine, _role_events_due, should_run
from mizu.sandbox import cleanup
from mizu.services import render

class FakeSandbox:
    calls = []
    def __init__(self, config, project, role, directory, **kwargs):
        self.role = role
    def execute(self, workspace, script, **kwargs):
        self.calls.append((workspace, script, self.role))
        return {'id': 'a' * 32, 'exit_code': 0, 'reason': 'exited', 'script': script}

class FailingSandbox(FakeSandbox):
    """Execution whose command exits nonzero."""
    def execute(self, workspace, script, **kwargs):
        return {'id': 'b' * 32, 'exit_code': 1, 'reason': 'exited', 'script': script}


class BrokenSandbox(FakeSandbox):
    """Execution that fails, leaving its container cleanup to the runner."""
    def execute(self, *args, **kwargs):
        raise Denied('Container cleanup failed')


class MtimeBuildSandbox(FakeSandbox):
    """Test double that builds app/*.py into target/ only when a source is newer."""
    def execute(self, workspace, script, **kwargs):
        self.calls.append((workspace, script, self.role))
        rebuilt = []
        for source in sorted((workspace / 'app').glob('*.py')):
            if source.name == 'build.py':
                continue
            output = workspace / 'target' / (source.name + '.o')
            if output.exists() and output.stat().st_mtime_ns >= source.stat().st_mtime_ns:
                continue
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_bytes(source.read_bytes())
            rebuilt.append(source.name)
        return {'id': 'c' * 32, 'exit_code': 0, 'reason': 'exited', 'script': script,
                'stdout': 'rebuilt:' + ''.join(' ' + name for name in rebuilt)}


class CheckJobFixture(Fixture):
    """Shared setup and helpers for check-job suites; holds no tests."""

    def setUp(self):
        super().setUp()
        FakeSandbox.calls = []
        roles = {k: dataclasses.replace(v, capabilities=(*v.capabilities, "check_job")) for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
    def submit(self):
        ctx = self.context()
        return ctx, check_jobs.submit(ctx)
    def run_job(self, factory=FakeSandbox):
        return check_jobs.run_one(self.project, threading.Event(), sandbox_factory=factory)

    def _set_live_outcomes(self, name, outcomes):
        role = dataclasses.replace(self.config.roles[name], finish_outcomes=outcomes)
        self.config = dataclasses.replace(self.config, roles={**self.config.roles, name: role})
        self.project.config = self.config

class JobTests(CheckJobFixture):

    def test_summary_gates_wait_recipe_on_live_outcomes(self):
        _, job = self.submit()
        raw = check_jobs.read(self.project, job['id'])
        self.assertNotIn('finish_outcomes', raw)
        self.assertIn('wait', check_jobs.summary(raw, self.project))
        for outcomes in (("continue", "done"), (), ("blocked",)):
            with self.subTest(outcomes=outcomes):
                self._set_live_outcomes('worker', outcomes)
                result = check_jobs.summary(raw, self.project)
                self.assertNotIn('wait', result)
                self.assertEqual(result['status'], 'queued')
        # A malformed configured value fails closed rather than advertising it.
        self._set_live_outcomes('worker', 'wait')
        self.assertNotIn('wait', check_jobs.summary(raw, self.project))
        # Restoring wait in live config restores the recipe with no job rewrite.
        self._set_live_outcomes('worker', ("continue", "wait", "blocked", "done"))
        self.assertIn('wait', check_jobs.summary(raw, self.project))
        role = self.config.roles["worker"]
        for grant in ("finish", "check_job"):
            restricted = dataclasses.replace(role, capabilities=tuple(c for c in role.capabilities if c != grant))
            self.project.config = dataclasses.replace(self.config, roles={"worker": restricted})
            self.assertNotIn("wait", check_jobs.summary(raw, self.project))
        roles = {k: v for k, v in self.config.roles.items() if k != 'worker'}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        self.assertNotIn('wait', check_jobs.summary(raw, self.project))

    def test_custom_recipe_cannot_overwrite_status(self):
        _, job = self.submit()
        role = dataclasses.replace(self.config.roles["worker"], finish_outcomes=("status",),
                                   outcome_effects={"waiting": ("status",), "continuation": ("status",)})
        self.config = self.project.config = dataclasses.replace(self.config, roles={**self.config.roles, "worker": role})
        ctx = self.context()
        result = check_jobs.result(ctx, job["id"])
        self.assertEqual(result["status"], "queued")
        recipe = result["wait"]
        self.assertEqual(recipe["supply"], ["summary", "state", "next_step"])
        ctx.handle("finish", {**recipe["arguments"], "summary": "job", "state": "pending", "next_step": "collect"})
        self.assertEqual(ctx.finished["outcome"], "status")

    def test_config_reload_removes_stale_wait_recipe(self):
        ctx, job = self.submit()
        self.assertIn('wait', job)
        name = ctx.role.name
        # Restrict after submission: the shape the daemon creates on reload.
        self._set_live_outcomes(name, ("continue", "done"))
        restricted_ctx = self.context(name)
        raw = check_jobs.read(self.project, job['id'])
        self.assertNotIn('wait', check_jobs.summary(raw, self.project))
        self.assertNotIn('wait', check_jobs.result(restricted_ctx, job['id']))
        listed = {row['id']: row for row in check_jobs.list_jobs(self.project, name)}
        self.assertIn(job['id'], listed)
        self.assertNotIn('wait', listed[job['id']])
        projection = check_jobs.prompt_projection(restricted_ctx)
        rows = [row for row in projection['check_jobs'] if row['id'] == job['id']]
        self.assertTrue(rows)
        self.assertNotIn('wait', rows[0])
        # _op_finish agrees with every projection: the outcome is now refused.
        with self.assertRaises(Denied):
            restricted_ctx._op_finish(
                {'outcome': 'wait', 'summary': 'stale', 'wait_for_check': job['id']})

    def test_join_gates_on_subscriber_role_not_producer(self):
        name = 'reviewer'
        self._set_live_outcomes(name, ("continue", "done"))
        self.config = dataclasses.replace(
            self.config,
            sandbox=dataclasses.replace(self.config.sandbox, check_reuse=True))
        self.project.config = self.config
        ctx, queued = self.submit()
        subscriber = self.context(name)
        [candidate] = check_jobs.available(subscriber)
        self.assertNotIn("wait", candidate)
        subscription = check_jobs.join(subscriber, queued["id"])
        self.assertEqual(subscription['status'], 'queued')
        self.assertNotIn('wait', subscription)
        raw = check_jobs.read(self.project, subscription['id'])
        self.assertNotIn('finish_outcomes', raw)
        # Gate follows the owner role: subscriber restricted, producer still allowed.
        self.assertNotIn('wait', check_jobs.summary(raw, self.project))
        self.assertIn('wait', check_jobs.summary(
            check_jobs.read(self.project, queued['id']), self.project))
        self._set_live_outcomes(name, ("wait",))
        self.assertEqual(check_jobs.summary(raw, self.project)['wait']['supply'], ['summary'])

    def test_completed_verification_import_requires_job_bound_proof(self):
        ctx, job = self.submit()
        self.assertEqual(self.run_job()['status'], 'completed')
        original = check_jobs.result(ctx, job['id'])
        self.assertTrue(original['accepted_for_current_source'])
        proof = original['result']
        invalid = [{'passed': True}]
        invalid.extend({**proof, key: value} for key, value in (
            ('passed', 1), ('snapshot_representable', 1),
            ('unchanged_during_verification', 1), ('dependencies_unchanged', 1),
            ('code_digest', 'f' * 64), ('code_digest', 123),
            ('image', 'another-image'), ('job', 'f' * 64),
            ('run', 'invalid'), ('run', None), ('run', 'f' * 32), ('commands', None), ('commands', []),
            ('commands', [None]),
            ('commands', [{'id': 'a' * 32, 'reason': 'exited', 'exit_code': False}]),
            ('commands', [{'id': 'a' * 32, 'reason': 'exited', 'exit_code': 1}]),
            ('commands', [{'id': 'a' * 32, 'reason': 'timeout', 'exit_code': 0}]),
            ('commands', [{'id': 'invalid', 'reason': 'exited', 'exit_code': 0}]),
        ))
        for record in invalid:
            with self.subTest(record=record):
                ctx.verification = None
                (ctx.run_dir / 'verification.json').unlink(missing_ok=True)
                write_json(check_jobs.root(self.project) / job['id'] / 'result.json', record)
                result = check_jobs.result(ctx, job['id'])
                self.assertEqual(result['result'], record)
                self.assertFalse(result['accepted_for_current_source'])
                self.assertIsNone(ctx.verification)
                self.assertFalse((ctx.run_dir / 'verification.json').exists())

    def test_result_read_refuses_linked_and_oversized_result_files(self):
        ctx, job = self.submit()
        self.assertEqual(self.run_job()['status'], 'completed')
        directory = check_jobs.root(self.project) / job['id']
        result_file = directory / 'result.json'
        # A genuinely absent result is still reported as an empty record.
        result_file.unlink()
        self.assertEqual(check_jobs.result(ctx, job['id'])['result'], {})

        # A symlink to state outside the evidence directory is refused, not
        # followed and returned through the public result tool.
        outside = check_jobs.root(self.project).parent / 'outside-result'
        write_json(outside, {'marker': 'external-content'})
        result_file.symlink_to(outside)
        with self.assertRaisesRegex(Denied, 'Retained check state unavailable'):
            check_jobs.result(ctx, job['id'])

        # A result padded beyond the configured file bound is refused rather
        # than materialized in full.
        result_file.unlink()
        cap = self.project.config.limits.file_bytes
        result_file.write_bytes(b'{"pad":"' + b'x' * (cap + 10) + b'"}')
        with self.assertRaisesRegex(Denied, 'Retained check state unavailable'):
            check_jobs.result(ctx, job['id'])

    def test_result_returns_queued_state_immediately_and_before_bridge_deadline(self):
        ctx, job = self.submit()
        started = time.monotonic()
        output = check_jobs.result(ctx, job['id'])
        elapsed = time.monotonic() - started
        self.assertEqual(output['status'], 'queued')
        self.assertLess(elapsed, 0.5)
        # Repeated reads of a still-queued job stay equally prompt.
        started = time.monotonic()
        self.assertEqual(check_jobs.result(ctx, job['id'])['status'], 'queued')
        self.assertLess(time.monotonic() - started, 0.5)
        # A one-second model-request window leaves the bridge a short reply
        # budget. A result call reads state immediately, so the bridged reply is
        # ordinary output rather than 'Bridge deadline exceeded'.
        config = self.project.config
        self.config = dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits, model_request_seconds=1))
        self.project.config = self.config
        try:
            def handle(operation, arguments):
                return check_jobs.result(ctx, job['id'])
            with Bridge(handle, [], timeout=1) as bridge:
                bridge_config = read_json(bridge.config_file)
                self.assertEqual(bridge_config['joined_operations'], [])
                started = time.monotonic()
                output = forward(bridge_config, 'check_job_result', {})
                elapsed = time.monotonic() - started
        finally:
            self.project.config = config
        self.assertEqual(output['status'], 'queued')
        self.assertLess(elapsed, 5)

    def test_detached_shared_job_cannot_escape_evidence_directory(self):
        ctx, job = self.submit()
        directory = check_jobs.root(self.project) / job['id']
        raw = read_json(directory / 'job.json')
        write_json(directory / 'job.json', {**raw, 'detached': True,
                                           'shared_job': '../other-evidence'})
        outside = check_jobs.root(self.project).parent / 'other-evidence'
        write_json(outside / 'result.json', {'marker': 'outside'})
        write_json(outside / 'commands' / ('a' * 32 + '.json'), {'marker': 'outside'})
        result = check_jobs.result(ctx, job['id'])
        self.assertNotIn('marker', result.get('result', {}))
        self.assertEqual(check_jobs.logs(ctx, job['id'])['commands'], [])
        with self.assertRaisesRegex(Denied, 'Command evidence unavailable'):
            check_jobs.logs(ctx, job['id'], 'a' * 32)

    def test_deferral_cannot_hold_role_for_another_roles_job(self):
        job = check_jobs.submit(self.context('reviewer'), commands=['true'])
        self.assertEqual(job['status'], 'queued')
        self.assertEqual(job['role'], 'reviewer')
        write_json(check_jobs.root(self.project) / 'worker.wait.json',
                   {'id': job['id'], 'inputs': check_jobs.wait_signature(self.project),
                    'wait_until': time.time() + 60})
        self.assertIsNone(check_jobs.deferral(self.project, 'worker'))

    def test_submission_does_not_execute_and_freezes_source(self):
        ctx, job = self.submit()
        self.assertEqual(job['status'], 'queued')
        self.assertFalse(FakeSandbox.calls)
        (ctx.workspace / 'app.py').write_text('VALUE = 3\n')
        self.assertEqual((check_jobs.root(self.project) / job['id'] / 'input/app.py').read_text(), 'VALUE = 2\n')
        completed = self.run_job()
        self.assertEqual(completed['status'], 'completed')
        self.assertNotIn('error', completed)
        result = check_jobs.result(ctx, job['id'])
        self.assertFalse(result['accepted_for_current_source'])
        self.assertIsNone(ctx.verification)
    def test_supplied_command_array_requires_one_and_accepts_one(self):
        empty_context = self.context()
        with self.assertRaisesRegex(Denied, 'commands must list 1-32 commands'):
            check_jobs.submit(empty_context, commands=[])
        self.assertFalse(list(check_jobs.root(self.project).glob('*/job.json')))

        single_context = self.context()
        job = check_jobs.submit(single_context, commands=['echo one'])
        self.assertEqual(job['status'], 'queued')
        self.assertEqual(check_jobs.read(self.project, job['id'])['commands'], ['echo one'])
        self.assertFalse(FakeSandbox.calls)

    def test_completed_verification_requires_strict_success_in_job_and_result(self):
        for job_passed, record in ((False, {'passed': 'false'}),
                                   (False, {'passed': True}),
                                   (True, {'passed': 'false'}),
                                   (False, [])):
            with self.subTest(job_passed=job_passed, record=record):
                ctx, job = self.submit()
                directory = check_jobs.root(self.project) / job['id']
                raw = read_json(directory / 'job.json')
                raw.update(status='completed', passed=job_passed)
                write_json(directory / 'job.json', raw)
                result_directory = check_jobs.root(self.project) / raw.get('shared_job', job['id'])
                write_json(result_directory / 'result.json', record)
                result = check_jobs.result(ctx, job['id'])
                self.assertFalse(result['accepted_for_current_source'])
                self.assertIsNone(ctx.verification)
                self.assertFalse((ctx.run_dir / 'verification.json').exists())
                self.assertEqual(result['result'], record if isinstance(record, dict) else {})

    def test_matching_completion_is_imported_in_later_unit(self):
        ctx, job = self.submit()
        self.run_job()
        later = self.context()
        result = check_jobs.result(later, job['id'])
        self.assertTrue(result['accepted_for_current_source'])
        self.assertTrue(later.verification['passed'])
        self.assertNotIn('cache_input', result['result'])
        self.assertNotIn('cache_output', result['result'])
        self.assertTrue(check_jobs.pending(self.project, 'worker'))
        check_jobs.acknowledge(self.project, 'worker', later.check_results_read)
        self.assertFalse(check_jobs.pending(self.project, 'worker'))
    def test_submit_replay_and_completion_wakes_only_requester(self):
        ctx, job = self.submit()
        self.assertEqual(check_jobs.submit(ctx)['id'], job['id'])
        self.assertFalse(check_jobs.pending(self.project, 'worker'))
        self.run_job(); self.run_job()
        self.assertEqual(len(FakeSandbox.calls), 1)
        self.assertEqual(check_jobs.pending(self.project, 'worker')[0]['id'], job['id'])
        self.assertFalse(check_jobs.pending(self.project, 'reviewer'))
    def test_logs_without_command_id_lists_only_owned_recorded_evidence(self):
        ctx, job = self.submit()
        directory = check_jobs.root(self.project)/job['id']/'commands'
        write_json(directory/('a'*32+'.json'), {'stdout': 'recorded output'})
        write_json(directory/'not-evidence.json', {'secret': 'not exposed'})
        (directory/('b'*32+'.json')).symlink_to(directory/('a'*32+'.json'))
        listing = check_jobs.logs(ctx, job['id'])
        self.assertEqual([c['evidence_id'] for c in listing['commands']], ['a'*32])
        request = listing['commands'][0]['request']
        self.assertIn('recorded output', ctx._op_check_job(request)['text'])
        with self.assertRaises(Denied):
            check_jobs.logs(self.context('reviewer'), job['id'])
        self.assertFalse(check_jobs.read(self.project, job['id'])['acknowledged'])

    def test_runner_skips_busy_owner_and_respects_compute_slots(self):
        _, first = self.submit()
        later = check_jobs.submit(self.context('reviewer'), 'printf later', kind='exec')
        owner = check_jobs.root(self.project) / first['id'] / 'owner.lock'
        locks = self.project.root / 'locks'
        with lock(locks / 'run-worker.lock'), lock(locks / 'workspace.lock'), lock(locks / 'check-cache.lock'):
            with lock(owner):
                result = self.run_job()
            self.assertEqual(result['id'], later['id'])
            self.assertEqual(result['status'], 'completed')
            self.assertEqual(check_jobs.read(self.project, first['id'])['status'], 'queued')
            self.assertEqual(self.run_job()['status'], 'completed')
        self.assertTrue(FakeSandbox.calls[0][2].startswith('check-'))
        self.submit()
        with lock(self.config.data / 'check-slots/0.lock'), lock(self.config.data / 'check-slots/1.lock'):
            self.assertEqual(self.run_job()['status'], 'busy')
            self.assertEqual(check_jobs.run_pending(self.project, threading.Event(),
                                                    sandbox_factory=FakeSandbox),
                             {'status': 'busy', 'processed': 0})
        self.assertEqual(len(FakeSandbox.calls), 2)

    def test_slot_fault_releases_only_the_faulted_slot_lock(self):
        self.config = dataclasses.replace(self.config,
            exclude=(*self.config.exclude, 'target'),
            limits=dataclasses.replace(self.config.limits, parallel_checks=2),
            persistent=self.storage('target'))
        self.project.config = self.config
        self.project.snapshots.excludes = self.config.exclude
        ctx, job = self.submit()
        fault = self.config.data / 'check-slots/0.fault.json'
        locks = {
            'owner': check_jobs.root(self.project) / job['id'] / 'owner.lock',
            'cache': self.project.root / 'locks/check-cache.lock',
            'slot0': self.config.data / 'check-slots/0.lock',
            'slot1': self.config.data / 'check-slots/1.lock',
            'exclusion0': check_slot_exclusion(self.project.root, 0),
            'exclusion1': check_slot_exclusion(self.project.root, 1),
        }
        exists = Path.exists
        fault_checks = []

        def fault_exists(path):
            if path != fault:
                return exists(path)
            # Inject the race synchronously, between the two fault probes.
            fault_checks.append(held(locks['slot0']))
            if len(fault_checks) == 1:
                self.assertFalse(exists(fault))
                return False
            self.assertEqual(len(fault_checks), 2)
            self.assertTrue(held(locks['slot0']))
            write_json(fault, {'job': job['id'], 'error': 'Synthetic slot fault'})
            return True

        class Inspecting(FakeSandbox):
            def execute(inner, workspace, script, **kwargs):
                for name, path in locks.items():
                    with self.subTest(during_execution=name):
                        self.assertEqual(held(path), name not in ('slot0', 'exclusion0'))
                return super().execute(workspace, script, **kwargs)

        with patch.object(Path, 'exists', fault_exists):
            result = check_jobs.run_one(self.project, threading.Event(), sandbox_factory=Inspecting)
        self.assertEqual(fault_checks, [False, True])
        self.assertEqual(result['id'], job['id'])
        self.assertEqual(result['status'], 'completed')
        self.assertTrue(result['passed'])
        self.assertTrue(FakeSandbox.calls)
        self.assertTrue(fault.exists())
        for name, path in locks.items():
            with self.subTest(after_completion=name):
                self.assertFalse(held(path))

    def test_pending_response_exposes_owned_slot_releasing_continuation(self):
        ctx, job = self.submit()
        self.assertFalse(job['accepted_for_current_source'])
        wait = job['wait']
        self.assertEqual(wait['operation'], 'finish')
        self.assertEqual(wait['arguments'], {'outcome': 'wait', 'wait_for_check': job['id']})
        self.assertIsNone(ctx.finished)
        ctx._op_finish({**wait['arguments'], 'summary': 'Independent work complete', 'state': 'Await frozen result'})
        self.assertEqual(ctx.finished['wait_for_check'], job['id'])
        self.run_job()
        self.assertNotIn('wait', check_jobs.result(ctx, job['id']))

    def test_cache_blocked_verification_does_not_block_independent_check(self):
        self.project.config = dataclasses.replace(self.config,
            persistent=self.storage('target'))
        self.config = self.project.config
        ctx, verification = self.submit()
        read_job = check_jobs.submit(self.context('reviewer'), 'printf independent', kind='exec')
        with lock(self.project.root / 'locks/check-cache.lock'):
            result = self.run_job()
            self.assertEqual(result['id'], read_job['id'])
            self.assertEqual(result['status'], 'completed')
            self.assertEqual(self.run_job()['status'], 'busy')
            self.assertEqual(check_jobs.read(self.project, verification['id'])['status'], 'queued')
        self.assertEqual(self.run_job()['id'], verification['id'])

    def test_runner_drains_checks_and_stops_batch_when_requested(self):
        self.submit()
        check_jobs.submit(self.context('reviewer'), 'printf second', kind='exec')
        stop = threading.Event()
        class Stopping(FakeSandbox):
            def execute(inner, *args, **kwargs):
                result = super().execute(*args, **kwargs)
                stop.set()
                return result
        result = check_jobs.run_pending(self.project, stop, sandbox_factory=Stopping)
        self.assertEqual(result['processed'], 1)
        self.assertEqual(result['status'], 'deferred')
        self.assertEqual(len(FakeSandbox.calls), 1)
        self.submit()
        result = check_jobs.run_pending(self.project, threading.Event(), sandbox_factory=FakeSandbox)
        self.assertEqual(result['processed'], 2)
        self.assertEqual(result['status'], 'idle')
        self.assertEqual(len(FakeSandbox.calls), 3)

    def test_read_role_cannot_claim_writer_acceptance(self):
        ctx, job = self.submit(); self.run_job()
        with self.assertRaises(Denied):
            check_jobs.result(self.context('reviewer'), job['id'])

    def test_verify_tool_returns_job_without_synchronous_execution(self):
        ctx = self.context()
        with patch.object(ctx.sandbox, 'execute', side_effect=AssertionError('synchronous execution')):
            self.assertEqual(ctx._op_verify({})['status'], 'queued')
    def test_read_and_writer_roles_return_queued_jobs(self):
        reader = self.context('reviewer')
        reader.role = dataclasses.replace(reader.role, capabilities=(*reader.role.capabilities,
                                                                    'experiment', 'exec'))
        self.project.config.roles['reviewer'] = reader.role
        for operation, script in (('experiment', 'test -f /workspace/app.py'),
                                  ('exec', 'echo hello')):
            with self.subTest(operation=operation):
                job = reader._op_exec_experiment(operation, {'script': script, 'mode': 'async'})
                self.assertEqual(job['status'], 'queued')
                self.assertEqual(self.run_job()['status'], 'completed')
        self.assertEqual(check_jobs.submit(self.context(), 'echo hello', kind='exec')['status'], 'queued')

    def test_writer_exec_uses_isolated_read_only_job(self):
        class RecordingSandbox(FakeSandbox):
            executions = []

            def execute(self, workspace, script, **kwargs):
                self.executions.append((workspace, kwargs))
                return super().execute(workspace, script, **kwargs)

        RecordingSandbox.executions = []
        ctx = self.context()
        with patch.object(ctx.sandbox, 'execute', side_effect=AssertionError('synchronous execution')):
            job = ctx._op_exec_experiment('exec', {'script': 'test -f /workspace/app.py', 'mode': 'async'})
        self.assertEqual(job['status'], 'queued')
        self.assertEqual(self.run_job(factory=RecordingSandbox)['status'], 'completed')
        self.assertEqual(len(RecordingSandbox.executions), 1)
        workspace, flags = RecordingSandbox.executions[0]
        self.assertEqual(workspace, self.project.root / 'check-jobs' / job['id'] / 'input')
        self.assertFalse(flags['writable'])
        self.assertFalse(flags['experiment'])

    def test_check_runner_recovery_timer_uses_configured_service_cadence(self):
        base = 'mizu-6-sample-checks'
        default = render(self.config, self.project, Path('/usr/bin/mizu'), system='linux')
        timer = default[base + '.timer']
        self.assertIn('OnBootSec=30s', timer)
        self.assertIn('OnUnitInactiveSec=30s', timer)

        configured = dataclasses.replace(
            self.config,
            services=dataclasses.replace(self.config.services,
                                         check_recovery_interval_seconds=5))
        units = render(configured, self.project, Path('/usr/bin/mizu'), system='linux')
        timer = units[base + '.timer']
        self.assertIn('OnBootSec=5s', timer)
        self.assertIn('OnUnitInactiveSec=5s', timer)
        self.assertEqual(units[base + '.path'], default[base + '.path'])
        self.assertEqual(units[base + '.service'], default[base + '.service'])

    def test_event_only_role_admits_owned_completion_and_preserves_explicit_wait(self):
        ctx, job = self.submit()
        self.run_job()
        # The default automatic signal is one-shot, separate from exact waits.
        self.assertTrue(check_jobs.pending(self.project, 'worker'))
        self.assertTrue(_role_events_due(self.project, 'worker'))
        check_jobs.mark_wake_delivered(self.project, 'worker', [job['id']], ctx.run_dir.name)
        self.assertFalse(_role_events_due(self.project, 'worker'))
        check_jobs.set_wait(self.project, 'worker', job['id'])
        self.assertTrue(_role_events_due(self.project, 'worker'))
        units = render(self.config, self.project, Path('/usr/bin/mizu'), system='linux')
        self.assertIn('mizu-6-sample-checks.service', units)
        self.assertIn('mizu-6-sample-checks.timer', units)
        self.assertIn('check-jobs', units['mizu-6-sample-reviewer-event.path'])
    def test_finish_outcomes_release_admission_and_settle_results(self):
        job = None
        def act(ctx, *_):
            nonlocal job
            job = ctx._op_verify({})
            ctx._op_finish({'outcome': 'wait', 'summary': 'Waiting for frozen check',
                            'state': 'Independent work complete', 'wait_for_check': job['id']})
        result = Engine(self.config, driver=ScriptDriver(act)).run(self.project, 'worker')
        self.assertEqual(result['status'], 'waiting')
        self.assertIsInstance(result['next_evaluation_at'], (int, float))
        self.assertFalse((self.project.root / 'observed/worker.json').exists())
        self.assertTrue(check_jobs.waiting(self.project, 'worker'))
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.assertFalse((self.project.root / 'active/worker.json').exists())
        self.run_job()
        self.assertFalse(check_jobs.waiting(self.project, 'worker'))
        self.assertTrue(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        def bounded(ctx, *_):
            ctx._op_check_job({'action': 'result', 'id': job['id']})
            ctx.bound_hit = 'requests'
            ctx._op_finish({'outcome': 'continue', 'summary': 'Bound reached', "next_step": 'Inspect the test result', 'state': 'Unfinished work\nNext: Inspect the test result'})
        Engine(self.config, driver=ScriptDriver(bounded)).run(self.project, 'worker')
        self.assertFalse(check_jobs.read(self.project, job['id'])['acknowledged'])
        def timed(ctx, *_):
            ctx._op_finish({'outcome': 'wait', 'summary': 'External condition pending',
                            'state': 'Resume when due', 'wait_seconds': 420})
        Engine(self.config, driver=ScriptDriver(timed)).run(self.project, 'worker')
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        with lock(self.project.root/'locks/workspace.lock', blocking=False), \
                lock(self.project.root/'locks/run-worker.lock', blocking=False), \
                lock(self.config.data/'slots/0.lock', blocking=False):
            pass

    def test_check_wait_settles_consumed_and_obsolete_jobs(self):
        _, first = self.submit()
        self.run_job()
        _, obsolete = self.submit()
        def act(ctx, *_):
            ctx._op_check_job({'action': 'result', 'id': first['id']})
            retained = ctx._op_check_job({'action': 'start', 'script': 'echo next'})
            ctx._op_finish({'outcome': 'wait', 'summary': 'Reviewed source; only next evidence remains',
                            'state': 'Continue from the check result', 'wait_for_check': retained['id'],
                            'release_checks': [obsolete['id']]})
        # Pin the directory as a live owner would, so acknowledgement cannot
        # reclaim it before its cancellation state is inspected.
        directory = check_jobs.root(self.project) / obsolete['id']
        with lock(directory / 'owner.lock'):
            result = Engine(self.config, driver=ScriptDriver(act)).run(self.project, 'worker')
            self.assertEqual(check_jobs.read(self.project, obsolete['id'])['status'], 'cancelled')
            self.assertEqual(check_jobs.raw_read(self.project, obsolete['id'])['status'], 'cancelled')
            self.assertTrue(check_jobs.read(self.project, obsolete['id'])['acknowledged'])
        self.assertEqual(check_jobs.pending(self.project, 'worker'), [])
        self.assertTrue(check_jobs.read(self.project, first['id'])['acknowledged'])
        self.assertNotIn(first['id'], [j['id'] for j in check_jobs.list_jobs(self.project, 'worker', include_acknowledged=False)])
        self.assertTrue(check_jobs.waiting(self.project, 'worker'))
        check_jobs.acknowledge(self.project, 'worker', [obsolete['id']])
        self.assertFalse(directory.exists())
        report = check_jobs.continuation(self.project, 'worker', self.project.snapshots.get())
        self.assertEqual(report['run'], result['run'])
        self.assertTrue(report['same_code'])
        self.assertEqual(report['summary'], 'Reviewed source; only next evidence remains')
        changed = dict(self.project.snapshots.get(), code_digest='f' * 64)
        self.assertFalse(check_jobs.continuation(self.project, 'worker', changed)['same_code'])
        self.assertIsNone(check_jobs.continuation(self.project, 'reviewer', changed))
        check_jobs.clear_wait(self.project, 'worker')
        self.assertIsNone(check_jobs.continuation(self.project, 'worker', changed))

    def lifecycle_record(self, number, **fields):
        job_id = f'{number:064x}'
        value = {'id': job_id, 'role': 'worker', 'kind': 'verify',
                 'status': 'completed', 'passed': True, 'acknowledged': True,
                 'code_digest': 'a' * 64, 'execution': check_jobs.execution_key(self.config),
                 'environment': 'b' * 64, 'environment_bounds': {'files': 1, 'bytes': 1},
                 'commands': ['one'], **fields}
        write_job(self.project, job_id, value)
        return check_jobs.root(self.project) / job_id

    def release_stale(self, *, protect=frozenset(), current=None):
        with lock(self.project.root / 'locks/check-jobs.lock'):
            check_jobs._release_stale(self.project, 'a' * 64,
                                     check_jobs.execution_key(self.config), 'b' * 64,
                                     current, protect=protect)

    def test_source_lifecycle_releases_only_changed_input_candidates(self):
        kept = [self.lifecycle_record(1), self.lifecycle_record(2, commands=['other'])]
        stale = [self.lifecycle_record(3, code_digest='c' * 64),
                 self.lifecycle_record(4, environment='c' * 64),
                 self.lifecycle_record(5, execution='c' * 64),
                 self.lifecycle_record(6, cache_input='c' * 64)]
        self.release_stale()
        self.assertTrue(all(p.exists() for p in kept))
        self.assertTrue(all(not p.exists() for p in stale))

    def test_cache_identity_release_requires_bound_current_inputs(self):
        self.config = dataclasses.replace(self.config, persistent=self.storage('build'))
        self.project.config = self.config
        matching = self.lifecycle_record(1, cache_input='d' * 64)
        changed = self.lifecycle_record(2, cache_input='e' * 64)
        self.release_stale()  # Unknown cache inputs authorize no release.
        self.assertTrue(matching.exists() and changed.exists())
        self.release_stale(current='d' * 64)
        self.assertTrue(matching.exists())
        self.assertFalse(changed.exists())

    def test_submission_releases_stale_source_but_keeps_other_commands(self):
        ctx, first = self.submit(); self.run_job()
        check_jobs.acknowledge(self.project, 'worker', [first['id']])
        original = check_jobs.root(self.project) / first['id']
        # Pin environment explicitly: ordinary fixtures have an unpinned image.
        value = check_jobs.raw_read(self.project, first['id'])
        value['environment'] = 'b' * 64
        value['environment_bounds'] = check_jobs._configured_input_bounds(self.project)
        # Keep receipt binding valid by using an ordinary completed experiment.
        value.pop('acceptance_scope', None); value.pop('acceptance_receipt_id', None)
        value['kind'] = 'experiment'
        write_job(self.project, first['id'], value)
        self.project.verify = ('another command',)
        with patch.object(check_jobs, 'environment', return_value='b' * 64):
            self.submit()
            self.assertTrue(original.exists())
            (ctx.workspace / 'app.py').write_text('VALUE = 99\n')
            self.submit()
        self.assertFalse(original.exists())

    def test_releasing_a_wait_never_removes_a_reusable_original(self):
        waited = self.lifecycle_record(20, acknowledged=True)
        check_jobs.set_wait(self.project, 'worker', waited.name)
        check_jobs.clear_wait(self.project, 'worker')
        self.assertTrue(waited.exists())
        original = self.lifecycle_record(33, status='completed', passed=True, acknowledged=True)
        subscription = self.lifecycle_record(34, status='cancelled', passed=False,
                                             acknowledged=True, shared_job=original.name)
        check_jobs.set_wait(self.project, 'worker', subscription.name)
        check_jobs.clear_wait(self.project, 'worker')
        self.assertFalse(subscription.exists())
        self.assertTrue(original.exists())

    def test_terminal_nonreusable_jobs_release_after_wait_clear_or_replacement(self):
        first = self.lifecycle_record(21, status='cancelled', passed=False, acknowledged=False)
        first_id = first.name
        check_jobs.set_wait(self.project, 'worker', first_id)
        check_jobs.acknowledge(self.project, 'worker', [first_id])
        self.assertTrue(first.exists())  # The current wait remains a typed reference.

        second = self.lifecycle_record(22, status='cancelled', passed=False, acknowledged=False)
        second_id = second.name
        check_jobs.set_wait(self.project, 'worker', second_id)
        self.assertFalse(first.exists())  # Replacing the final reference retries release.
        check_jobs.acknowledge(self.project, 'worker', [second_id])
        self.assertTrue(second.exists())
        check_jobs.clear_wait(self.project, 'worker')
        self.assertFalse(second.exists())

    def test_removing_last_waited_subscription_retries_cancelled_original(self):
        original = self.lifecycle_record(30, status='cancelled', passed=False, acknowledged=False)
        first = self.lifecycle_record(31, status='cancelled', passed=False, acknowledged=False,
                                      shared_job=original.name)
        check_jobs.set_wait(self.project, 'worker', first.name)
        check_jobs.acknowledge(self.project, 'worker', [original.name])
        second = self.lifecycle_record(32, status='cancelled', passed=False, acknowledged=False,
                                       shared_job=original.name)
        self.assertTrue(original.exists() and first.exists() and second.exists())

        check_jobs.set_wait(self.project, 'worker', second.name)
        self.assertFalse(first.exists())
        self.assertTrue(original.exists() and second.exists())  # The other typed edge still pins it.
        check_jobs.acknowledge(self.project, 'worker', [second.name])
        check_jobs.clear_wait(self.project, 'worker')
        self.assertFalse(second.exists())
        self.assertFalse(original.exists())

    def test_explicitly_requested_reusable_original_releases_after_subscription(self):
        original = self.lifecycle_record(35, status='completed', passed=True, acknowledged=True)
        subscription = self.lifecycle_record(36, status='cancelled', passed=False,
                                             acknowledged=True, shared_job=original.name)
        with lock(self.project.root / 'locks/check-jobs.lock'):
            check_jobs._release_locked(self.project, [subscription.name, original.name])
        self.assertFalse(subscription.exists())
        self.assertFalse(original.exists())

    def test_source_release_preserves_typed_references_and_unread_or_physical_jobs(self):
        stale = {'code_digest': 'c' * 64}
        source = self.lifecycle_record(1, **stale)
        self.lifecycle_record(2, shared_job=source.name, **stale)
        waited = self.lifecycle_record(3, **stale)
        with self.project.ledger.write('retired-role.wait.json'):
            write_indexed_json(check_jobs.root(self.project) / 'retired-role.wait.json',
                               {'id': waited.name, 'wait_until': 1})  # Expiry does not release the record.
        protected = [source, waited,
                     self.lifecycle_record(4, acknowledged=False, **stale),
                     self.lifecycle_record(5, status='queued', **stale),
                     self.lifecycle_record(6, status='running', detached=True, **stale),
                     self.lifecycle_record(7, status='cleanup_failed', **stale),
                     self.lifecycle_record(8, **stale)]
        self.release_stale(protect={protected[-1].name})
        self.assertTrue(all(p.exists() for p in protected))

    def test_unknown_reference_or_unsafe_tree_prevents_release(self):
        path = self.lifecycle_record(1, code_digest='c' * 64)
        wait = check_jobs.root(self.project) / 'worker.wait.json'
        with self.project.ledger.write(wait.name):
            write_indexed_json(wait, {'id': 'not an ID'})
        self.release_stale(); self.assertTrue(path.exists())
        with self.project.ledger.write(wait.name):
            wait.unlink()
        corrupt = self.lifecycle_record(2, acknowledged='invalid')
        self.release_stale(); self.assertTrue(path.exists())
        shutil.rmtree(corrupt)
        # Refresh the index after out-of-band fixture removal.
        with lock(self.project.root / 'locks/check-jobs.lock'):
            self.project.ledger.rebuild()
        target = self.root / 'outside'; target.write_text('untouched')
        link = path / 'linked'
        try:
            link.symlink_to(target)
        except OSError:
            self.skipTest('symlinks unavailable')
        self.release_stale(); self.assertTrue(path.exists())
        self.assertEqual(target.read_text(), 'untouched')
        link.unlink()
        os.link(target, link)
        self.release_stale(); self.assertTrue(path.exists())

    def test_terminal_nonreusable_ack_releases_only_unreferenced_records(self):
        path = self.lifecycle_record(1, passed=False, acknowledged=False)
        check_jobs.set_wait(self.project, 'worker', path.name)
        check_jobs.acknowledge(self.project, 'worker', [path.name])
        self.assertTrue(path.exists())
        check_jobs.clear_wait(self.project, 'worker')
        self.assertFalse(path.exists())
        source = self.lifecycle_record(2, passed=False, acknowledged=False)
        sub = self.lifecycle_record(3, role='reviewer', status='queued',
                                    shared_job=source.name, acknowledged=False)
        check_jobs.acknowledge(self.project, 'worker', [source.name])
        self.assertTrue(source.exists())
        check_jobs.acknowledge(self.project, 'reviewer', [sub.name])
        self.assertFalse(sub.exists())
        self.assertFalse(source.exists())  # Removing the final acknowledged edge retries its original.

    def test_release_keeps_live_owner_lock(self):
        path = self.lifecycle_record(1, code_digest='c' * 64)
        with lock(path / 'owner.lock'):
            self.release_stale()
            self.assertTrue(path.exists())
        remove = shutil.rmtree
        def closed_probe(directory):
            self.assertFalse(held(path / 'owner.lock'))
            return remove(directory)
        with patch.object(check_jobs.shutil, 'rmtree', side_effect=closed_probe):
            self.release_stale()
        self.assertFalse(path.exists())

    def test_finish_refuses_releasing_other_role_or_waited_check(self):
        _, job = self.submit()
        reader = self.context('reviewer')
        with self.assertRaises(Denied):
            reader._op_finish({'outcome': 'wait', 'summary': 'Invalid release', 'release_checks': [job['id']]})
        ctx = self.context()
        with self.assertRaises(Denied):
            ctx._op_finish({'outcome': 'wait', 'state': 'Wait', 'summary': 'Contradictory wait',
                            'release_checks': [job['id']], 'wait_for_check': job['id']})
        self.assertEqual(check_jobs.read(self.project, job['id'])['status'], 'queued')

    def test_new_operator_input_interrupts_check_only_wait(self):
        ctx, job = self.submit()
        check_jobs.set_wait(self.project, 'worker', job['id'])
        self.assertTrue(check_jobs.waiting(self.project, 'worker'))
        self.project.set_control(wake_generation='new-independent-work')
        self.assertFalse(check_jobs.waiting(self.project, 'worker'))
    def test_check_wait_holds_the_role_only_until_its_bound(self):
        finish_requested_at = []
        def act(ctx, *_):
            job = ctx._op_verify({})
            finish_requested_at.append(time.time())
            ctx._op_finish({'outcome': 'wait', 'summary': 'Waiting for frozen check',
                            'state': 'Independent work complete', 'wait_for_check': job['id'],
                            'wait_seconds': 60})
        result = Engine(self.config, driver=ScriptDriver(act)).run(self.project, 'worker')
        self.assertEqual(result['status'], 'waiting')
        # The unit names the deferral it leaves behind and the bound that ends it.
        self.assertEqual(result['waiting_for_check']['id'], result['finish']['wait_for_check'])
        # The bound is the wait the unit sealed with, not the configured
        # default: the recorded wake_at is the truth the operator reads.
        requested_at = finish_requested_at[0]
        self.assertAlmostEqual(result['waiting_for_check']['wait_until'],
                               requested_at + 60, delta=1)
        self.assertNotAlmostEqual(result['waiting_for_check']['wait_until'],
                                   requested_at + self.config.limits.default_wait_seconds,
                                   delta=1)
        self.assertTrue(check_jobs.waiting(self.project, 'worker'))
        snapshot = self.project.snapshots.get()
        self.assertFalse(should_run(self.project, snapshot, role_name='worker'))
        self.assertEqual(snapshot["wake_at"], result["waiting_for_check"]["wait_until"])
        # The bound passes while the job is still queued: the wait holds the
        # role no longer, so the ordinary wait expiry can admit it.
        path = check_jobs.root(self.project) / 'worker.wait.json'
        record = read_json(path)
        record['wait_until'] = time.time() - 1
        write_json(path, record)
        self.assertFalse(check_jobs.waiting(self.project, 'worker'))
        self.assertTrue(should_run(self.project, snapshot, current_time=snapshot['wake_at'] + 1,
                                   role_name='worker'))
    def test_operator_status_names_the_check_wait_and_its_bound(self):
        ctx, job = self.submit()
        check_jobs.set_wait(self.project, 'worker', job['id'])
        held = self.project.status()['check_waits']
        self.assertEqual(held['worker']['id'], job['id'])
        self.assertEqual(held['worker']['status'], 'queued')
        # A deferral recorded without a bound of its own carries the
        # configured default, so a recorded hold is never unbounded.
        self.assertAlmostEqual(held['worker']['wait_until'],
                               time.time() + self.config.limits.default_wait_seconds,
                               delta=1)
        path = check_jobs.root(self.project) / 'worker.wait.json'
        record = read_json(path)
        record['wait_until'] = time.time() - 1
        write_json(path, record)
        self.assertEqual(self.project.status()['check_waits'], {})
    def test_check_wait_bounds_are_validated_and_optional(self):
        _, job = self.submit()
        for deadline in (float('inf'), float('-inf'), float('nan'), 10 ** 400):
            with self.subTest(deadline=repr(deadline)):
                with self.assertRaises(Denied):
                    check_jobs.set_wait(self.project, 'worker', job['id'], wait_until=deadline)
        # A stored wait without a bound holds nothing.
        write_json(check_jobs.root(self.project) / 'worker.wait.json',
                   {'id': job['id'], 'inputs': check_jobs.wait_signature(self.project)})
        self.assertFalse(check_jobs.waiting(self.project, 'worker'))
    def test_overflow_check_wait_bound_neither_holds_nor_wakes(self):
        # Isolate the explicit wait from the independent automatic result policy.
        self.config.roles['worker'] = dataclasses.replace(self.config.roles['worker'],
                                                         check_result_wake=False)
        _, job = self.submit()
        check_jobs.set_wait(self.project, 'worker', job['id'], wait_until=time.time() + 60)
        path = check_jobs.root(self.project) / 'worker.wait.json'
        raw, count = re.subn(r'("wait_until"\s*:\s*)[^,}]+', r'\g<1>1e999',
                             path.read_text(), count=1)
        self.assertEqual(count, 1)
        path.write_text(raw)
        self.assertIsNone(check_jobs.deferral(self.project, 'worker'))
        self.assertFalse(check_jobs.waiting(self.project, 'worker'))
        self.assertNotIn('worker', self.project.status()['check_waits'])
        # A terminal result cannot turn the overflowing deadline into a wake.
        self.run_job()
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))
    def test_failed_check_does_not_supply_acceptance(self):
        ctx, job = self.submit()
        check_jobs.run_one(self.project, threading.Event(), sandbox_factory=FailingSandbox)
        self.assertFalse(check_jobs.result(ctx, job['id'])['result']['passed'])
        self.assertIsNone(ctx.verification)
    def test_jobs_refuse_before_execution(self):
        # Drift, lost authority and a changed frozen source refuse or
        # interrupt the job without executing it; a paused project defers.
        config = self.project.config
        worker_role = config.roles['worker']
        def drift(ctx, job):
            self.project.config = dataclasses.replace(config, limits=dataclasses.replace(config.limits, command_seconds=1))
        def removed_authority(ctx, job):
            self.project.config.roles['worker'] = dataclasses.replace(ctx.role, capabilities=tuple(c for c in ctx.role.capabilities if c != 'check_job'))
        def changed_source(ctx, job):
            (check_jobs.root(self.project) / job['id'] / 'input/app.py').write_text('changed')
        def crashed_runner(ctx, job):
            path = check_jobs.root(self.project) / job['id'] / 'job.json'
            record = read_json(path); record['status'] = 'running'; write_json(path, record)
        # The deferred case runs last: its job stays queued, so no later
        # case may share this project state.
        cases = [('configuration drift', drift, 'refused', False),
                 ('removed authority', removed_authority, 'refused', False),
                 ('changed frozen source', changed_source, 'interrupted', True),
                 ('crashed runner', crashed_runner, 'interrupted', True),
                 ('paused project', lambda ctx, job: self.project.set_control(paused=True), 'deferred', False)]
        for label, mutate, expected, patch_cleanup in cases:
            with self.subTest(label):
                FakeSandbox.calls = []
                ctx, job = self.submit()
                mutate(ctx, job)
                try:
                    if patch_cleanup:
                        with patch('mizu.check_jobs.cleanup'):
                            self.assertEqual(self.run_job()['status'], expected)
                    else:
                        self.assertEqual(self.run_job()['status'], expected)
                    self.assertFalse(FakeSandbox.calls)
                    self.assertIsNone(ctx.verification)
                finally:
                    self.project.config = config
                    config.roles['worker'] = worker_role
                    self.project.set_control(paused=False)

    def test_matching_async_acceptance_can_complete_a_later_unit(self):
        ctx, job = self.submit()
        self.run_job()
        def finish(later, *_):
            later._op_check_job({'action': 'result', 'id': job['id']})
            later._op_finish({'outcome': 'done', 'summary': 'Verified frozen source', 'state': 'Complete'})
        result = Engine(self.config, driver=ScriptDriver(finish)).run(self.project, 'worker')
        self.assertEqual(result['status'], 'completed')
        self.assertTrue(self.project.snapshots.get()['verification']['passed'])
        self.assertFalse(check_jobs.pending(self.project, 'worker'))

    def test_queued_cancellation_prevents_execution_and_wakes_owner(self):
        ctx, job = self.submit()
        directory = check_jobs.root(self.project) / job['id']
        with lock(directory / 'owner.lock'):
            self.assertTrue(check_jobs.cancel(ctx, job['id'])['cancel_requested'])
            self.assertEqual(check_jobs.raw_read(self.project, job['id'])['status'], 'cancelled')
            self.assertTrue((directory / 'cancel.json').exists())
            self.assertFalse(FakeSandbox.calls)
            self.assertEqual(self.run_job()['status'], 'idle')
        self.assertFalse(FakeSandbox.calls)
        self.assertTrue(check_jobs.pending(self.project, 'worker'))
        self.assertNotIn('accepted_for_current_source', check_jobs.result(ctx, job['id']))

    def test_failed_container_cleanup_reserves_capacity_until_recovered(self):
        ctx, job = self.submit()
        with patch('mizu.check_jobs.cleanup', side_effect=Denied('still running')):
            result = check_jobs.run_one(self.project, threading.Event(), sandbox_factory=BrokenSandbox)
            self.assertEqual(result['status'], 'cleanup_failed')
            with self.assertRaises(Denied):
                check_jobs.recover(self.project)
        fault = self.config.data / 'check-slots/0.fault.json'
        self.assertTrue(fault.exists())
        # A live invocation holds the slot's exclusion, so the recovery's sweep
        # is refused: the operator is told which job it could not clean, and
        # the reservation stays in place.
        with lock(check_slot_exclusion(self.project.root, 0)):
            refused = check_jobs.recover(self.project)
        self.assertEqual(refused['refused'], [job['id']])
        self.assertEqual(refused['recovered'], [])
        self.assertTrue(fault.exists())
        with patch('mizu.check_jobs.cleanup'):
            self.assertEqual(check_jobs.recover(self.project)['recovered'], [job['id']])
        self.assertFalse(fault.exists())

    def test_completed_jobs_release_their_private_build_trees(self):
        ctx, job = self.submit()
        directory = check_jobs.root(self.project) / job['id']
        self.assertTrue((directory / 'input').exists())
        self.run_job()
        self.assertFalse((directory / 'input').exists())
        self.assertTrue((directory / 'result.json').exists())
        self.assertTrue(check_jobs.result(ctx, job['id'])['accepted_for_current_source'])

    def test_build_artifacts_reused_without_acceptance_reuse(self):
        self.config = dataclasses.replace(self.config, exclude=(*self.config.exclude, 'target'), persistent=self.storage('target'))
        self.project.config = self.config
        self.project.snapshots.excludes = self.config.exclude
        observed = []
        class Compiler(FakeSandbox):
            def execute(inner, workspace, script, **kwargs):
                artifact = workspace / 'target/object'
                observed.append(artifact.exists())
                artifact.parent.mkdir(exist_ok=True)
                artifact.write_text('compiled')
                return super().execute(workspace, script, **kwargs)
        ctx, first = self.submit()
        check_jobs.run_one(self.project, threading.Event(), sandbox_factory=Compiler)
        later = self.context()
        check_jobs.submit(later)
        check_jobs.run_one(self.project, threading.Event(), sandbox_factory=Compiler)
        self.assertEqual(observed, [False, True])
        self.assertFalse((ctx.workspace / 'target').exists())

    def test_staged_storage_follows_configuration_even_without_a_pending_job(self):
        base = self.file.read_text()

        def configure(name):
            self.file.write_text(base + (f"""
[persistent.{name}]
identity_from = ["execution"]
paths = ["target"]
mounts = [{{mode = "rw", when = {{kind = "verify"}}}}]
""" if name else ''))
            self.config = self.project.config = dataclasses.replace(load(self.file), roles=self.config.roles)

        def drain():
            return check_jobs.run_pending(self.project, threading.Event(), sandbox_factory=FakeSandbox)

        self.project.snapshots.excludes += ('target',)
        configure('first')
        original = self.config
        self.submit()
        self.assertTrue(self.run_job()['passed'])
        old = check_jobs.cache_base(self.project)
        (old / 'large').write_text('stored')
        configure('second')
        with check_jobs.cache_guard(self.project):
            drain()
            self.assertTrue(old.exists())
        with patch('mizu.kernel.persistence.shutil.rmtree', side_effect=OSError('interrupted')):
            with self.assertRaisesRegex(OSError, 'interrupted'):
                drain()
        self.assertFalse(old.exists())
        self.submit()
        self.assertEqual(drain()['processed'], 1)
        new = check_jobs.cache_base(self.project)
        self.assertEqual([entry for entry in new.parent.iterdir() if entry.is_dir()], [new])
        # A stale in-process configuration mutates nothing and crashes nothing.
        with patch.object(self.project, 'config', original):
            self.assertEqual(drain()['status'], 'idle')
        self.assertTrue(new.is_dir())
        configure(None)
        self.assertEqual(drain()['status'], 'idle')
        self.assertFalse(new.exists())

    def test_drifted_queued_job_is_refused_instead_of_aborting_the_batch(self):
        base = self.file.read_text()

        def configure(name):
            self.file.write_text(base + (f"""
[persistent.{name}]
identity_from = ["execution"]
paths = ["target"]
mounts = [{{mode = "rw", when = {{kind = "verify"}}}}]
""" if name else ''))
            self.config = self.project.config = dataclasses.replace(load(self.file), roles=self.config.roles)

        self.project.snapshots.excludes += ('target',)
        configure('first')
        original = self.config
        self.submit()
        self.assertTrue(self.run_job()['passed'])
        _ctx, queued = self.submit()
        _ctx2, stale_job = self.submit()
        configure('second')
        # A fresh runner switches the pointer to the new identity and
        # refuses the first drifted job by its normal preparation path.
        self.assertEqual(self.run_job()['status'], 'refused')
        minted = (queued['id'], stale_job['id'])
        self.assertEqual(sum(check_jobs.read(self.project, j)['status'] == 'refused' for j in minted), 1)
        current_identity = check_jobs.execution_key(self.project.config)
        self.assertEqual((self.project.root / 'staged' / 'current').read_text(), current_identity)
        # The remaining job, minted under the stale configuration, meets
        # the switched pointer in the stale runner's guard: refused
        # cleanly, not raised out of the batch.
        with patch.object(self.project, 'config', original):
            result = check_jobs.run_pending(self.project, threading.Event(), sandbox_factory=FakeSandbox)
        self.assertEqual(result['processed'], 1)
        records = [check_jobs.read(self.project, j) for j in minted]
        self.assertEqual([r['status'] for r in records], ['refused', 'refused'])
        self.assertTrue(any('Staged storage configuration could not be revalidated' in r['error'] for r in records))
        self.assertEqual((self.project.root / 'staged' / 'current').read_text(), current_identity)
        self.assertFalse((self.project.root / 'staged' / check_jobs.execution_key(original)).exists())

    def test_mount_fingerprint_ignores_malformed_cache_shapes(self):
        source = self.root / 'single-byte-input'
        source.write_bytes(b'x')
        sandbox = dataclasses.replace(
            self.config.sandbox, mounts=({'source': str(source), 'target': '/input'},))
        self.project.config = dataclasses.replace(self.config, sandbox=sandbox)
        bounds = {'files': 2, 'bytes': 2}
        expected = check_jobs._mount_fingerprint(self.project, bounds)
        self.assertIsNotNone(expected)
        cache_path = self.project.root / 'check-inputs.json'
        for cached in ([], {str(source): []}):
            with self.subTest(cached=cached):
                write_json(cache_path, cached)
                self.assertEqual(check_jobs._mount_fingerprint(self.project, bounds), expected)
                self.assertIsInstance(read_json(cache_path)[str(source)], dict)
                # A missing later mount must still leave the result unbound.
                missing = {'source': str(self.root / 'missing-input'), 'target': '/missing'}
                self.project.config = dataclasses.replace(
                    self.config, sandbox=dataclasses.replace(sandbox, mounts=(*sandbox.mounts, missing)))
                write_json(cache_path, cached)
                self.assertIsNone(check_jobs._mount_fingerprint(self.project, bounds))
                self.project.config = dataclasses.replace(self.config, sandbox=sandbox)

    def test_continuation_refuses_non_mapping_wait_record(self):
        write_json(check_jobs.root(self.project) / 'worker.wait.json', [])
        self.assertIsNone(check_jobs.continuation(self.project, 'worker', None))

    def test_command_logs_refuse_invalid_utf8(self):
        ctx, job = self.submit()
        evidence_id = 'a' * 32
        path = check_jobs.root(self.project) / job['id'] / 'commands' / (evidence_id + '.json')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'\xff')
        with self.assertRaisesRegex(Denied, 'Command evidence unavailable'):
            check_jobs.logs(ctx, job['id'], evidence_id, offset=0, limit=100)

    def test_command_logs_are_paged_and_owner_bound(self):
        ctx, job = self.submit()
        path = check_jobs.root(self.project) / job['id'] / 'commands' / ('a'*32 + '.json')
        write_json(path, {'stdout': 'details' * 2000})
        first = ctx._op_check_job({'action': 'logs', 'id': job['id'], 'evidence_id': 'a'*32, 'limit': 1})
        self.assertEqual(first['offset'], 0)
        self.assertEqual(len(first['text']), 1)
        self.assertEqual(first['next_offset'], 1)
        second = check_jobs.logs(ctx, job['id'], 'a'*32, offset=1, limit=1, content_id=first['content_id'])
        self.assertEqual(second['offset'], 1)
        self.assertEqual(len(second['text']), 1)
        self.assertEqual(second['next_offset'], 2)
        with self.assertRaises(Denied):
            check_jobs.logs(ctx, job['id'], 'a'*32, limit=0)
        with self.assertRaises(Denied):
            check_jobs.logs(self.context('reviewer'), job['id'], 'a'*32)
        write_json(path, {'stdout': 'changed'})
        with self.assertRaises(Denied):
            check_jobs.logs(ctx, job['id'], 'a'*32, content_id=first['content_id'])


    def test_command_logs_refuse_symlinked_commands_directory(self):
        ctx, job = self.submit()
        directory = check_jobs.root(self.project) / job['id'] / 'commands'
        evidence_id = 'a' * 32
        with tempfile.TemporaryDirectory(prefix='mizu-test-evidence-') as outside:
            (Path(outside) / (evidence_id + '.json')).write_text('{"stdout": "outside sentinel"}')
            if directory.exists():
                shutil.rmtree(directory)
            try:
                directory.symlink_to(outside, target_is_directory=True)
            except (OSError, NotImplementedError) as exc:
                self.skipTest('Symlinks unavailable: ' + str(exc))
            for requested_id in (evidence_id, None):
                with self.subTest(evidence_id=requested_id):
                    with self.assertRaisesRegex(Denied, 'Command evidence unavailable'):
                        check_jobs.logs(ctx, job['id'], evidence_id=requested_id)

    def test_command_logs_refuse_hardlinked_evidence(self):
        ctx, job = self.submit()
        evidence_id = 'a' * 32
        path = check_jobs.root(self.project) / job['id'] / 'commands' / (evidence_id + '.json')
        write_json(path, {'stdout': 'hardlink sentinel'})
        try:
            os.link(path, self.root / 'evidence-alias.json')
        except (OSError, NotImplementedError) as exc:
            self.skipTest('Hardlinks unavailable: ' + str(exc))
        with self.assertRaisesRegex(Denied, 'Command evidence unavailable'):
            check_jobs.logs(ctx, job['id'], evidence_id=evidence_id)


class RetainedReadTests(CheckJobFixture):
    def submit(self):
        role = self.config.roles['worker']
        self.config = dataclasses.replace(self.config, roles={
            **self.config.roles, 'worker': dataclasses.replace(
                role, capabilities=(*role.capabilities, 'check_job'), check_result_wake=False)})
        self.project.config = self.config
        ctx = self.context()
        return ctx, check_jobs.submit(ctx)

    def assert_no_wait(self):
        self.assertIsNone(check_jobs.deferral(self.project, 'worker'))
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))
        self.assertIsNone(check_jobs.continuation(self.project, 'worker', {}))

    def test_raw_read_refuses_symlink_to_regular_job(self):
        ctx, job = self.submit()
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        target = self.root / 'outside-job.json'
        path.rename(target)
        try:
            os.symlink(target, path)
        except (OSError, NotImplementedError) as exc:
            self.skipTest('Symlinks unavailable: ' + str(exc))
        with self.assertRaisesRegex(Denied, 'Retained check state unavailable'):
            check_jobs.raw_read(self.project, job['id'])

    def test_raw_read_refuses_hardlinked_job(self):
        ctx, job = self.submit()
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        try:
            os.link(path, self.root / 'job-alias.json')
        except (OSError, NotImplementedError) as exc:
            self.skipTest('Hardlinks unavailable: ' + str(exc))
        with self.assertRaisesRegex(Denied, 'Retained check state unavailable'):
            check_jobs.raw_read(self.project, job['id'])

    def test_retained_readers_refuse_oversized_state(self):
        ctx, job = self.submit()
        record = check_jobs.set_wait(self.project, 'worker', job['id'])
        self.project.config = dataclasses.replace(self.config,
            limits=dataclasses.replace(self.config.limits, file_bytes=4096))
        write_json(check_jobs.root(self.project) / job['id'] / 'job.json',
                   {'id': job['id'], 'padding': 'x' * 4096})
        with self.assertRaisesRegex(Denied, 'Retained check state unavailable'):
            check_jobs.raw_read(self.project, job['id'])
        write_json(check_jobs.root(self.project) / 'worker.wait.json',
                   {**record, 'padding': 'x' * 4096})
        self.assert_no_wait()

    def test_raw_read_refuses_fifo_without_blocking(self):
        if not hasattr(os, 'mkfifo'):
            self.skipTest('FIFOs unavailable')
        ctx, job = self.submit()
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        path.unlink()
        try:
            os.mkfifo(path)
        except (OSError, NotImplementedError) as exc:
            self.skipTest('FIFOs unavailable: ' + str(exc))
        errors = []
        def read_fifo():
            try:
                check_jobs.raw_read(self.project, job['id'])
            except Exception as exc:
                errors.append(exc)
        reader = threading.Thread(target=read_fifo, daemon=True)
        reader.start()
        reader.join(timeout=1)
        self.assertFalse(reader.is_alive(), 'Reading job FIFO blocked')
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], Denied)

    def test_wait_readers_refuse_symlink_to_regular_wait(self):
        ctx, job = self.submit()
        check_jobs.set_wait(self.project, 'worker', job['id'], continuation={
            'run': ctx.run_dir.name, 'summary': 'Prior report'})
        self.assertIsNotNone(check_jobs.deferral(self.project, 'worker'))
        self.assertIsNotNone(check_jobs.continuation(self.project, 'worker', {}))
        path = check_jobs.root(self.project) / 'worker.wait.json'
        target = self.root / 'outside-wait.json'
        path.rename(target)
        try:
            os.symlink(target, path)
        except (OSError, NotImplementedError) as exc:
            self.skipTest('Symlinks unavailable: ' + str(exc))
        # A terminal discovery would wake an explicit wait if the link were followed.
        terminal = {**job, 'status': 'completed', 'acknowledged': False}
        self.assertFalse(check_jobs.wake_ready(
            self.project, 'worker', discovery=({job['id']: terminal},)))
        self.assert_no_wait()

    def test_malformed_and_missing_retained_state_fails_closed(self):
        ctx, job = self.submit()
        job_path = check_jobs.root(self.project) / job['id'] / 'job.json'
        wait_path = check_jobs.root(self.project) / 'worker.wait.json'
        deep = b'{"x":' + b'[' * (MAX_JSON_DEPTH + 3) + b'0' + b']' * (MAX_JSON_DEPTH + 3) + b'}'
        for data in (b'not json', b'"\xff"', b'[' * 2000 + b']' * 2000,
                     b'{"wait_until": NaN}', b'{"wait_until": Infinity}',
                     b'{"wait_until": 1e9999}', deep):
            with self.subTest(data=data[:20]):
                job_path.write_bytes(data)
                wait_path.write_bytes(data)
                with self.assertRaises(Denied):
                    check_jobs.raw_read(self.project, job['id'])
                self.assert_no_wait()
        with patch('mizu.check_jobs.loads_finite', side_effect=RecursionError):
            with self.assertRaisesRegex(Denied, 'Retained check state unavailable'):
                check_jobs.read_retained_json(self.project, f"check-jobs/{job['id']}/job.json")
        job_path.unlink()
        wait_path.unlink()
        with self.assertRaises(Denied):
            check_jobs.raw_read(self.project, job['id'])
        self.assert_no_wait()

    def test_atomic_retained_job_and_wait_flow(self):
        ctx, job = self.submit()
        self.assertEqual(check_jobs.raw_read(self.project, job['id'])['status'], 'queued')
        check_jobs.set_wait(self.project, 'worker', job['id'], continuation={
            'run': ctx.run_dir.name, 'summary': 'Prior report'})
        self.assertEqual(check_jobs.deferral(self.project, 'worker')['id'], job['id'])
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))
        self.assertEqual(check_jobs.continuation(self.project, 'worker', {})['summary'],
                         'Prior report')
        completed = check_jobs.run_one(self.project, threading.Event(), sandbox_factory=FakeSandbox)
        self.assertEqual(completed['status'], 'completed')
        self.assertEqual(check_jobs.raw_read(self.project, job['id'])['status'], 'completed')
        self.assertIsNone(check_jobs.deferral(self.project, 'worker'))
        self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
        result = check_jobs.result(ctx, job['id'])
        self.assertTrue(result['accepted_for_current_source'])
        self.assertTrue(result['result']['passed'])


class PurposeTests(CheckJobFixture):
    """A purpose names the caller's own demand, so a later request replaces it."""

    def test_same_purpose_replaces_the_roles_earlier_job(self):
        ctx = self.context()
        first = check_jobs.submit(ctx, 'echo first', kind='experiment', purpose='acceptance')
        second = check_jobs.submit(ctx, 'echo second', kind='experiment', purpose='acceptance')
        self.assertNotEqual(first['id'], second['id'])
        record = check_jobs.read(self.project, first['id'])
        self.assertEqual(record['status'], 'cancelled')
        self.assertEqual(record['replaced_by'], second['id'])
        self.assertEqual(check_jobs.read(self.project, second['id'])['purpose'], 'acceptance')

    def test_a_purpose_stated_while_the_runner_holds_the_record_survives_its_write_back(self):
        # The runner reads the record, and the purpose is stated on it
        # afterwards. The runner's write-back must not drop that label, or
        # the demand stops matching the later request that replaces it.
        ctx = self.context()
        first = check_jobs.submit(ctx, 'echo first', kind='experiment')
        runner_view = dict(check_jobs.raw_read(self.project, first['id']))
        runner_view['status'] = 'running'
        # The same request is stated again with its purpose, which lands on
        # the record while the runner holds its older view.
        check_jobs.submit(ctx, 'echo first', kind='experiment', purpose='acceptance')
        self.assertEqual(check_jobs.read(self.project, first['id'])['purpose'], 'acceptance')
        check_jobs.save_execution(self.project, runner_view)
        record = check_jobs.read(self.project, first['id'])
        self.assertEqual(record['purpose'], 'acceptance')
        self.assertEqual(record['status'], 'running')
        # A later request with that purpose replaces the earlier demand.
        second = check_jobs.submit(ctx, 'echo second', kind='experiment', purpose='acceptance')
        record = check_jobs.read(self.project, first['id'])
        self.assertEqual(record['status'], 'cancelled')
        self.assertEqual(record['replaced_by'], second['id'])

    def test_replaced_job_frees_the_pending_capacity_it_held(self):
        self.config = dataclasses.replace(self.config,
                                          limits=dataclasses.replace(self.config.limits, check_pending=1))
        self.project.config = self.config
        ctx = self.context()
        check_jobs.submit(ctx, 'echo first', kind='experiment', purpose='acceptance')
        with self.assertRaises(Busy):
            check_jobs.submit(ctx, 'echo other', kind='experiment')
        second = check_jobs.submit(ctx, 'echo second', kind='experiment', purpose='acceptance')
        self.assertEqual(check_jobs.read(self.project, second['id'])['status'], 'queued')

    def test_unrelated_demands_never_replace_the_earlier_job(self):
        # Only the same role's later request with the same purpose replaces a
        # job: a different purpose, an unlabeled job, or another owner leaves
        # it queued.
        cases = [
            ('different purpose', {'purpose': 'acceptance'}, 'worker', 'experiment',
             {'purpose': 'experiment'}),
            ('earlier job without purpose', {}, 'worker', 'experiment',
             {'purpose': 'acceptance'}),
            ('another role with the same purpose', {'purpose': 'acceptance'}, 'reviewer',
             'exec', {'purpose': 'acceptance'}),
        ]
        for label, first_args, second_role, second_kind, second_args in cases:
            with self.subTest(label):
                first = check_jobs.submit(self.context(), 'echo first', kind='experiment', **first_args)
                check_jobs.submit(self.context(second_role), 'echo second', kind=second_kind, **second_args)
                record = check_jobs.read(self.project, first['id'])
                self.assertEqual(record['status'], 'queued')
                self.assertNotIn('replaced_by', record)

    def test_purpose_cannot_retire_a_job_owned_by_another_role(self):
        worker = self.context()
        first = check_jobs.submit(worker, 'echo first', kind='experiment', purpose='acceptance')
        reviewer = self.context('reviewer')
        review = check_jobs.submit(reviewer, 'echo second', kind='exec', purpose='acceptance')
        self.assertEqual(check_jobs.read(self.project, first['id'])['status'], 'queued')
        check_jobs.submit(worker, 'echo third', kind='experiment', purpose='acceptance')
        # The worker's own demand is replaced; the reviewer's is untouched.
        self.assertEqual(check_jobs.read(self.project, review['id'])['status'], 'queued')
        self.assertNotIn('replaced_by', check_jobs.read(self.project, review['id']))

    def test_replaced_record_keeps_its_evidence_and_names_its_replacement(self):
        ctx = self.context()
        first = check_jobs.submit(ctx, 'echo first', kind='experiment', purpose='acceptance')
        directory = check_jobs.root(self.project) / first['id']
        self.assertTrue((directory / 'input').exists())
        second = check_jobs.submit(ctx, 'echo second', kind='experiment', purpose='acceptance')
        record = read_json(directory / 'job.json')
        self.assertEqual(record['replaced_by'], second['id'])
        self.assertEqual(record['code_digest'], first['code_digest'])
        self.assertTrue((directory / 'input').exists())
        # The replaced job never reaches the runner; its record stays readable.
        self.run_job()
        self.assertEqual(read_json(directory / 'job.json')['status'], 'cancelled')
        self.assertFalse((directory / 'result.json').exists())

    def test_replacement_does_not_credit_capacity_it_already_released(self):
        # A job that was replaced while it was still running holds no
        # capacity: crediting it again would let the queue grow past its cap
        # while that earlier cancellation is still outstanding.
        self.config = dataclasses.replace(self.config,
                                          limits=dataclasses.replace(self.config.limits, check_pending=3))
        self.project.config = self.config
        ctx = self.context()
        first = check_jobs.submit(ctx, 'echo first', kind='experiment', purpose='acceptance')
        second = check_jobs.submit(ctx, 'echo second', kind='experiment', purpose='acceptance')
        record = read_json(check_jobs.root(self.project) / first['id'] / 'job.json')
        record['status'] = 'running'
        record['detached'] = True
        record['replaced_by'] = second['id']
        write_json(check_jobs.root(self.project) / first['id'] / 'job.json', record)
        other = check_jobs.submit(self.context('reviewer'), 'echo other', kind='exec')
        self.assertEqual(check_jobs.read(self.project, other['id'])['status'], 'queued')
        # The queue counts the successor and the other role's job, and the
        # replaced job holds no capacity at all.
        self.config = dataclasses.replace(self.config,
                                          limits=dataclasses.replace(self.config.limits, check_pending=1))
        self.project.config = self.config
        with self.assertRaises(Busy):
            check_jobs.submit(self.context(), 'echo third', kind='experiment', purpose='acceptance')

    def test_acceptance_at_a_full_queue_is_refused(self):
        self.config = dataclasses.replace(self.config,
                                          limits=dataclasses.replace(self.config.limits, check_pending=1))
        self.project.config = self.config
        check_jobs.submit(self.context('reviewer'), 'echo other', kind='exec')
        with self.assertRaises(Busy):
            check_jobs.submit(self.context())

    def test_invalid_purpose_is_refused(self):
        self.assertEqual(check_jobs.purpose_label('x'), 'x')
        self.assertIsNone(check_jobs.purpose_label(None))
        ctx = self.context()
        for value in ('', '   ', 'a/b', 'a\\b', 'x' * 65, 'two\nlines', 7):
            with self.assertRaises(Denied):
                check_jobs.submit(ctx, 'echo check', kind='experiment', purpose=value)
        self.assertEqual(check_jobs.list_jobs(self.project, 'worker'), [])

    def test_tool_carries_the_purpose_and_refuses_an_invalid_one(self):
        ctx = self.context()
        job = ctx._op_check_job({'action': 'start', 'script': 'echo tool', 'purpose': 'acceptance'})
        self.assertEqual(job['purpose'], 'acceptance')
        with self.assertRaises(Denied):
            ctx._op_check_job({'action': 'start', 'script': 'echo tool', 'purpose': 'bad/purpose'})


class SharingTests(CheckJobFixture):
    def setUp(self):
        super().setUp()
        self.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(self.config.sandbox, check_reuse=True))
        self.project.config = self.config

    def test_a_fresh_request_runs_its_own_execution_and_shares_its_result(self):
        ctx = self.context()
        fresh = check_jobs.submit(ctx, 'echo fresh', kind='experiment', fresh=True)
        self.assertEqual(check_jobs.read(self.project, fresh['id'])['status'], 'queued')
        # A later request with the same inputs reuses the fresh measurement
        # instead of running the execution again.
        later = self.context()
        shared = check_jobs.submit(later, 'echo fresh', kind='experiment')
        self.assertEqual(shared.get('shared_job'), fresh['id'])
        self.assertNotEqual(shared['id'], fresh['id'])

    def test_purpose_replaces_the_roles_earlier_job_when_the_request_shares(self):
        ctx = self.context()
        first = check_jobs.submit(ctx, 'echo first', kind='experiment', purpose='acceptance')
        later = self.context()
        shared = check_jobs.submit(later, 'echo first', kind='experiment', purpose='acceptance')
        self.assertEqual(shared['shared_job'], first['id'])
        # The shared job is the surviving work, so it is never the replaced one.
        self.assertEqual(check_jobs.read(self.project, first['id'])['status'], 'queued')
        self.assertEqual(check_jobs.read(self.project, shared['id'])['purpose'], 'acceptance')

    def test_completed_result_reuse_is_synchronously_acknowledged(self):
        owner, original = self.submit()
        self.run_job()
        check_jobs.result(owner, original['id'])
        check_jobs.acknowledge(self.project, 'worker', owner.check_results_read)
        self.assertFalse(check_jobs.pending(self.project, 'worker'))

        # Both automatic reuse and explicit join return the terminal summary in
        # this call, so neither should manufacture another unread wake.
        later = self.context()
        shared = check_jobs.submit(later)
        self.assertEqual(shared['shared_job'], original['id'])
        self.assertEqual(shared['status'], 'completed')
        self.assertTrue(shared['passed'])
        self.assertTrue(check_jobs.read(self.project, shared['id'])['acknowledged'])
        self.assertFalse(check_jobs.pending(self.project, 'worker'))
        self.assertTrue(check_jobs.result(later, shared['id'])['result']['passed'])

        reader = self.context('reviewer')
        joined = check_jobs.join(reader, original['id'])
        self.assertEqual(joined['status'], 'completed')
        self.assertTrue(check_jobs.read(self.project, joined['id'])['acknowledged'])
        self.assertFalse(check_jobs.pending(self.project, 'reviewer'))
        self.assertTrue(check_jobs.result(reader, joined['id'])['result']['passed'])

    def test_queued_join_then_completion_then_repeated_join_acks_same_subscription(self):
        _, original = self.submit()
        reader = self.context('reviewer')
        first = check_jobs.join(reader, original['id'])
        self.assertEqual(first['status'], 'queued')
        self.assertIn('wait', first)
        self.assertFalse(check_jobs.read(self.project, first['id'])['acknowledged'])
        self.run_job()
        self.assertEqual(check_jobs.read(self.project, original['id'])['status'], 'completed')
        repeated = check_jobs.join(reader, original['id'])
        self.assertEqual(repeated['id'], first['id'])
        self.assertEqual(repeated['status'], 'completed')
        self.assertTrue(repeated['passed'])
        self.assertNotIn('wait', repeated)
        self.assertTrue(check_jobs.read(self.project, repeated['id'])['acknowledged'])
        # The original execution and evidence are preserved for the owner.
        self.assertEqual(check_jobs.read(self.project, repeated['id'])['shared_job'], original['id'])
        self.assertFalse(check_jobs.read(self.project, original['id'])['acknowledged'])
        self.assertFalse(check_jobs.pending(self.project, 'reviewer'))
        self.assertTrue(check_jobs.result(reader, repeated['id'])['result']['passed'])

    def test_same_run_original_and_same_request_replay_are_acknowledged(self):
        ctx, original = self.submit()
        self.run_job()
        # Same-run original: joining the role's own completed job in the same
        # run returns it synchronously, so it must not remain an unread wake.
        same_run = check_jobs.join(ctx, original['id'])
        self.assertEqual(same_run['id'], original['id'])
        self.assertEqual(same_run['status'], 'completed')
        self.assertTrue(check_jobs.read(self.project, original['id'])['acknowledged'])
        self.assertFalse(check_jobs.pending(self.project, 'worker'))
        # Same-request replay: resubmitting the identical request in the same
        # run returns the same completed record, acknowledged the same way.
        # Use a distinct fresh measurement so the later submit does not share
        # the earlier completed execution.
        ctx2 = self.context()
        first = check_jobs.submit(ctx2, 'echo replay', kind='experiment', fresh=True)
        self.assertFalse(check_jobs.read(self.project, first['id'])['acknowledged'])
        self.run_job()
        self.assertTrue(check_jobs.pending(self.project, 'worker'))
        replayed = check_jobs.submit(ctx2, 'echo replay', kind='experiment', fresh=True)
        self.assertEqual(replayed['id'], first['id'])
        self.assertEqual(replayed['status'], 'completed')
        self.assertTrue(check_jobs.read(self.project, replayed['id'])['acknowledged'])
        self.assertFalse(check_jobs.pending(self.project, 'worker'))

    def test_queued_and_unsuccessful_results_are_not_auto_acknowledged(self):
        ctx, queued = self.submit()
        replayed_queued = check_jobs.submit(ctx)
        self.assertEqual(replayed_queued['id'], queued['id'])
        self.assertEqual(replayed_queued['status'], 'queued')
        self.assertFalse(check_jobs.read(self.project, queued['id'])['acknowledged'])
        reader = self.context('reviewer')
        subscription = check_jobs.join(reader, queued['id'])
        self.assertEqual(subscription['status'], 'queued')
        self.assertFalse(check_jobs.read(self.project, subscription['id'])['acknowledged'])
        repeated_queued = check_jobs.join(reader, queued['id'])
        self.assertEqual(repeated_queued['id'], subscription['id'])
        self.assertFalse(check_jobs.read(self.project, subscription['id'])['acknowledged'])
        # A completed but unsuccessful result stays unread until an explicit
        # acknowledgement, even when returned synchronously via replay.
        # Drain the earlier queued execution first so the failure below runs
        # against the intended record.
        self.run_job()
        check_jobs.acknowledge(self.project, 'worker', {queued['id']})
        failing = self.context()
        failed = check_jobs.submit(failing, 'echo fail-marker', kind='experiment')
        check_jobs.run_one(self.project, threading.Event(), sandbox_factory=FailingSandbox)
        self.assertEqual(check_jobs.read(self.project, failed['id'])['status'], 'completed')
        self.assertFalse(check_jobs.read(self.project, failed['id'])['passed'])
        replayed_failed = check_jobs.submit(failing, 'echo fail-marker', kind='experiment')
        self.assertEqual(replayed_failed['id'], failed['id'])
        self.assertFalse(check_jobs.read(self.project, failed['id'])['acknowledged'])
        self.assertTrue(check_jobs.pending(self.project, 'worker'))

    def test_replaced_job_keeps_running_for_another_consumer(self):
        ctx = self.context()
        first = check_jobs.submit(ctx, 'echo first', kind='experiment', purpose='acceptance')
        reader = self.context('reviewer')
        subscription = check_jobs.join(reader, first['id'])
        second = check_jobs.submit(self.context(), 'echo second', kind='experiment', purpose='acceptance')
        record = check_jobs.read(self.project, first['id'])
        self.assertEqual(record['replaced_by'], second['id'])
        # Another consumer still wants the execution, so the runner keeps it.
        self.assertFalse((check_jobs.root(self.project) / first['id'] / 'cancel.json').exists())
        for _ in range(3):
            self.run_job()
        self.assertEqual(check_jobs.result(reader, subscription['id'])['status'], 'completed')

    def test_producer_cannot_release_or_wait_on_another_subscription(self):
        producer, original = self.submit()
        reader = self.context('reviewer')
        subscription = check_jobs.join(reader, original['id'])
        with self.assertRaises(Denied):
            check_jobs.cancel(producer, subscription['id'])
        with self.assertRaises(Denied):
            producer._op_finish({'outcome': 'wait', 'state': 'Waiting', 'summary': 'Wrong subscription',
                                 'wait_for_check': subscription['id']})
        self.assertEqual(check_jobs.read(self.project, subscription['id'])['status'], 'queued')

    def test_two_roles_share_execution_and_ack_independently(self):
        ctx, first = self.submit()
        reader = self.context('reviewer')
        self.assertEqual(check_jobs.available(reader)[0]['id'], first['id'])
        second = check_jobs.join(reader, first['id'])
        check_jobs.set_wait(self.project, 'reviewer', second['id'])
        self.assertTrue(check_jobs.waiting(self.project, 'reviewer'))
        self.run_job(); self.run_job()
        self.assertEqual(len(FakeSandbox.calls), 1)
        self.assertFalse(check_jobs.waiting(self.project, 'reviewer'))
        result = check_jobs.result(reader, second['id'])
        self.assertTrue(result['result']['passed'])
        self.assertFalse(result['accepted_for_current_source'])  # No verify grant.
        check_jobs.acknowledge(self.project, 'reviewer', reader.check_results_read)
        self.assertFalse(check_jobs.pending(self.project, 'reviewer'))
        self.assertTrue(check_jobs.pending(self.project, 'worker'))

    def test_matching_later_verify_imports_shared_success_without_execution(self):
        ctx, first = self.submit(); self.run_job()
        later = self.context(); second = check_jobs.submit(later)
        self.assertEqual(second['shared_job'], first['id'])
        self.assertTrue(check_jobs.result(later, second['id'])['accepted_for_current_source'])
        self.run_job()
        self.assertEqual(len(FakeSandbox.calls), 1)

    def test_cancellation_does_not_cancel_other_subscriber(self):
        ctx, first = self.submit()
        reader = self.context('reviewer'); second = check_jobs.join(reader, first['id'])
        check_jobs.cancel(ctx, first['id'])
        self.assertEqual(check_jobs.read(self.project, first['id'])['status'], 'cancelled')
        self.assertEqual(check_jobs.raw_read(self.project, first['id'])['status'], 'queued')
        self.assertFalse((check_jobs.root(self.project)/first['id']/'cancel.json').exists())
        self.run_job()
        self.assertEqual(check_jobs.result(reader, second['id'])['status'], 'completed')
        self.assertEqual(check_jobs.read(self.project, first['id'])['status'], 'cancelled')

    def test_last_subscriber_cancellation_stops_execution(self):
        ctx, first = self.submit(); reader = self.context('reviewer')
        second = check_jobs.join(reader, first['id'])
        check_jobs.cancel(reader, second['id']); check_jobs.cancel(ctx, first['id'])
        self.run_job()
        self.assertFalse(FakeSandbox.calls)
        self.assertEqual(check_jobs.read(self.project, second['id'])['status'], 'cancelled')

    def test_running_check_can_be_joined_and_logs_are_shared(self):
        ctx, first = self.submit(); reader = self.context('reviewer'); joined = []
        class Joining(FakeSandbox):
            def execute(inner, workspace, script, **kwargs):
                joined.append(check_jobs.join(reader, first['id']))
                write_json(check_jobs.root(self.project)/first['id']/'commands'/('a'*32+'.json'), {'stdout':'shared output'})
                return super().execute(workspace, script, **kwargs)
        check_jobs.run_one(self.project, threading.Event(), sandbox_factory=Joining)
        self.assertEqual(len(FakeSandbox.calls),1)
        self.assertIn('shared output',check_jobs.logs(reader,joined[0]['id'],'a'*32)['text'])
        request = check_jobs.logs(reader, joined[0]['id'])['commands'][0]['request']
        self.assertEqual(request['id'], joined[0]['id'])
        self.assertIn('shared output', reader._op_check_job(request)['text'])

    def test_changed_dependencies_refuse_queued_job_and_new_submission_is_distinct(self):
        dependency=self.root/'dependency'; dependency.mkdir(); file=dependency/'version'; file.write_text('one')
        self.config=dataclasses.replace(self.config,sandbox=dataclasses.replace(self.config.sandbox,mounts=({'source':str(dependency),'target':'/dependency'},)))
        self.project.config=self.config
        ctx,first=self.submit(); file.write_text('two')
        refused = self.run_job()
        self.assertEqual(refused['status'], 'refused')
        self.assertIn('dependency inputs changed', refused['error'])
        self.assertRegex(refused['error'], r'fingerprint [0-9a-f]{12} -> [0-9a-f]{12}')
        self.assertIn('fresh request after the inputs are stable', refused['error'])
        self.assertNotIn(str(dependency), refused['error'])
        self.assertNotIn('two', refused['error'])
        later=check_jobs.submit(self.context());self.assertNotIn('shared_job',later)
        self.assertNotEqual(first['id'],later['id'])

    def test_dependency_change_during_execution_cannot_pass_or_be_reused(self):
        dependency=self.root/'version'; dependency.write_text('one')
        self.config=dataclasses.replace(self.config,sandbox=dataclasses.replace(self.config.sandbox,mounts=({'source':str(dependency),'target':'/dependency'},)))
        self.project.config=self.config
        ctx,first=self.submit()
        class Changing(FakeSandbox):
            def execute(inner,*args,**kwargs):
                dependency.write_text('two')
                return super().execute(*args,**kwargs)
        check_jobs.run_one(self.project,threading.Event(),sandbox_factory=Changing)
        self.assertFalse(check_jobs.result(ctx,first['id'])['result']['passed'])
        self.assertNotIn('shared_job',check_jobs.submit(self.context()))

    def test_changed_execution_configuration_refusal_is_bounded_and_specific(self):
        ctx, job = self.submit()
        self.project.config = dataclasses.replace(
            self.config, sandbox=dataclasses.replace(
                self.config.sandbox, env={'EXAMPLE': 'new-value-not-for-diagnostics'}))
        refused = self.run_job()
        self.assertEqual(refused['status'], 'refused')
        self.assertIn('execution configuration inputs changed', refused['error'])
        self.assertRegex(refused['error'], r'fingerprint [0-9a-f]{12} -> [0-9a-f]{12}')
        self.assertIn('fresh request after the inputs are stable', refused['error'])
        self.assertNotIn('new-value-not-for-diagnostics', refused['error'])
        self.assertNotIn(str(self.root), refused['error'])
        self.assertFalse(FakeSandbox.calls)

    def test_changed_acceptance_commands_refusal_names_class_without_command_text(self):
        ctx, job = self.submit()
        self.project.verify = ('printf private-command-marker',)
        refused = self.run_job()
        self.assertEqual(refused['status'], 'refused')
        self.assertIn('acceptance command inputs changed', refused['error'])
        self.assertRegex(refused['error'], r'fingerprint [0-9a-f]{12} -> [0-9a-f]{12}')
        self.assertIn('fresh request after the inputs are stable', refused['error'])
        self.assertNotIn('private-command-marker', refused['error'])
        self.assertFalse(FakeSandbox.calls)

    def test_changed_source_commands_or_environment_do_not_share(self):
        ctx,first=self.submit()
        (ctx.workspace/'app.py').write_text('VALUE=4')
        self.assertNotIn('shared_job',check_jobs.submit(self.context()))
        self.config=dataclasses.replace(self.config,sandbox=dataclasses.replace(self.config.sandbox,env={'EXAMPLE':'changed'}))
        self.project.config=self.config
        self.assertNotIn('shared_job',check_jobs.submit(self.context()))

    def test_network_input_disables_reuse(self):
        self.config=dataclasses.replace(self.config,sandbox=dataclasses.replace(self.config.sandbox,network='bridge'))
        self.project.config=self.config
        self.submit(); later=check_jobs.submit(self.context())
        self.assertNotIn('shared_job',later)

    def test_concurrent_submissions_execute_once(self):
        contexts=[self.context(),self.context()]
        with ThreadPoolExecutor(2) as pool:
            jobs=list(pool.map(check_jobs.submit,contexts))
        self.assertEqual(sum('shared_job' not in j for j in jobs),1)
        self.run_job();self.run_job()
        self.assertEqual(len(FakeSandbox.calls),1)

    def test_running_cancellation_preserves_other_subscription(self):
        ctx,first=self.submit();reader=self.context('reviewer')
        second=check_jobs.join(reader,first['id'])
        class Cancelling(FakeSandbox):
            def execute(inner,*args,**kwargs):
                check_jobs.cancel(ctx,first['id'])
                self.assertEqual(check_jobs.raw_read(self.project, first['id'])['status'], 'running')
                self.assertFalse((check_jobs.root(self.project) / first['id'] / 'cancel.json').exists())
                return super().execute(*args,**kwargs)
        check_jobs.run_one(self.project,threading.Event(),sandbox_factory=Cancelling)
        self.assertEqual(check_jobs.read(self.project,first['id'])['status'],'cancelled')
        self.assertTrue(check_jobs.result(reader,second['id'])['result']['passed'])

    def test_shared_ack_does_not_leave_same_role_duplicate_delivery(self):
        ctx,first=self.submit();self.run_job()
        later=self.context();second=check_jobs.submit(later)
        check_jobs.result(later,second['id'])
        check_jobs.acknowledge(self.project,'worker',later.check_results_read)
        self.assertFalse(check_jobs.pending(self.project,'worker'))

    def test_changed_mount_after_completion_cannot_authorize_acceptance(self):
        dep=self.root/'dependency';dep.write_text('one')
        self.config=dataclasses.replace(self.config,sandbox=dataclasses.replace(self.config.sandbox,mounts=({'source':str(dep),'target':'/dep'},)))
        self.project.config=self.config
        ctx,job=self.submit();self.run_job();dep.write_text('two')
        self.assertFalse(check_jobs.result(ctx,job['id'])['accepted_for_current_source'])
        self.assertFalse(check_jobs.available(ctx))

    def test_input_limits_disable_reuse_without_disabling_custom_checks(self):
        dep=self.root/'dependency';dep.write_text('larger than bound')
        self.config=dataclasses.replace(self.config,sandbox=dataclasses.replace(self.config.sandbox,mounts=({'source':str(dep),'target':'/dep'},),check_input_bytes=1))
        self.project.config=self.config
        check_jobs.submit(self.context(), 'echo bounded')
        second=check_jobs.submit(self.context(), 'echo bounded')
        self.assertNotIn('shared_job',second)
        self.assertEqual(self.run_job()['status'],'completed')

    def test_fresh_check_bypasses_completed_evidence(self):
        self.submit();self.run_job()
        fresh=check_jobs.submit(self.context(),fresh=True)
        self.assertNotIn('shared_job',fresh)
        self.run_job();self.assertEqual(len(FakeSandbox.calls),2)

    def test_internal_dependency_symlink_is_bound_to_its_target(self):
        dep=self.root/'deps';dep.mkdir();(dep/'data').write_text('one')
        try:os.symlink('data',dep/'link')
        except OSError:self.skipTest('Symlinks unavailable')
        self.config=dataclasses.replace(self.config,sandbox=dataclasses.replace(self.config.sandbox,mounts=({'source':str(dep),'target':'/dep'},)))
        self.project.config=self.config
        before=check_jobs.environment(self.project);self.assertIsNotNone(before)
        (dep/'data').write_text('two')
        self.assertNotEqual(before,check_jobs.environment(self.project))

    def test_reaped_consumed_wait_does_not_block_future_work(self):
        ctx,job=self.submit();check_jobs.set_wait(self.project,'worker',job['id'])
        self.run_job();check_jobs.result(ctx,job['id'])
        check_jobs.acknowledge(self.project,'worker',ctx.check_results_read)
        shutil.rmtree(check_jobs.root(self.project)/job['id'])
        self.assertFalse(check_jobs.waiting(self.project,'worker'))

    def test_enabling_sharing_keeps_existing_queued_execution_valid(self):
        self.config=dataclasses.replace(self.config,sandbox=dataclasses.replace(self.config.sandbox,check_reuse=False))
        self.project.config=self.config
        ctx,job=self.submit()
        self.project.config=dataclasses.replace(self.config,sandbox=dataclasses.replace(self.config.sandbox,check_reuse=True))
        self.assertEqual(self.run_job()['status'],'completed')
        self.assertTrue(check_jobs.result(ctx,job['id'])['accepted_for_current_source'])
        self.assertFalse(check_jobs.available(ctx))  # Old dependency inputs were not bound.

    def test_disabling_sharing_keeps_bound_queued_execution_valid(self):
        dep, ctx, raw = self.bound_dependency()
        self.project.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, check_reuse=False))
        self.assertIsNone(check_jobs.environment(self.project))
        self.assertEqual(check_jobs.execution_environment(self.project, raw), raw['environment'])
        self.assertEqual(self.run_job()['status'], 'completed')
        self.assertTrue(check_jobs.result(ctx, raw['id'])['accepted_for_current_source'])
        self.assertEqual(check_jobs.available(ctx), [])
        self.assertEqual(check_jobs.available(self.context('reviewer')), [])

    def bound_dependency(self):
        dep = self.root / 'dependency'
        dep.mkdir()
        (dep / 'version').write_text('one')
        self.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, mounts=({'source': str(dep), 'target': '/dep'},),
            check_input_files=2, check_input_bytes=3))
        self.project.config = self.config
        ctx, job = self.submit()
        raw = check_jobs.read(self.project, job['id'])
        self.assertIsNotNone(raw['environment'])
        self.assertEqual(raw['environment_bounds'], {'files': 2, 'bytes': 3})
        return dep, ctx, raw

    def test_lowered_limits_do_not_invalidate_bound_job(self):
        dep, ctx, job = self.bound_dependency()
        self.project.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, check_input_files=1, check_input_bytes=1))
        self.assertIsNone(check_jobs.environment(self.project))
        self.assertEqual(self.run_job()['status'], 'completed')
        self.assertTrue(check_jobs.result(ctx, job['id'])['accepted_for_current_source'])
        self.assertEqual(check_jobs.available(self.context('reviewer')), [])

    def test_bounds_are_metadata_not_job_or_shared_identity(self):
        dep, ctx, job = self.bound_dependency()
        self.project.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, check_input_files=10, check_input_bytes=100))
        ctx.config = self.project.config
        self.assertEqual(check_jobs.execution_key(self.project.config), job['execution'])
        self.assertEqual(check_jobs.submit(ctx)['id'], job['id'])
        shared = check_jobs.submit(self.context())
        self.assertEqual(shared['shared_job'], job['id'])
        raw = check_jobs.read(self.project, shared['id'])
        self.assertEqual(raw['shared_key'], job['shared_key'])
        self.assertEqual(raw['environment_bounds'], job['environment_bounds'])

    def test_changed_dependency_still_refuses_after_sharing_disabled(self):
        dep, ctx, job = self.bound_dependency()
        self.project.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, check_reuse=False, check_input_files=1, check_input_bytes=1))
        (dep / 'version').write_text('two')
        self.assertEqual(self.run_job()['status'], 'refused')
        self.assertFalse(FakeSandbox.calls)
        self.assertFalse(check_jobs.result(ctx, job['id'])['accepted_for_current_source'])

    def test_original_byte_limit_stops_before_hashing_grown_dependency(self):
        dep, ctx, job = self.bound_dependency()
        self.project.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, check_reuse=False, check_input_files=1, check_input_bytes=1))
        (dep / 'version').write_text('larger than original bound')
        with patch.object(check_jobs.hashlib, 'file_digest', side_effect=AssertionError('Over-bound hash')):
            self.assertEqual(self.run_job()['status'], 'refused')
        self.assertFalse(FakeSandbox.calls)

    def test_original_file_limit_stops_directory_enumeration(self):
        dep, ctx, job = self.bound_dependency()
        self.project.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, check_reuse=False, check_input_files=1, check_input_bytes=1))
        original = Path.iterdir
        visited = []
        def children(path):
            if path != dep:
                yield from original(path)
                return
            for name in ('version', 'extra'):
                visited.append(name)
                yield path / name
            self.fail('Enumeration exceeded the original file bound')
        with patch.object(Path, 'iterdir', children):
            self.assertEqual(self.run_job()['status'], 'refused')
        self.assertEqual(visited, ['version', 'extra'])
        self.assertFalse(FakeSandbox.calls)

    def test_original_file_limit_is_global_across_directory_enumeration(self):
        dep = self.root / 'dependency'
        dep.mkdir()
        directories = [dep / name for name in ('a', 'b', 'c')]
        for directory in directories:
            directory.mkdir()
        self.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, mounts=({'source': str(dep), 'target': '/dep'},),
            check_input_files=4, check_input_bytes=1024))
        self.project.config = self.config
        ctx, job = self.submit()
        raw = check_jobs.read(self.project, job['id'])
        self.assertEqual(raw['environment_bounds']['files'], 4)
        self.project.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, check_reuse=False))
        for directory in directories:
            for index in range(4):
                (directory / f'file{index}').write_text('x')
        original = Path.iterdir
        visited = []

        def children(path):
            for child in original(path):
                if path == dep or dep in path.parents:
                    visited.append(child)
                yield child

        with patch.object(Path, 'iterdir', children):
            self.assertEqual(self.run_job()['status'], 'refused')
        # Four bound paths exist at submission; revalidation stops as soon as
        # it observes a fifth, instead of enumerating each subtree up to four.
        self.assertLessEqual(len(visited), 5)
        self.assertFalse(FakeSandbox.calls)

    def test_malformed_retained_bounds_refuse_execution_and_acceptance(self):
        dep, ctx, job = self.bound_dependency()
        self.run_job()
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        completed = read_json(path)
        invalid = [None, [], {}, {'files': 2}, {'files': 2, 'bytes': 3, 'extra': 1}]
        for key in ('files', 'bytes'):
            invalid.extend({**job['environment_bounds'], key: value}
                           for value in (True, False, '2', 2.0, 0, -1, 1099511627777))
        completed.pop('environment_bounds')
        for changes in [{}, *({'environment_bounds': bounds} for bounds in invalid)]:
            with self.subTest(changes=changes):
                write_json(path, {**completed, **changes})
                with patch.object(check_jobs, 'lock', side_effect=AssertionError('Invalid bounds must not scan')):
                    self.assertIsNone(check_jobs.execution_environment(self.project, read_json(path)))
                with self.assertRaises(Denied):
                    check_jobs.result(ctx, job['id'])
        job.pop('environment_bounds')
        write_json(path, job)
        FakeSandbox.calls.clear()
        self.assertEqual(self.run_job()['invalid_producers']['entries'],
                         [{'job_id': job['id'], 'code': 'job_schema'}])
        self.assertFalse(FakeSandbox.calls)

    def test_bound_jobs_still_reject_execution_configuration_changes(self):
        ctx, job = self.submit()
        raw = check_jobs.read(self.project, job['id'])
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        for changes in ({'network': 'bridge'}, {'image': 'sha256:' + 'f' * 64},
                        {'env': {'EXAMPLE': 'changed'}}):
            with self.subTest(changes=changes):
                write_json(path, raw)
                self.project.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
                    self.config.sandbox, check_reuse=False, **changes))
                self.assertEqual(self.run_job()['status'], 'refused')
                self.assertFalse(check_jobs.result(ctx, job['id'])['accepted_for_current_source'])
        self.assertFalse(FakeSandbox.calls)

    def test_unavailable_dependency_identity_cannot_fall_back_to_acceptance(self):
        with patch('mizu.check_jobs.environment',return_value=None):
            ctx,job=self.submit()
        self.assertEqual(self.run_job()['status'],'refused')
        self.assertIsNone(ctx.verification)
        self.assertFalse(FakeSandbox.calls)

    def test_unbound_completed_record_is_not_accepted_under_sharing(self):
        with patch('mizu.check_jobs.environment',return_value=None):
            ctx,job=self.submit()
        directory=check_jobs.root(self.project)/job['id']
        raw=read_json(directory/'job.json');raw.update(status='completed',passed=True)
        write_json(directory/'job.json',raw);write_json(directory/'result.json',{'passed':True})
        self.assertFalse(check_jobs.result(ctx,job['id'])['accepted_for_current_source'])
        self.assertIsNone(ctx.verification)

    def test_handle_and_path_metadata_representations_need_not_match(self):
        dep=self.root/'dependency';dep.write_text('one')
        self.config=dataclasses.replace(self.config,sandbox=dataclasses.replace(self.config.sandbox,mounts=({'source':str(dep),'target':'/dep'},)))
        self.project.config=self.config
        original=os.fstat
        def handle_stat(fd):
            value=original(fd)
            fields={name:getattr(value,name) for name in dir(value) if name.startswith('st_')}
            fields['st_ctime_ns']+=1
            return SimpleNamespace(**fields)
        with patch('mizu.check_jobs.os.fstat',side_effect=handle_stat):
            before=check_jobs.environment(self.project)
            self.assertIsNotNone(before)
            dep.write_text('two')
            after=check_jobs.environment(self.project)
            self.assertIsNotNone(after)
            self.assertNotEqual(before,after)


class SweepProtectionTests(CheckJobFixture):
    """A sweep never removes the container of a running check job.

    The container runtime is mocked, so no container is created, listed or
    removed on the host; only the argv the sweep would issue is observed.
    """

    def _runtime(self, calls):
        def fake(argv, **_):
            calls.append(list(argv))
            if "rm" in argv:
                return Result(0, "", "", "exited", 0.0)
            return Result(0, "abc123 def456\n", "", "exited", 0.0)
        return fake

    def _removals(self, calls):
        return [argv for argv in calls if "rm" in argv]

    def test_a_sweep_refuses_while_a_check_job_runs(self):
        ctx = self.context()
        check_jobs.submit(ctx)
        calls = []
        seen = {}
        runtime = self._runtime(calls)
        project_root = self.project.root
        config = self.config
        exclusion = check_slot_exclusion(project_root, 0)

        class Sweeping(FakeSandbox):
            def execute(self, workspace, script, **kwargs):
                # The sweep runs while the job's own container is live.
                seen['held'] = held(exclusion)
                with patch("mizu.sandbox.run", side_effect=runtime):
                    seen['sweep'] = cleanup(config, project_root, None)
                return super().execute(workspace, script, **kwargs)

        result = check_jobs.run_one(self.project, threading.Event(), sandbox_factory=Sweeping)
        self.assertEqual(result['status'], 'completed')
        self.assertTrue(seen['held'])
        self.assertEqual(seen['sweep'], {"removed": 0, "skipped": "role-active"})
        self.assertEqual(self._removals(calls), [])

    def test_a_sweep_removes_leftovers_once_the_job_ended(self):
        ctx = self.context()
        check_jobs.submit(ctx)
        check_jobs.run_one(self.project, threading.Event(), sandbox_factory=FakeSandbox)
        calls = []
        with patch("mizu.sandbox.run", side_effect=self._runtime(calls)):
            result = cleanup(self.config, self.project.root, None)
        self.assertEqual(result, {"removed": 2})
        self.assertEqual(len(self._removals(calls)), 1)

    def test_a_failed_job_is_interrupted_and_leaves_no_container_or_exclusion(self):
        ctx = self.context()
        check_jobs.submit(ctx)
        calls = []
        with patch("mizu.sandbox.run", side_effect=self._runtime(calls)):
            result = check_jobs.run_one(self.project, threading.Event(), sandbox_factory=BrokenSandbox)
        self.assertEqual(result['status'], 'interrupted')
        self.assertEqual(len(self._removals(calls)), 1)
        # One exclusion file per job would live as long as the project, and
        # every sweep would have to open all of them.
        self.assertEqual(self._exclusions(), [])

    def test_a_job_does_not_start_while_the_runner_slot_is_held(self):
        ctx = self.context()
        job = check_jobs.submit(ctx)
        with lock(check_slot_exclusion(self.project.root, 0), blocking=False):
            result = check_jobs.run_one(self.project, threading.Event(), sandbox_factory=FakeSandbox)
        self.assertEqual(result['status'], 'busy')
        self.assertFalse(FakeSandbox.calls)
        self.assertEqual(check_jobs.read(self.project, job['id'])['status'], 'queued')

    def test_the_recovery_leaves_no_exclusion_of_its_own(self):
        ctx = self.context()
        job = check_jobs.submit(ctx)
        fault = self.config.data / 'check-slots/0.fault.json'
        fault.parent.mkdir(parents=True, exist_ok=True)
        write_json(fault, {'project': self.project.name, 'id': job['id']})
        calls = []
        with patch("mizu.sandbox.run", side_effect=self._runtime(calls)):
            result = check_jobs.recover(self.project)
        self.assertEqual(result['recovered'], [job['id']])
        self.assertEqual(self._exclusions(), [])

    def _exclusions(self):
        """The check exclusions that are not one of the compute slots."""
        locks = self.project.root / 'locks'
        found = sorted(path.name for path in locks.glob('run-check-*.lock'))
        return [name for name in found if not name.startswith('run-check-slot-')]

    def test_a_project_does_not_accumulate_one_exclusion_per_job(self):
        # The sweep takes every exclusion that exists, so a project that
        # keeps one file per job would eventually fail to sweep at all. The
        # runner's exclusions are bounded by the number of compute slots.
        ctx = self.context()
        for _ in range(3):
            check_jobs.submit(self.context())
            check_jobs.run_one(self.project, threading.Event(), sandbox_factory=FakeSandbox)
        locks = self.project.root / 'locks'
        found = [path.name for path in locks.glob('run-check-*.lock')]
        self.assertLessEqual(len(found), self.config.limits.parallel_checks)
        self.assertEqual(self._exclusions(), [])


class CacheInputTests(CheckJobFixture):
    """Bounded fake execution of preserved inputs, independent of dependencies."""
    def setUp(self):
        super().setUp()
        self.config = dataclasses.replace(self.config,
            exclude=(*self.config.exclude, 'target'),
            persistent=self.storage('target'), sandbox=dataclasses.replace(self.config.sandbox, check_reuse=True))
        self.project.config = self.config
        self.project.snapshots.excludes = self.config.exclude
        self.cache = check_jobs.cache_base(self.project) / 'target'

    def test_unfinished_check_returns_only_successfully_staged_directories(self):
        self.seed('previous')
        _, job = self.submit()
        directory = check_jobs.root(self.project) / job['id']
        occupied = directory / 'input/target'
        occupied.mkdir()
        (occupied / 'object').write_text('not staged')
        with patch('mizu.check_jobs.cleanup'):
            self.assertEqual(self.run_job()['status'], 'interrupted')
        self.assertFalse(FakeSandbox.calls)
        self.assertEqual((self.cache / 'object').read_text(), 'previous')
        self.assertFalse((directory / check_jobs.PENDING_IDENTITY_NAME).exists())

        ctx, job = self.submit()

        class Cancelled(FakeSandbox):
            def execute(inner, workspace, script, **kwargs):
                (workspace / 'target/object').write_text('built')
                check_jobs.cancel(ctx, job['id'])
                return super().execute(workspace, script, **kwargs)

        self.assertEqual(self.run_job(Cancelled)['status'], 'cancelled')
        self.assertEqual((self.cache / 'object').read_text(), 'built')
        record = read_json(check_jobs.root(self.project) / job['id'] / 'result.json')
        self.assertNotIn('cache_output', record)

    def test_an_interrupted_check_keeps_diagnostics_on_the_job(self):
        self.seed('previous')
        directory = check_jobs.root(self.project) / 'job-1'
        workspace = directory / 'input'
        workspace.mkdir(parents=True)
        self.cache.replace(workspace / 'target')
        diagnostics = [{'phase': 'input', 'reason': 'unstable'}]
        job = {'id': 'job-1', 'kind': 'verify', 'status': 'interrupted',
               'cache_diagnostics': list(diagnostics)}
        # An interrupted job may have no result record yet.
        check_jobs._execute_publish(self.project, job, directory, self.cache.parent, None)
        self.assertEqual(job['cache_diagnostics'], diagnostics)
        self.assertEqual((self.cache / 'object').read_text(), 'previous')
        self.assertFalse((directory / 'result.json').exists())

    def write_identity(self, files, *, cache_input, newest):
        base = self.cache.parent
        base.mkdir(parents=True, exist_ok=True)
        (base / check_jobs.CACHE_IDENTITY_NAME).write_bytes(fs.canonical(
            {'version': 1, 'cache_input': cache_input, 'output_mtime_ns': newest, 'files': files}))

    def test_unchanged_sources_keep_their_time_and_changed_ones_get_a_newer_one(self):
        self.seed('one')
        current = self.fingerprint()
        workspace = self.root / 'input'
        workspace.mkdir()
        for name, body in (('kept.py', b'kept'), ('changed.py', b'new'), ('added.py', b'added')):
            (workspace / name).write_bytes(body)
        old = 1_000_000_000
        self.write_identity({'kept.py': [fs.digest(b'kept'), 0, old],
                             'changed.py': [fs.digest(b'old'), 0, old]},
                            cache_input=current, newest=5_000_000_000)
        capture = {'files': {name: {'sha256': fs.digest(body), 'bytes': len(body),
                                    'executable': False}
                             for name, body in (('kept.py', b'kept'), ('changed.py', b'new'),
                                                ('added.py', b'added'))}}
        applied = check_jobs.apply_cache_identity(self.project, capture, workspace, current)
        fresh = 5_000_000_000 + fs.MTIME_HINT_STEP_NS
        self.assertEqual((workspace / 'kept.py').stat().st_mtime_ns, old)
        self.assertEqual((workspace / 'changed.py').stat().st_mtime_ns, fresh)
        self.assertEqual((workspace / 'added.py').stat().st_mtime_ns, fresh)
        self.assertEqual(applied, {'kept.py': [fs.digest(b'kept'), 0, old],
                                   'changed.py': [fs.digest(b'new'), 0, fresh],
                                   'added.py': [fs.digest(b'added'), 0, fresh]})

    def test_deleted_wildcard_prerequisite_matches_a_clean_build_after_cache_reset(self):
        make = shutil.which('make')
        if os.name != 'posix' or make is None:
            self.skipTest('GNU Make with a POSIX shell is required')

        makefile = ("SOURCES := $(wildcard src/*.txt)\n"
                    "target/bundle: $(SOURCES)\n"
                    "\t@mkdir -p target\n"
                    "\t@if [ -n \"$(SOURCES)\" ]; then cat $(SOURCES) > $@; else : > $@; fi\n")

        def run_make(directory):
            subprocess.run([make, '-s', '-f', 'Makefile'], cwd=directory, check=True,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            return (directory / 'target' / 'bundle').read_bytes()

        def capture_files(directory, names):
            files = {}
            for name in names:
                body = (directory / name).read_bytes()
                files[name] = {'sha256': fs.digest(body), 'bytes': len(body), 'executable': False}
            return {'files': files}

        built = self.root / 'built'
        (built / 'src').mkdir(parents=True)
        (built / 'Makefile').write_text(makefile)
        (built / 'src' / 'required.txt').write_bytes(b'required\n')
        self.assertEqual(run_make(built), b'required\n')
        old_source, old_output = 1_000_000_000, 5_000_000_000
        for name in ('Makefile', 'src/required.txt'):
            os.utime(built / name, ns=(old_source, old_source))
        os.utime(built / 'target' / 'bundle', ns=(old_output, old_output))
        self.cache.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(built / 'target', self.cache)
        current = self.fingerprint()
        original_capture = capture_files(built, ('Makefile', 'src/required.txt'))
        old_identity = {name: [entry['sha256'], 0, old_source]
                        for name, entry in original_capture['files'].items()}
        self.write_identity(old_identity, cache_input=current, newest=old_output)
        old_cache = self.root / 'old-cache'
        shutil.copytree(self.cache, old_cache)

        submitted = self.root / 'submitted'
        submitted.mkdir()
        (submitted / 'Makefile').write_text(makefile)
        (submitted / 'src').mkdir()
        (submitted / 'src' / 'required.txt').write_bytes(b'required\n')
        (submitted / 'src' / 'required.txt').unlink()
        current_capture = capture_files(submitted, ('Makefile',))

        # GNU Make cannot infer that the empty wildcard used to name a source;
        # its warm answer is the stale output from before deletion.
        warm = self.root / 'warm'
        warm.mkdir()
        (warm / 'Makefile').write_text(makefile)
        shutil.copytree(old_cache, warm / 'target')
        stale = run_make(warm)
        self.assertEqual(stale, b'required\n')

        applied = check_jobs.apply_cache_identity(self.project, current_capture, submitted, current)
        self.assertEqual(set(applied), {'Makefile'})
        self.assertFalse(self.cache.exists())

        # A prior owner can repopulate the cache after submission. Rebinding
        # must compare its source set and discard this old-topology output too.
        self.cache.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(old_cache, self.cache)
        rebound_mtime = old_output + 1_000_000_000
        os.utime(self.cache / 'bundle', ns=(rebound_mtime, rebound_mtime))
        rebound = self.fingerprint()
        self.assertNotEqual(rebound, current)
        self.write_identity(old_identity, cache_input=rebound, newest=rebound_mtime)
        directory = check_jobs.root(self.project) / 'job-race'
        input_tree = directory / 'input'
        input_tree.mkdir(parents=True)
        (input_tree / 'Makefile').write_text(makefile)
        job = {'id': 'job-race', 'cache_input': current,
               'cache_source_set': check_jobs._source_set_digest(current_capture['files'])}
        refresh = check_jobs.refresh_cache_identity(self.project, job)
        self.assertEqual(refresh, job['cache_input'])
        self.assertTrue(job['cache_input_empty'])
        self.assertFalse(self.cache.exists())
        self.assertFalse((directory / check_jobs.PENDING_IDENTITY_NAME).exists())

        clean = self.root / 'clean'
        clean.mkdir()
        (clean / 'Makefile').write_text(makefile)
        clean_result = run_make(clean)
        warm_after_reset = run_make(input_tree)
        self.assertEqual(clean_result, b'')
        self.assertEqual(warm_after_reset, clean_result)
        self.assertNotEqual(warm_after_reset, stale)

    def test_removing_the_last_source_resets_the_retained_cache(self):
        self.seed('one')
        current = self.fingerprint()
        workspace = self.root / 'input'
        workspace.mkdir()
        source = workspace / 'required.txt'
        source.write_bytes(b'required\n')
        old = 1_000_000_000
        os.utime(source, ns=(old, old))
        self.write_identity({'required.txt': [fs.digest(b'required\n'), 0, old]},
                            cache_input=current, newest=5_000_000_000)
        source.unlink()
        applied = check_jobs.apply_cache_identity(
            self.project, {'files': {}}, workspace, current)

        self.assertEqual(applied, {})
        self.assertFalse(self.cache.exists())
        self.assertFalse((self.cache.parent / check_jobs.CACHE_IDENTITY_NAME).exists())

    def test_a_stale_identity_leaves_input_times_untouched(self):
        self.seed('one')
        current = self.fingerprint()
        workspace = self.root / 'input'
        workspace.mkdir()
        source = workspace / 'kept.py'
        source.write_bytes(b'kept')
        before = source.stat().st_mtime_ns
        capture = {'files': {'kept.py': {'sha256': fs.digest(b'kept'), 'bytes': 4,
                                         'executable': False}}}
        self.write_identity({'kept.py': [fs.digest(b'kept'), 0, 1_000_000_000]},
                            cache_input='0' * 64, newest=5_000_000_000)
        applied = check_jobs.apply_cache_identity(self.project, capture, workspace, current)
        self.assertEqual(source.stat().st_mtime_ns, before)
        self.assertEqual(applied['kept.py'], [fs.digest(b'kept'), 0, before])
        self.assertTrue(self.cache.exists())

    def test_a_rebound_cache_discards_prepared_times_for_a_matching_source_set(self):
        self.seed('one')
        current = self.fingerprint()
        directory = check_jobs.root(self.project) / 'job-1'
        workspace = directory / 'input'
        workspace.mkdir(parents=True)
        (workspace / 'kept.py').write_bytes(b'kept')
        capture = {'files': {'kept.py': {'sha256': fs.digest(b'kept'), 'bytes': 4,
                                         'executable': False}}}
        self.write_identity({'kept.py': [fs.digest(b'kept'), 0, 1_000_000_000]},
                            cache_input=current, newest=5_000_000_000)
        applied = check_jobs.apply_cache_identity(self.project, capture, workspace, current)
        pending = directory / check_jobs.PENDING_IDENTITY_NAME
        pending.write_bytes(fs.canonical({'files': applied}))
        # Another check completed after this input was prepared and rebound
        # the matching source identity to its new cache output.
        (self.cache / 'object').write_text('newer')
        os.utime(self.cache / 'object', ns=(9_000_000_000, 9_000_000_000))
        rebound = self.fingerprint()
        self.write_identity({'kept.py': [fs.digest(b'kept'), 0, 1_000_000_000]},
                            cache_input=rebound, newest=9_000_000_000)
        job = {'id': 'job-1', 'cache_input': rebound,
               'cache_source_set': check_jobs._source_set_digest(capture['files'])}
        check_jobs.refresh_cache_identity(self.project, job)
        self.assertGreater((workspace / 'kept.py').stat().st_mtime_ns, 9_000_000_000)
        self.assertFalse(pending.exists())
        self.assertTrue(self.cache.exists())

    def test_a_rebound_cache_without_identity_is_discarded(self):
        self.seed('one')
        directory = check_jobs.root(self.project) / 'job-1'
        workspace = directory / 'input'
        (workspace / 'build').mkdir(parents=True)
        (workspace / 'kept.py').write_bytes(b'kept')
        (workspace / 'build' / 'object').write_bytes(b'built')
        job = {'id': 'job-1', 'cache_input': '0' * 64,
               'cache_source_set': check_jobs._source_set_digest({'kept.py': {}, 'build/object': {}})}
        check_jobs.refresh_cache_identity(self.project, job)
        self.assertTrue(job['cache_input_empty'])
        self.assertFalse(self.cache.exists())
        self.assertFalse((directory / check_jobs.PENDING_IDENTITY_NAME).exists())

    def _publish_completed(self, record):
        self.seed('one')
        directory = check_jobs.root(self.project) / 'job-1'
        workspace = directory / 'input'
        workspace.mkdir(parents=True)
        self.cache.replace(workspace / 'target')
        (workspace / 'target' / 'object').write_text('built')
        os.utime(workspace / 'target' / 'object', ns=(7_000_000_000, 7_000_000_000))
        files = {'kept.py': [fs.digest(b'kept'), 0, 1_000_000_000]}
        (directory / check_jobs.PENDING_IDENTITY_NAME).write_bytes(fs.canonical({'files': files}))
        job = {'id': 'job-1', 'kind': 'verify', 'status': 'completed'}
        check_jobs._execute_publish(self.project, job, directory, self.cache.parent, record)
        return directory, files

    def test_a_completed_check_keeps_the_source_identity(self):
        record = {'unchanged_during_verification': True, 'dependencies_unchanged': True}
        directory, files = self._publish_completed(record)
        identity = json.loads((self.cache.parent / check_jobs.CACHE_IDENTITY_NAME).read_bytes())
        self.assertEqual(identity['cache_input'], record['cache_output'])
        self.assertEqual(identity['output_mtime_ns'], 7_000_000_000)
        self.assertEqual(identity['files'], files)
        self.assertFalse((directory / check_jobs.PENDING_IDENTITY_NAME).exists())

    def test_a_changed_source_discards_the_identity(self):
        record = {'unchanged_during_verification': False, 'dependencies_unchanged': True}
        directory, _ = self._publish_completed(record)
        self.assertFalse((self.cache.parent / check_jobs.CACHE_IDENTITY_NAME).exists())
        self.assertFalse((directory / check_jobs.PENDING_IDENTITY_NAME).exists())

    def fingerprint(self):
        with check_jobs.cache_guard(self.project):
            return check_jobs.cache_input(self.project)

    def bind_current_cache(self, context):
        capture = self.project.snapshots.capture_files(context.workspace)
        files = {name: [entry['sha256'], int(entry['executable']),
                        (context.workspace / name).stat().st_mtime_ns]
                 for name, entry in capture['files'].items()}
        newest = check_jobs._retained_output_time(self.project)
        self.write_identity(files, cache_input=self.fingerprint(), newest=newest or 0)

    def seed(self, content='one'):
        self.cache.mkdir(parents=True, exist_ok=True)
        (self.cache / 'object').write_text(content)

    def measured_submission_steps(self, context):
        original = acceptance._jobs
        steps = []

        @contextmanager
        def measured(project, *, locked=False):
            with original(project, locked=locked) as db:
                count = [0]
                db.set_progress_handler(lambda: count.__setitem__(0, count[0] + 1) or 0, 1)
                try:
                    yield db
                finally:
                    db.set_progress_handler(None, 0)
                    steps.append(count[0])

        with patch.object(acceptance, '_jobs', measured):
            job = check_jobs.submit(context, fresh=True)
        return sum(steps), job

    def test_submission_lookup_work_does_not_grow_with_unrelated_retained_jobs(self):
        self.seed()
        baseline_context = self.context()
        baseline, baseline_job = self.measured_submission_steps(baseline_context)
        self.assertEqual(self.run_job()['status'], 'completed')
        check_jobs.acknowledge(self.project, baseline_context.role.name, [baseline_job['id']])

        # These successful custom results are retained for a different exact
        # execution key and have no request-identity relation to verify.
        for index in range(32):
            context = self.context()
            job = check_jobs.submit(context, script=f'echo retained-{index}', kind='exec')
            self.assertEqual(self.run_job()['status'], 'completed')
            check_jobs.acknowledge(self.project, context.role.name, [job['id']])
        self.assertGreaterEqual(len(list(check_jobs.root(self.project).glob('*/job.json'))), 32)

        measured, _job = self.measured_submission_steps(self.context())
        # A table scan over retained job history crosses this allowance; indexed
        # exact-request, current-pending and current-lifecycle probes remain flat.
        self.assertLessEqual(measured, baseline + 128)

    def test_missing_sequence_blocks_replay_and_sharing_even_with_sequenced_history(self):
        ctx = self.context()
        first = check_jobs.submit(ctx)
        self.assertEqual(self.run_job()['status'], 'completed')
        self.seed('changed')
        active = check_jobs.submit(ctx)
        self.assertEqual(active['status'], 'queued')
        records = [acceptance.read_job(self.project, job['id']) for job in (first, active)]
        self.assertEqual([r['request_sequence'] for r in records], [0, 1])
        for record in records:
            with self.subTest(sequence=record['request_sequence']):
                path = check_jobs.root(self.project) / record['id'] / 'job.json'
                write_json(path, {k: v for k, v in record.items() if k != 'request_sequence'})
                with self.assertRaises(acceptance.InvalidProducer):
                    check_jobs.read(self.project, record['id'])
                with self.assertRaises(Denied):
                    check_jobs.submit(ctx)
                with self.assertRaises(Denied):
                    check_jobs.submit(self.context('reviewer'))
                write_json(path, record)

    def test_absent_empty_and_changed_bytes_are_distinct_inputs(self):
        environment = check_jobs.environment(self.project)
        absent = self.fingerprint()
        self.assertIsNotNone(absent)
        # Parent directory presence is not presence of a configured input.
        self.cache.parent.mkdir(parents=True)
        self.assertEqual(self.fingerprint(), absent)
        self.cache.mkdir()
        empty = self.fingerprint()
        self.seed()
        present = self.fingerprint()
        (self.cache / 'object').write_text('two')
        changed = self.fingerprint()
        self.assertEqual(len({absent, empty, present, changed}), 4)
        self.assertEqual(check_jobs.environment(self.project), environment)
        self.assertEqual(self.fingerprint(), changed)
        # Exercise the portable read fallback even on POSIX.
        with patch('mizu.platform.HAS_OPENAT', False):
            self.assertEqual(self.fingerprint(), changed)

    def test_owned_cache_queues_and_binds_before_staging(self):
        self.seed('before')
        ctx = self.context()
        owner = check_jobs.submit(self.context())
        entered, release = threading.Event(), threading.Event()
        outcome = []
        class Owner(FakeSandbox):
            def execute(inner, workspace, script, **kwargs):
                (workspace / 'target/object').write_text('execution-start')
                entered.set()
                if not release.wait(10):
                    raise RuntimeError('test barrier timed out')
                return super().execute(workspace, script, **kwargs)
        thread = threading.Thread(target=lambda: outcome.append(self.run_job(Owner)))
        thread.start()
        try:
            self.assertTrue(entered.wait(10))
            with patch.object(check_jobs, 'cache_input', side_effect=AssertionError('unexpected fingerprint')):
                started = time.monotonic()
                pending = check_jobs.submit(ctx)
                self.assertLess(time.monotonic() - started, 5)
                self.assertEqual(check_jobs.submit(ctx)['id'], pending['id'])
            self.assertNotEqual(pending['id'], owner['id'])
            path = check_jobs.root(self.project) / pending['id'] / 'job.json'
            raw = acceptance.read_job(self.project, pending['id'])
            self.assertTrue(raw['cache_binding_pending'])
            self.assertNotIn('cache_input', raw)
            self.assertNotIn('shared_key', raw)
            self.assertFalse(check_jobs.reusable(raw))
            self.assertNotIn(pending['id'], [j['id'] for j in check_jobs.available(self.context('reviewer'), validate=False)])
            self.assertEqual(acceptance._inspect_evidence(self.project, raw), (None, None))
            self.assertEqual(len(list(check_jobs.root(self.project).glob('*/job.json'))), 2)
            self.assertEqual(check_jobs.run_one(self.project, threading.Event(), sandbox_factory=FakeSandbox)['status'], 'busy')
        finally:
            release.set()
            thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(outcome[0]['status'], 'completed')
        expected = self.fingerprint()
        self.assertNotIn(pending['id'], [j['id'] for j in check_jobs.available(self.context('reviewer'))])
        with self.assertRaises(Denied):
            check_jobs.join(self.context('reviewer'), pending['id'])
        # Replay before execution remains the same request even with the lock free.
        with patch.object(check_jobs, 'cache_input', side_effect=AssertionError('retry must not fingerprint')):
            self.assertEqual(check_jobs.submit(ctx)['id'], pending['id'])
        real_replace = Path.replace
        def observe_move(source, target):
            if source == self.cache:
                stored = read_json(path)
                self.assertEqual(stored['cache_input'], expected)
                self.assertNotIn('cache_binding_pending', stored)
                self.assertEqual(stored['status'], 'running')
                with self.assertRaises(check_jobs.CacheOwned):
                    with check_jobs.cache_guard(self.project, blocking=False):
                        pass
            return real_replace(source, target)
        with patch.object(Path, 'replace', observe_move):
            self.assertEqual(self.run_job()['status'], 'completed')
        result = check_jobs.result(ctx, pending['id'])
        self.assertEqual(result['result']['cache_input'], expected)
        self.assertTrue(result['accepted_for_current_source'])
        self.assertEqual((self.cache / 'object').read_text(), 'execution-start')
        (self.cache / 'object').write_text('later')
        later = check_jobs.submit(ctx)
        self.assertNotEqual(later['id'], pending['id'])
        self.assertNotIn('shared_job', later)

    def test_replay_after_binding_and_start_keeps_request_identity(self):
        self.seed('initial')
        ctx = self.context()
        self.bind_current_cache(ctx)
        with check_jobs.cache_guard(self.project):
            job = check_jobs.submit(ctx)
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        request = acceptance.read_job(self.project, job['id'])['cache_request']
        self.seed('actual-start')
        self.bind_current_cache(ctx)
        expected = self.fingerprint()
        entered, release = threading.Event(), threading.Event()
        outcomes = []
        class Held(FakeSandbox):
            def execute(inner, workspace, script, **kwargs):
                entered.set()
                if not release.wait(10):
                    raise RuntimeError('test barrier timed out')
                return super().execute(workspace, script, **kwargs)
        runner = threading.Thread(target=lambda: outcomes.append(self.run_job(Held)))
        runner.start()
        try:
            self.assertTrue(entered.wait(10))
            stored = acceptance.read_job(self.project, job['id'])
            self.assertEqual(stored['status'], 'running')
            self.assertEqual(stored['cache_input'], expected)
            self.assertEqual(stored['cache_request'], request)
            self.assertNotIn('cache_binding_pending', stored)
            with patch.object(check_jobs, 'cache_input', side_effect=AssertionError('retry fingerprinted')):
                self.assertEqual(check_jobs.submit(ctx)['id'], job['id'])
        finally:
            release.set()
            runner.join(10)
        self.assertFalse(runner.is_alive())
        self.assertEqual(outcomes[0]['status'], 'completed')
        self.assertEqual(read_json(path)['cache_request'], request)
        new = check_jobs.submit(ctx)
        self.assertNotEqual(new['id'], job['id'])
        self.assertEqual(new.get('shared_job'), job['id'])
        self.assertEqual(new['status'], 'completed')
        self.assertTrue(check_jobs.result(ctx, new['id'])['accepted_for_current_source'])
        self.assertEqual(check_jobs.result(ctx, job['id'])['status'], 'completed')

    def test_request_identity_distinguishes_inputs_and_owner(self):
        ctx = self.context()
        with check_jobs.cache_guard(self.project):
            first = check_jobs.submit(ctx)
            self.assertEqual(first['id'], check_jobs.submit(ctx)['id'])
            self.assertNotEqual(first['id'], check_jobs.submit(ctx, fresh=True)['id'])
            with patch.object(check_jobs, 'environment', return_value='a' * 64):
                self.assertNotEqual(first['id'], check_jobs.submit(ctx)['id'])
            previous = self.project.config
            try:
                self.project.config = dataclasses.replace(previous, sandbox=dataclasses.replace(
                    previous.sandbox, check_input_bytes=previous.sandbox.check_input_bytes - 1))
                self.assertNotEqual(first['id'], check_jobs.submit(ctx)['id'])
            finally:
                self.project.config = previous
            reviewer = self.context('reviewer')
            reviewer.run_dir = ctx.run_dir
            reviewer.role = dataclasses.replace(reviewer.role, capabilities=(*reviewer.role.capabilities, 'verify'))
            self.assertNotEqual(first['id'], check_jobs.submit(reviewer)['id'])
            (ctx.workspace / 'app.py').write_text('changed source\n')
            self.assertNotEqual(first['id'], check_jobs.submit(ctx)['id'])

    def test_reuse_disabled_terminal_resubmission_creates_new_demand(self):
        self.config = dataclasses.replace(self.config,
            sandbox=dataclasses.replace(self.config.sandbox, check_reuse=False))
        self.project.config = self.config
        ctx = self.context()
        self.seed('stable')
        first = check_jobs.submit(ctx)
        self.assertNotIn('shared_job', first)
        self.assertIsNone(check_jobs.read(self.project, first['id'])['environment'])
        first_input = self.fingerprint()
        self.assertEqual(check_jobs.read(self.project, first['id'])['cache_input'], first_input)
        self.assertEqual(self.run_job()['status'], 'completed')

        # A terminal request is not replayed; without reuse, a new demand runs.
        second = check_jobs.submit(ctx)
        self.assertNotEqual(second['id'], first['id'])
        self.assertNotIn('shared_job', second)
        self.assertEqual(check_jobs.read(self.project, second['id'])['cache_input'], first_input)
        self.assertEqual(self.run_job()['status'], 'completed')

        # Changed cache after terminal creates another demand; retries of that
        # unresolved request coalesce to its stable request ID.
        (self.cache / 'object').write_text('changed')
        third = check_jobs.submit(ctx)
        self.assertNotEqual(third['id'], second['id'])
        self.assertNotIn('shared_job', third)
        self.assertEqual(check_jobs.submit(ctx)['id'], third['id'])
        stored = check_jobs.read(self.project, third['id'])
        self.assertNotEqual(stored['cache_input'], first_input)
        self.assertEqual(stored['fresh'], False)
        self.assertEqual(stored['environment_bounds'],
                         {'files': self.config.sandbox.check_input_files,
                          'bytes': self.config.sandbox.check_input_bytes})
        self.assertEqual(stored['inputs_bound_required'], False)

    def test_bound_distinct_requests_do_not_coalesce(self):
        self.seed('same-cache')
        ctx = self.context()
        first = check_jobs.submit(ctx)
        self.assertNotEqual(check_jobs.submit(ctx, fresh=True)['id'], first['id'])
        previous = self.project.config
        try:
            self.project.config = dataclasses.replace(previous, sandbox=dataclasses.replace(
                previous.sandbox, check_input_bytes=previous.sandbox.check_input_bytes - 1))
            self.assertNotEqual(check_jobs.submit(ctx)['id'], first['id'])
        finally:
            self.project.config = previous
        reviewer = self.context('reviewer')
        reviewer.run_dir = ctx.run_dir
        reviewer.role = dataclasses.replace(reviewer.role, capabilities=(*reviewer.role.capabilities, 'verify'))
        self.assertNotEqual(check_jobs.submit(reviewer)['id'], first['id'])
        try:
            self.project.config = dataclasses.replace(previous, sandbox=dataclasses.replace(
                previous.sandbox, check_reuse=False))
            self.assertNotEqual(check_jobs.submit(ctx)['id'], first['id'])
        finally:
            self.project.config = previous
        self.assertEqual(check_jobs.submit(ctx)['id'], first['id'])

    def test_retained_environment_bounds_accept_one_and_reject_zero(self):
        sandbox = dataclasses.replace(self.config.sandbox, check_input_files=1, check_input_bytes=1)
        self.config = dataclasses.replace(self.config, sandbox=sandbox)
        self.project.config = self.config
        ctx = self.context()
        with check_jobs.cache_guard(self.project):
            job = check_jobs.submit(ctx)
            path = check_jobs.root(self.project) / job['id'] / 'job.json'
            original = read_json(path)
            self.assertEqual(original['environment_bounds'], {'files': 1, 'bytes': 1})
            self.assertEqual(acceptance.read_job(self.project, job['id'])['environment_bounds'],
                             {'files': 1, 'bytes': 1})
            for field in ('files', 'bytes'):
                for invalid in (0, -1):
                    bounds = dict(original['environment_bounds'])
                    bounds[field] = invalid
                    with self.subTest(field=field, invalid=invalid):
                        write_json(path, {**original, 'environment_bounds': bounds})
                        with self.assertRaises(acceptance.InvalidProducer):
                            acceptance.read_job(self.project, job['id'])
            write_json(path, original)

    def test_lookup_refuses_corrupt_request_identity_fields(self):
        ctx = self.context()
        with check_jobs.cache_guard(self.project):
            job = check_jobs.submit(ctx)
            path = check_jobs.root(self.project) / job['id'] / 'job.json'
            original = read_json(path)
            # A valid but different mode still cannot coalesce with this demand.
            write_json(path, {**original, 'fresh': True})
            self.assertEqual(acceptance.read_job(self.project, job['id'])['fresh'], True)
            with self.assertRaises(Denied):
                check_jobs.submit(ctx)
            write_json(path, original)
            for changes in ({'request_sequence': False}, {'request_sequence': 1},
                            {'fresh': None}, {'fresh': 1}, {'fresh': 'yes'},
                            {'environment_bounds': None}, {'environment_bounds': {'files': 1}},
                            {'environment_bounds': {'files': True, 'bytes': 1}},
                            {'environment_bounds': {'files': 1, 'bytes': 1, 'extra': 1}},
                            {'inputs_bound_required': None}, {'inputs_bound_required': 1}):
                with self.subTest(changes=changes):
                    write_json(path, {**original, **changes})
                    with self.assertRaises(acceptance.InvalidProducer):
                        acceptance.read_job(self.project, job['id'])
                    with self.assertRaises(Denied):
                        check_jobs.submit(ctx)
            write_json(path, original)
            self.assertEqual(check_jobs.submit(ctx)['id'], job['id'])

    def test_removed_cache_refuses_old_requests_without_stranding_them(self):
        bound = check_jobs.submit(self.context())
        with check_jobs.cache_guard(self.project):
            pending = check_jobs.submit(self.context(), fresh=True)
        self.project.config = dataclasses.replace(self.config, persistent={})
        forget_ledger(self.project.root)
        for result in (self.run_job(), self.run_job()):
            self.assertEqual(result['status'], 'refused')
            self.assertIn('execution configuration', result['error'])
        self.assertEqual(self.run_job()['status'], 'idle')
        self.assertFalse(FakeSandbox.calls)
        for job in (bound, pending):
            stored = acceptance.read_job(self.project, job['id'])
            self.assertEqual(stored['status'], 'refused')
            # A request claiming storage under the current storage-free
            # execution is still contradictory, pending or already bound.
            stored['execution'] = check_jobs.execution_key(self.project.config)
            write_json(check_jobs.root(self.project) / job['id'] / 'job.json', stored)
            with self.assertRaises(acceptance.InvalidProducer):
                acceptance.read_job(self.project, job['id'])

    def test_shared_subscription_with_pending_or_unbound_original_is_refused(self):
        self.seed('shared-original')
        first_ctx = self.context()
        first = check_jobs.submit(first_ctx)
        second_ctx = self.context()
        second = check_jobs.submit(second_ctx)
        self.assertEqual(second['shared_job'], first['id'])
        orig_path = check_jobs.root(self.project) / first['id'] / 'job.json'
        orig_raw = read_json(orig_path)
        # Corrupt the original to a pending marker: the subscription is impossible.
        pending = {**orig_raw}
        pending.pop('cache_input', None)
        pending.pop('shared_key', None)
        pending['cache_binding_pending'] = 1
        pending['status'] = 'queued'
        write_json(orig_path, pending)
        with self.assertRaises(Denied):
            check_jobs.submit(second_ctx)
        # Corrupt the original to an unbound legacy record: also refused, never reused.
        unbound = {**orig_raw}
        unbound.pop('cache_input', None)
        write_json(orig_path, unbound)
        with self.assertRaises(Denied):
            check_jobs.submit(second_ctx)
        # Restore and verify the subscription is usable again.
        write_json(orig_path, orig_raw)
        self.assertEqual(check_jobs.submit(second_ctx)['id'], second['id'])
        self.assertFalse(check_jobs.reusable(acceptance.read_job(self.project, second['id'])) is True and 'cache_binding_pending' in acceptance.read_job(self.project, second['id']))

    def test_subscription_stores_subscriber_request_identity(self):
        self.seed('sub-fields')
        first_ctx = self.context()
        first = check_jobs.submit(first_ctx)
        first_raw = acceptance.read_job(self.project, first['id'])
        previous = self.project.config
        try:
            self.project.config = dataclasses.replace(previous, sandbox=dataclasses.replace(
                previous.sandbox, check_input_bytes=previous.sandbox.check_input_bytes - 1))
            second_ctx = self.context()
            second = check_jobs.submit(second_ctx)
            self.assertEqual(second.get('shared_job'), first['id'])
            sub = acceptance.read_job(self.project, second['id'])
            self.assertNotEqual(sub['cache_request'], first_raw['cache_request'])
            self.assertEqual(sub['fresh'], False)
            self.assertEqual(sub['environment_bounds'],
                             {'files': previous.sandbox.check_input_files,
                              'bytes': previous.sandbox.check_input_bytes - 1})
            self.assertEqual(sub['inputs_bound_required'], previous.sandbox.check_reuse)
            self.assertNotEqual(sub['environment_bounds'], first_raw['environment_bounds'])
        finally:
            self.project.config = previous
        # Fresh mode is also subscriber-owned: a fresh execution is reused by a later non-fresh demand.
        self.seed('fresh-sub')
        fresh_ctx = self.context()
        fresh_job = check_jobs.submit(fresh_ctx, fresh=True)
        later_ctx = self.context()
        shared = check_jobs.submit(later_ctx)
        self.assertEqual(shared['shared_job'], fresh_job['id'])
        sub = acceptance.read_job(self.project, shared['id'])
        orig = acceptance.read_job(self.project, fresh_job['id'])
        self.assertEqual(orig['fresh'], True)
        self.assertEqual(sub['fresh'], False)
        self.assertNotEqual(sub['cache_request'], orig['cache_request'])

    def test_changed_cache_binds_at_execution_but_keeps_request_identity(self):
        self.config = dataclasses.replace(self.config,
            sandbox=dataclasses.replace(self.config.sandbox, check_reuse=False))
        self.project.config = self.config
        ctx = self.context()
        self.seed('enqueue-identity')
        self.bind_current_cache(ctx)
        job = check_jobs.submit(ctx)
        before = acceptance.read_job(self.project, job['id'])
        self.assertIsNone(before['environment'])
        enqueue_input = before['cache_input']
        request = before['cache_request']
        fresh = before['fresh']
        bounds = dict(before['environment_bounds'])
        reuse = before['inputs_bound_required']
        self.seed('execution-identity')
        self.bind_current_cache(ctx)
        execution_input = self.fingerprint()
        self.assertNotEqual(execution_input, enqueue_input)
        self.assertEqual(self.run_job()['status'], 'completed')
        self.assertTrue(FakeSandbox.calls)
        after = acceptance.read_job(self.project, job['id'])
        self.assertEqual(after['cache_request'], request)
        self.assertEqual(after['fresh'], fresh)
        self.assertEqual(after['environment_bounds'], bounds)
        self.assertEqual(after['inputs_bound_required'], reuse)
        self.assertEqual(after['cache_input'], execution_input)
        self.assertNotIn('cache_binding_pending', after)
        self.assertEqual(check_jobs.result(ctx, job['id'])['result']['cache_input'], execution_input)
        # Unrelated execution inputs still refuse even with sharing disabled.
        later_ctx = self.context()
        later = check_jobs.submit(later_ctx)
        self.config = dataclasses.replace(self.config,
            limits=dataclasses.replace(self.config.limits, command_seconds=self.config.limits.command_seconds + 1))
        self.project.config = self.config
        self.assertEqual(self.run_job()['status'], 'refused')
        self.assertFalse(check_jobs.result(later_ctx, later['id'])['accepted_for_current_source'])
        self.assertNotIn('acceptance_scope', check_jobs.read(self.project, later['id']))

    def test_cache_subscription_tracks_execution_start_binding(self):
        self.seed('enqueue')
        first_ctx = self.context()
        self.bind_current_cache(first_ctx)
        first = check_jobs.submit(first_ctx)
        second_ctx = self.context()
        second = check_jobs.submit(second_ctx)
        self.assertEqual(second['shared_job'], first['id'])
        self.seed('start')
        self.bind_current_cache(first_ctx)
        expected = self.fingerprint()
        self.assertEqual(self.run_job()['status'], 'completed')
        self.assertEqual(check_jobs.read(self.project, second['id'])['cache_input'], expected)
        self.assertTrue(check_jobs.result(second_ctx, second['id'])['accepted_for_current_source'])

    def test_cancelled_request_is_not_replayed(self):
        ctx = self.context()
        with check_jobs.cache_guard(self.project):
            first = check_jobs.submit(ctx)
            check_jobs.cancel(ctx, first['id'])
            second = check_jobs.submit(ctx)
            self.assertNotEqual(first['id'], second['id'])
            self.assertEqual(check_jobs.submit(ctx)['id'], second['id'])
        self.assertEqual(check_jobs.read(self.project, first['id'])['status'], 'cancelled')

    def test_started_request_is_interrupted_not_rebound_on_recovery(self):
        ctx = self.context()
        with check_jobs.cache_guard(self.project):
            job = check_jobs.submit(ctx)
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        raw = read_json(path)
        raw.pop('cache_binding_pending')
        raw.update(status='running', cache_input='a' * 64, shared_key='b' * 64)
        write_json(path, raw)
        with check_jobs.cache_guard(self.project):
            self.project.config = dataclasses.replace(self.config, persistent={})
            self.assertEqual(self.run_job()['status'], 'busy')
        with patch.object(check_jobs, 'cache_input', side_effect=AssertionError('rebound started execution')), \
                patch.object(check_jobs, 'cleanup'):
            self.assertEqual(self.run_job()['status'], 'interrupted')
        stored = read_json(path)
        self.assertEqual(stored['cache_input'], 'a' * 64)
        self.assertEqual(stored['shared_key'], 'b' * 64)
        self.assertFalse(FakeSandbox.calls)

    def test_lookup_refuses_mismatched_or_malformed_records(self):
        ctx = self.context()
        with check_jobs.cache_guard(self.project):
            job = check_jobs.submit(ctx)
            path = check_jobs.root(self.project) / job['id'] / 'job.json'
            raw = read_json(path)
            raw['code_digest'] = 'a' * 64
            write_json(path, raw)
            with self.assertRaises(Denied):
                check_jobs.submit(ctx)
            # A malformed record on the lookup path fails closed too.
            path.write_text('{invalid')
        forget_ledger(self.project.root)
        with self.assertRaises(Denied):
            check_jobs.submit(self.context(), fresh=True)

    def test_legacy_missing_binding_without_request_marker_is_refused(self):
        ctx = self.context()
        job = check_jobs.submit(ctx)
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        raw = read_json(path)
        raw.pop('cache_input')
        raw.pop('cache_request')
        raw.pop('request_sequence', None)
        write_json(path, raw)
        self.assertEqual(self.run_job()['status'], 'refused')
        self.assertFalse(FakeSandbox.calls)
        self.assertNotIn('acceptance_scope', read_json(path))



    def test_pending_marker_validation_cancel_and_unbindable(self):
        ctx = self.context()
        with check_jobs.cache_guard(self.project):
            job = check_jobs.submit(ctx)
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        raw = read_json(path)
        for changes in ({'cache_binding_pending': 0}, {'cache_binding_pending': False},
                        {'cache_binding_pending': True}, {'cache_binding_pending': 2},
                        {'cache_input': None}, {'shared_key': None}, {'kind': 'experiment'},
                        {'status': 'completed'}, {'cache_request': None},
                        {'acceptance_scope': {}}):
            with self.subTest(changes=changes):
                write_json(path, {**raw, **changes})
                with self.assertRaises(acceptance.InvalidProducer):
                    acceptance.read_job(self.project, job['id'])
        for diagnostics in (None, [{}], [{'phase': 'input', 'reason': 'unknown'}],
                            [{'phase': 'input', 'reason': 'unstable', 'path': '/absolute'}],
                            [{'phase': 'input', 'reason': 'unstable', 'path': 'target/../other'}],
                            [{'phase': 'input', 'reason': 'unstable'},
                             {'phase': 'output', 'reason': 'reset_failed'},
                             {'phase': 'input', 'reason': 'unstable'}]):
            with self.subTest(diagnostics=diagnostics):
                write_json(path, {**raw, 'cache_diagnostics': diagnostics})
                with self.assertRaises(acceptance.InvalidProducer):
                    acceptance.read_job(self.project, job['id'])
                with self.assertRaises(Denied):
                    check_jobs.summary({**raw, 'cache_diagnostics': diagnostics}, self.project)
        write_json(path, raw)
        self.seed('unbounded')
        with patch.object(check_jobs, 'cache_input', return_value=None):
            self.assertEqual(self.run_job()['status'], 'refused')
        self.assertFalse(FakeSandbox.calls)
        self.assertNotIn('acceptance_scope', read_json(path))
        self.assertEqual(check_jobs.read(self.project, job['id'])['cache_diagnostics'],
                         [{'phase': 'input', 'reason': 'reset_failed'}])
        with check_jobs.cache_guard(self.project):
            other = check_jobs.submit(ctx)
            self.assertNotEqual(other['id'], job['id'])
            check_jobs.cancel(ctx, other['id'])
        self.assertEqual(check_jobs.read(self.project, other['id'])['status'], 'cancelled')

    def test_pending_requests_obey_queue_bound_and_replay(self):
        self.config = dataclasses.replace(self.config,
            limits=dataclasses.replace(self.config.limits, check_pending=1))
        self.project.config = self.config
        ctx = self.context()
        with check_jobs.cache_guard(self.project):
            job = check_jobs.submit(ctx)
            self.assertEqual(check_jobs.submit(ctx)['id'], job['id'])
            with self.assertRaises(Busy):
                check_jobs.submit(ctx, fresh=True)
            check_jobs.cancel(ctx, job['id'])
            self.assertEqual(check_jobs.raw_read(self.project, job['id'])['status'], 'cancelled')
            replacement = check_jobs.submit(ctx)
            self.assertNotEqual(replacement['id'], job['id'])
            self.assertEqual(check_jobs.submit(ctx)['id'], replacement['id'])
            with self.assertRaises(Busy):
                check_jobs.submit(ctx, fresh=True)
            check_jobs.cancel(ctx, replacement['id'])
        self.assertEqual(self.run_job()['status'], 'idle')
        self.assertFalse(FakeSandbox.calls)
        fresh = check_jobs.submit(ctx, fresh=True)
        self.assertNotIn(fresh['id'], (job['id'], replacement['id']))

    def test_non_ownership_errors_do_not_queue(self):
        ctx = self.context()
        with patch.object(check_jobs, 'cache_input', side_effect=Denied('bad cache')):
            with self.assertRaises(Denied):
                check_jobs.submit(ctx)
        self.assertEqual(list(check_jobs.root(self.project).glob('*/job.json')), [])

    def test_same_run_replay_survives_cache_changes_until_terminal(self):
        ctx = self.context()
        absent = check_jobs.submit(ctx)
        self.seed()
        self.assertEqual(check_jobs.submit(ctx)['id'], absent['id'])
        self.assertEqual(self.run_job()['status'], 'completed')
        self.seed('two')
        changed = check_jobs.submit(ctx)
        self.assertNotEqual(changed['id'], absent['id'])
        self.assertNotIn('shared_job', changed)
        self.assertEqual(check_jobs.submit(ctx)['id'], changed['id'])

    def test_shared_candidates_and_join_revalidate_cache_input(self):
        self.seed()
        first = check_jobs.submit(self.context())
        reader = self.context('reviewer')
        self.assertEqual(check_jobs.available(reader)[0]['id'], first['id'])
        self.assertEqual(check_jobs.join(reader, first['id'])['shared_job'], first['id'])
        (self.cache / 'object').write_text('two')
        self.assertEqual(check_jobs.available(reader), [])
        with self.assertRaises(Denied):
            check_jobs.join(reader, first['id'])
        new = check_jobs.submit(self.context())
        self.assertNotIn('shared_job', new)

    def test_join_rechecks_after_discovery_before_queue_lookup(self):
        first = check_jobs.submit(self.context())
        reader = self.context('reviewer')
        available = check_jobs.available
        def changed(*args, **kwargs):
            candidates = available(*args, **kwargs)
            self.seed()
            return candidates
        with patch.object(check_jobs, 'available', side_effect=changed):
            with self.assertRaises(Denied):
                check_jobs.join(reader, first['id'])

    def test_changed_queued_input_binds_at_execution_start(self):
        observed = []
        class Observing(FakeSandbox):
            def execute(inner, workspace, script, **kwargs):
                artifact = workspace / 'target/object'
                observed.append(artifact.read_text() if artifact.exists() else None)
                return super().execute(workspace, script, **kwargs)
        self.seed('one')
        ctx = self.context()
        self.bind_current_cache(ctx)
        job = check_jobs.submit(ctx)
        enqueue_input = check_jobs.read(self.project, job['id'])['cache_input']
        self.assertEqual(enqueue_input, self.fingerprint())
        (self.cache / 'object').write_text('two')
        self.bind_current_cache(ctx)
        execution_input = self.fingerprint()
        self.assertNotEqual(execution_input, enqueue_input)
        self.assertEqual(self.run_job(Observing)['status'], 'completed')
        # The runner staged the changed cache, not the enqueue-time tree.
        self.assertEqual(observed, ['two'])
        record = check_jobs.read(self.project, job['id'])
        self.assertEqual(record['cache_input'], execution_input)
        self.assertEqual(record['status'], 'completed')
        result = check_jobs.result(ctx, job['id'])
        self.assertTrue(result['accepted_for_current_source'])
        self.assertEqual(result['result']['cache_input'], execution_input)
        self.assertEqual(record['acceptance_scope']['cache_input'], execution_input)
        self.assertEqual(record['shared_key'], check_jobs.read(self.project, job['id'])['shared_key'])
        # Matching current cache reuses the execution proof; a changed cache does not.
        reader = self.context('reviewer')
        self.assertEqual(check_jobs.available(reader)[0]['id'], job['id'])
        self.assertEqual(check_jobs.join(reader, job['id'])['shared_job'], job['id'])
        self.assertEqual(check_jobs.submit(self.context())['shared_job'], job['id'])
        (self.cache / 'object').write_text('three')
        self.assertEqual(check_jobs.available(reader), [])
        with self.assertRaises(Denied):
            check_jobs.join(reader, job['id'])
        fresh = check_jobs.submit(self.context())
        self.assertNotIn('shared_job', fresh)

    def test_execution_time_over_bound_cache_is_reset_and_rebound(self):
        from mizu.kernel import parse_persistent
        storage = parse_persistent({'artifacts': {
            'identity_from': ['execution'], 'paths': ['target', 'scratch'],
            'mounts': [{'mode': 'rw', 'when': {'kind': 'verify', 'path': 'target'}},
                       {'mode': 'rw', 'when': {'kind': 'experiment', 'path': 'scratch'}}]}})
        self.config = self.project.config = dataclasses.replace(self.config, persistent=storage,
            exclude=(*self.config.exclude, 'scratch'))
        self.project.snapshots.excludes = self.config.exclude
        self.cache = check_jobs.cache_base(self.project) / 'target'
        other = self.cache.parent / 'scratch/object'
        other.parent.mkdir(parents=True)
        other.write_text('private')
        self.seed('one')
        job = check_jobs.submit(self.context())
        enqueue_input = check_jobs.read(self.project, job['id'])['cache_input']
        self.assertIsNotNone(enqueue_input)
        self.config = dataclasses.replace(self.config,
            sandbox=dataclasses.replace(self.config.sandbox, check_input_bytes=2))
        self.project.config = self.config
        self.assertIsNone(self.fingerprint())
        result = self.run_job()
        self.assertTrue(result['passed'])
        self.assertEqual(result['cache_diagnostics'], [
            {'phase': 'input', 'reason': 'byte_limit', 'path': 'target/object'}])
        stored = check_jobs.read(self.project, job['id'])
        self.assertNotEqual(stored['cache_input'], enqueue_input)
        self.assertEqual(stored['acceptance_scope']['cache_input'], stored['cache_input'])
        self.assertEqual(self.fingerprint(), stored['cache_input'])
        self.assertEqual(other.read_text(), 'private')

    def test_old_unbound_job_cannot_execute_or_join(self):
        owner = self.context()
        job = check_jobs.submit(owner)
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        old = read_json(path)
        old.pop('cache_input')
        write_json(path, old)
        reader = self.context('reviewer')
        self.assertEqual(check_jobs.available(reader), [])
        with self.assertRaises(Denied):
            check_jobs.join(reader, job['id'])
        with self.assertRaises(Denied):
            check_jobs.submit(owner)
        # Run the old job before creating another queued demand: job timestamps
        # have second precision, so relying on their order would make this test
        # nondeterministic when both submissions happen in one second.
        self.assertEqual(self.run_job()['status'], 'refused')
        self.assertFalse(FakeSandbox.calls)
        later = self.context()
        independent = check_jobs.submit(later)
        self.assertNotIn('shared_job', independent)
        check_jobs.cancel(later, independent['id'])

    def test_preexisting_over_bound_cache_queues_and_recovers(self):
        for limits in ({'check_input_files': 1}, {'check_input_bytes': 2}):
            with self.subTest(limits=limits):
                self.config = dataclasses.replace(self.config,
                    sandbox=dataclasses.replace(self.config.sandbox, check_input_files=250000,
                                                check_input_bytes=8192))
                self.config = dataclasses.replace(self.config,
                    sandbox=dataclasses.replace(self.config.sandbox, **limits))
                self.project.config = self.config
                self.seed()
                self.assertIsNone(self.fingerprint())
                ctx = self.context()
                job = check_jobs.submit(ctx, fresh=True)
                self.assertEqual(check_jobs.submit(ctx, fresh=True)['id'], job['id'])
                self.assertTrue(self.run_job()['passed'])
                self.assertTrue(check_jobs.result(ctx, job['id'])['accepted_for_current_source'])
        # Custom experiments do not use the verification cache, even when its
        # configured traversal bounds would make the cache unbindable.
        custom = check_jobs.submit(ctx, 'echo custom', kind='experiment')
        self.assertEqual(self.run_job()['status'], 'completed')
        self.assertNotIn('acceptance_scope', check_jobs.read(self.project, custom['id']))

    def link(self, source, destination):
        try:
            os.link(source, destination)
        except (OSError, NotImplementedError) as exc:
            self.skipTest('Hardlinks unavailable: ' + str(exc))

    def test_internal_hardlinks_bind_topology_and_metadata_not_inode_numbers(self):
        self.seed()
        artifact = self.cache / 'object'
        directory = self.cache / 'incremental'
        directory.mkdir()
        alias = directory / 'object'
        self.link(artifact, alias)
        bound = self.fingerprint()
        self.assertIsNotNone(bound)
        self.assertEqual(self.fingerprint(), bound)
        with patch('mizu.platform.HAS_OPENAT', False):
            self.assertEqual(self.fingerprint(), bound)
        # Workspace moves change ctime, but not command-visible input identity.
        moved = self.cache.with_name('moved')
        self.cache.rename(moved)
        moved.rename(self.cache)
        self.assertEqual(self.fingerprint(), bound)
        info = artifact.stat()
        os.utime(artifact, ns=(info.st_atime_ns, info.st_mtime_ns + 2000000000))
        self.assertNotEqual(self.fingerprint(), bound)
        os.utime(artifact, ns=(info.st_atime_ns, info.st_mtime_ns))
        self.assertEqual(self.fingerprint(), bound)
        if os.name == 'posix':
            artifact.chmod(0o700)
            self.assertNotEqual(self.fingerprint(), bound)
            artifact.chmod(info.st_mode & 0o7777)
            self.assertEqual(self.fingerprint(), bound)
        # A copy with identical bytes/mode/mtime is not the same topology.
        parent_info = directory.stat()
        cache_info = self.cache.stat()
        alias.unlink()
        alias.write_bytes(artifact.read_bytes())
        alias.chmod(info.st_mode & 0o7777)
        os.utime(alias, ns=(info.st_atime_ns, info.st_mtime_ns))
        os.utime(directory, ns=(parent_info.st_atime_ns, parent_info.st_mtime_ns))
        copied = self.fingerprint()
        self.assertIsNotNone(copied)
        self.assertNotEqual(copied, bound)
        # Recreating an equivalent group on a new inode preserves the receipt.
        artifact.unlink()
        self.link(alias, artifact)
        os.utime(self.cache, ns=(cache_info.st_atime_ns, cache_info.st_mtime_ns))
        self.assertEqual(self.fingerprint(), bound)

    def test_hardlinks_across_configured_trees_are_wholly_contained(self):
        self.config = dataclasses.replace(self.config,
            persistent=self.storage('target', 'objects'))
        self.project.config = self.config
        self.cache = check_jobs.cache_base(self.project) / 'target'
        self.seed()
        objects = self.cache.with_name('objects')
        objects.mkdir()
        self.link(self.cache / 'object', objects / 'alias')
        self.assertIsNotNone(self.fingerprint())

    def test_additional_external_hardlink_is_discarded_before_execution(self):
        self.seed()
        self.link(self.cache / 'object', self.cache / 'alias')
        self.assertIsNotNone(self.fingerprint())
        # Even a name in an unconfigured tree beneath the same cache base escapes.
        outside = self.cache.with_name('unconfigured')
        outside.mkdir()
        self.link(self.cache / 'object', outside / 'alias')
        self.assertIsNone(self.fingerprint())
        job = check_jobs.submit(self.context())
        self.assertEqual(job['status'], 'queued')
        self.assertTrue(self.run_job()['passed'])
        self.assertIsNotNone(self.fingerprint())
        self.assertFalse(outside.exists())

    def test_hardlink_names_count_against_file_and_byte_bounds(self):
        self.seed()
        # The configured directory and its one file are two entries; this also
        # exercises the +1 reserve while that directory's children are listed.
        for file_limit, expected in ((1, False), (2, True)):
            with self.subTest(file_limit=file_limit, hardlinks=False):
                self.project.config = dataclasses.replace(self.config,
                    sandbox=dataclasses.replace(self.config.sandbox, check_input_files=file_limit))
                self.assertEqual(self.fingerprint() is not None, expected)
        self.link(self.cache / 'object', self.cache / 'alias')
        # Each hardlink name adds an entry; the directory plus both names is 3.
        for limits, expected in (({'check_input_files': 2}, False),
                                 ({'check_input_bytes': 5}, False),
                                 ({'check_input_files': 3, 'check_input_bytes': 6}, True)):
            with self.subTest(limits=limits):
                self.project.config = dataclasses.replace(self.config,
                    sandbox=dataclasses.replace(self.config.sandbox, **limits))
                self.assertEqual(self.fingerprint() is not None, expected)

    def test_hardlinked_input_keeps_source_and_execution_binding(self):
        self.seed()
        self.link(self.cache / 'object', self.cache / 'alias')
        bound = self.fingerprint()
        ctx = self.context()
        job = check_jobs.submit(ctx)
        raw = check_jobs.read(self.project, job['id'])
        self.assertEqual(raw['cache_input'], bound)
        self.assertEqual(raw['execution'], check_jobs.execution_key(self.config))
        self.assertEqual(raw['code_digest'], self.project.snapshots.capture_files(ctx.workspace)['code_digest'])
        self.assertEqual(self.run_job()['status'], 'completed')
        self.assertEqual(self.fingerprint(), bound)
        self.assertTrue(check_jobs.result(ctx, job['id'])['accepted_for_current_source'])
        (ctx.workspace / 'app.py').write_bytes(b'VALUE = 3\n')
        self.assertFalse(check_jobs.result(ctx, job['id'])['accepted_for_current_source'])
        (ctx.workspace / 'app.py').write_bytes(b'VALUE = 2\n')
        self.config = dataclasses.replace(self.config,
            limits=dataclasses.replace(self.config.limits, command_seconds=self.config.limits.command_seconds + 1))
        self.project.config = self.config
        self.assertFalse(check_jobs.result(self.context(), job['id'])['accepted_for_current_source'])

    def test_external_link_added_during_traversal_is_unbound(self):
        self.seed()
        self.link(self.cache / 'object', self.cache / 'alias')
        (self.cache / 'z').mkdir()
        real_scandir = check_jobs.os.scandir
        calls = []
        def changed(node):
            calls.append(node)
            if len(calls) == 2:
                # Both names have been hashed before visiting z.
                os.link(self.cache / 'object', self.root / 'outside')
            return real_scandir(node)
        with patch.object(check_jobs.os, 'scandir', side_effect=changed):
            self.assertIsNone(self.fingerprint())
        self.assertEqual(len(calls), 2)

    def test_unsafe_and_unreadable_inputs_never_hash_as_absent(self):
        self.seed()
        with patch.object(check_jobs.os, 'scandir', side_effect=PermissionError('unreadable')):
            self.assertIsNone(self.fingerprint())
        artifact = self.cache / 'object'
        artifact.unlink()
        try:
            artifact.symlink_to(self.root / 'outside')
        except (OSError, NotImplementedError) as exc:
            self.skipTest('Symlinks unavailable: ' + str(exc))
        self.assertIsNone(self.fingerprint())
        artifact.unlink()
        external = self.root / 'outside'
        external.write_text('not a cache input')
        os.link(external, artifact)
        self.assertIsNone(self.fingerprint())
        artifact.unlink()
        if hasattr(os, 'mkfifo'):
            os.mkfifo(artifact)
            self.assertIsNone(self.fingerprint())
            artifact.unlink()
        self.cache.rmdir()
        self.cache.symlink_to(external.parent, target_is_directory=True)
        self.assertIsNone(self.fingerprint())

    def test_preexisting_directory_link_recovers_without_following_target(self):
        outside = self.root / 'outside-cache'
        outside.mkdir()
        (outside / 'keep').write_text('unchanged')
        self.cache.mkdir(parents=True)
        self.directory_link(self.cache / 'link', outside)
        sibling = self.cache.parent.with_name('other-execution')
        sibling.mkdir()
        (sibling / 'keep').write_text('other execution')
        ctx = self.context()
        job = check_jobs.submit(ctx)
        self.assertEqual(check_jobs.submit(ctx)['id'], job['id'])
        self.assertEqual(check_jobs.read(self.project, job['id'])['cache_binding_pending'], 1)
        real_reset = check_jobs.reset_cache
        def reset(project):
            self.assertTrue(held(project.root / 'locks/check-cache.lock'))
            self.assertFalse(held(project.root / 'locks/check-jobs.lock'))
            real_reset(project)
        with patch.object(check_jobs, 'reset_cache', side_effect=reset):
            result = self.run_job()
        self.assertTrue(result['passed'])
        self.assertTrue(check_jobs.result(ctx, job['id'])['accepted_for_current_source'])
        self.assertEqual(result['cache_diagnostics'], [
            {'phase': 'input', 'reason': 'unsafe_or_unreadable', 'path': 'target/link'}])
        self.assertEqual((outside / 'keep').read_text(), 'unchanged')
        self.assertEqual((sibling / 'keep').read_text(), 'other execution')
        self.assertFalse(self.cache.exists())

    def test_reset_unlinks_execution_root_and_refuses_linked_parent(self):
        outside = self.root / 'outside-cache'
        outside.mkdir()
        (outside / 'keep').write_text('unchanged')
        self.cache.parent.parent.mkdir(parents=True)
        self.directory_link(self.cache.parent, outside)
        for portable in (False, True):
            with self.subTest(portable=portable), patch('mizu.platform.HAS_OPENAT', not portable):
                with check_jobs.cache_guard(self.project):
                    check_jobs.reset_cache(self.project)
                self.assertEqual((outside / 'keep').read_text(), 'unchanged')
                if not portable:
                    self.directory_link(self.cache.parent, outside)
        self.cache.parent.parent.rmdir()
        self.directory_link(self.cache.parent.parent, outside)
        for portable in (False, True):
            with self.subTest(parent=True, portable=portable), patch('mizu.platform.HAS_OPENAT', not portable):
                with check_jobs.cache_guard(self.project), self.assertRaisesRegex(Denied, 'cache reset failed'):
                    check_jobs.reset_cache(self.project)
                self.assertEqual((outside / 'keep').read_text(), 'unchanged')

    def test_output_symlink_is_discarded_and_reset_failure_has_no_acceptance(self):
        outside = self.root / 'outside-cache'
        outside.mkdir()
        (outside / 'keep').write_text('unchanged')
        self.seed('previous-cache')
        try:
            probe = self.root / 'link-probe'
            probe.symlink_to(outside, target_is_directory=True)
            probe.unlink()
        except OSError:
            self.skipTest('symlinks unavailable')
        class Compiler(FakeSandbox):
            def execute(inner, workspace, script, **kwargs):
                target = workspace / 'target'
                if target.is_dir() and not target.is_symlink():
                    shutil.rmtree(target)
                elif target.exists() or target.is_symlink():
                    target.unlink()
                self.directory_link(target, outside)
                return super().execute(workspace, script, **kwargs)
        ctx = self.context()
        first = check_jobs.submit(ctx)
        input_cache = check_jobs.read(self.project, first['id'])['cache_input']
        first_result = self.run_job(Compiler)
        self.assertTrue(first_result.get('passed'), first_result)
        self.assertFalse(self.cache.is_symlink())
        self.assertNotEqual(self.fingerprint(), input_cache)
        self.assertTrue(check_jobs.result(ctx, first['id'])['accepted_for_current_source'])
        self.seed()
        second = check_jobs.submit(ctx, fresh=True)
        real_reset = check_jobs.reset_cache
        def failed_reset(project):
            with patch.object(check_jobs.shutil, 'rmtree', side_effect=PermissionError(str(outside))):
                real_reset(project)
        with patch.object(check_jobs, 'reset_cache', side_effect=failed_reset):
            result = self.run_job(Compiler)
        self.assertEqual(result['status'], 'refused')
        self.assertIn('cache output could not be safely reset', result['error'])
        self.assertIn('fresh request once the cache output is safe to reset', result['error'])
        self.assertEqual(result['cache_diagnostics'][-1]['reason'], 'reset_failed')
        self.assertNotIn(str(outside), str(result))
        self.assertFalse(check_jobs.result(ctx, second['id'])['accepted_for_current_source'])
        stored = check_jobs.read(self.project, second['id'])
        self.assertNotIn('acceptance_scope', stored)
        self.assertNotIn('acceptance_receipt_id', stored)
        self.assertFalse(check_jobs.result(ctx, second['id'])['result']['passed'])
        self.assertEqual((outside / 'keep').read_text(), 'unchanged')

        # Only real directories reach rename. Fail after one actual transfer
        # to check that partially collected artifacts are discarded.
        self.seed()
        third = check_jobs.submit(ctx, fresh=True)
        real_replace = Path.replace
        def failed_move(source, target):
            result = real_replace(source, target)
            if target == self.cache:
                raise PermissionError(str(outside))
            return result
        with patch.object(Path, 'replace', failed_move):
            result = self.run_job()
        self.assertEqual(result['status'], 'refused')
        self.assertFalse(self.cache.exists())
        self.assertFalse(check_jobs.result(ctx, third['id'])['accepted_for_current_source'])
        self.assertNotIn(str(outside), str(result))
        self.assertEqual((outside / 'keep').read_text(), 'unchanged')

    def test_cache_lock_spans_input_hash_and_reuse_or_enqueue_decision(self):
        ctx = self.context()
        real_input = check_jobs.cache_input
        real_lock = check_jobs.lock
        cache_lock = self.project.root / 'locks/check-cache.lock'
        queue_lock = self.project.root / 'locks/check-jobs.lock'
        def fingerprint(project, **kwargs):
            self.assertTrue(held(cache_lock))
            self.assertFalse(held(queue_lock))
            return real_input(project, **kwargs)
        @contextlib.contextmanager
        def guarded(path, **kwargs):
            if path == queue_lock:
                self.assertTrue(held(cache_lock))
                # A concurrent cache owner cannot slip in at queue lookup.
                with self.assertRaises(Busy):
                    with real_lock(cache_lock, blocking=False):
                        pass
            with real_lock(path, **kwargs):
                yield
        with patch.object(check_jobs, 'cache_input', side_effect=fingerprint), patch.object(check_jobs, 'lock', guarded):
            first = check_jobs.submit(ctx)
            self.assertEqual(check_jobs.submit(ctx)['id'], first['id'])
            self.assertEqual(check_jobs.submit(self.context())['shared_job'], first['id'])
        # Dispatch revalidates under cache exclusion, without queue exclusion.
        with patch.object(check_jobs, 'cache_input', side_effect=fingerprint):
            self.run_job()
        # Import checks dependencies outside queue exclusion, not live caches.
        real_environment = check_jobs.execution_environment
        def environment(project, job):
            self.assertFalse(held(queue_lock))
            return real_environment(project, job)
        with patch.object(check_jobs, 'cache_input', side_effect=AssertionError('Import must not hash outputs')), patch.object(check_jobs, 'execution_environment', side_effect=environment):
            self.assertTrue(check_jobs.result(ctx, first['id'])['accepted_for_current_source'])

    def test_mutating_build_cache_still_moves_back_and_is_next_input(self):
        observed = []
        class Compiler(FakeSandbox):
            def execute(inner, workspace, script, **kwargs):
                artifact = workspace / 'target/object'
                observed.append(artifact.read_text() if artifact.exists() else None)
                artifact.parent.mkdir(exist_ok=True)
                artifact.write_text('built ' + str(len(observed)))
                return super().execute(workspace, script, **kwargs)
        ctx = self.context()
        initial_input = self.fingerprint()
        first = check_jobs.submit(ctx)
        self.assertTrue(self.run_job(Compiler)['passed'])
        result = check_jobs.result(ctx, first['id'])
        self.assertTrue(result['accepted_for_current_source'])
        record = result['result']
        self.assertEqual(record['cache_input'], initial_input)
        self.assertEqual(record['cache_output'], self.fingerprint())
        self.assertNotEqual(record['cache_input'], record['cache_output'])
        self.assertEqual(check_jobs.read(self.project, first['id'])['cache_input'], initial_input)
        self.assertEqual(ctx.verification, record)
        self.assertEqual(read_json(ctx.run_dir / 'verification.json'), record)
        self.assertEqual((self.cache / 'object').read_text(), 'built 1')
        reader = self.context('reviewer')
        self.assertEqual(check_jobs.available(reader), [])
        with self.assertRaises(Denied):
            check_jobs.join(reader, first['id'])
        second = check_jobs.submit(ctx)
        self.assertNotEqual(first['id'], second['id'])
        self.assertNotIn('shared_job', second)
        self.assertEqual(check_jobs.read(self.project, second['id'])['cache_input'], record['cache_output'])
        self.assertTrue(self.run_job(Compiler)['passed'])
        result = check_jobs.result(ctx, second['id'])
        self.assertTrue(result['accepted_for_current_source'])
        self.assertEqual(result['result']['cache_input'], record['cache_output'])
        self.assertEqual(result['result']['cache_output'], self.fingerprint())
        self.assertEqual(observed, [None, 'built 1'])
        self.assertEqual((self.cache / 'object').read_text(), 'built 2')
        self.assertFalse((ctx.workspace / 'target').exists())

    def test_import_requires_execution_cache_facts_even_for_subscribers(self):
        ctx = self.context()
        job = check_jobs.submit(ctx)
        with patch('mizu.acceptance.MAX_BYTES', 128):
            self.assertTrue(self.run_job()['passed'])
        later = self.context()
        shared = check_jobs.submit(later)
        self.assertEqual(shared['shared_job'], job['id'])
        directory = check_jobs.root(self.project) / job['id']
        original = read_json(directory / 'job.json')
        proof = read_json(directory / 'result.json')
        # Live proof remains usable when retention cannot fit the scope.
        self.assertNotIn('acceptance_scope', original)
        self.seed('later cache input')
        self.assertNotEqual(self.fingerprint(), original['cache_input'])

        def check(execution, record, expected):
            write_json(directory / 'job.json', execution)
            write_json(directory / 'result.json', record)
            for context, request in ((ctx, job), (later, shared)):
                result = check_jobs.result(context, request['id'])
                self.assertEqual(result['accepted_for_current_source'], expected)

        check(original, proof, True)
        check(original, {**proof, 'run': later.run_dir.name}, False)
        for key, mismatch in (('cache_input', 'f' * 64),
                              ('cache_input_empty', not original['cache_input_empty']),
                              ('cache_input_empty', int(original['cache_input_empty']))):
            with self.subTest(key=key, mismatch=mismatch):
                check({**original, key: mismatch}, proof, False)
                check(original, {**proof, key: mismatch}, False)
        for key in ('cache_input', 'cache_input_empty'):
            check({k: v for k, v in original.items() if k != key}, proof, False)
            check(original, {k: v for k, v in proof.items() if k != key}, False)

    def test_unbindable_output_does_not_change_pass_or_input_identity(self):
        self.config = dataclasses.replace(self.config,
            sandbox=dataclasses.replace(self.config.sandbox, check_input_bytes=4))
        self.project.config = self.config
        class Compiler(FakeSandbox):
            def execute(inner, workspace, script, **kwargs):
                (workspace / 'target').mkdir()
                (workspace / 'target/object').write_text('built')
                return super().execute(workspace, script, **kwargs)
        ctx = self.context()
        initial_input = self.fingerprint()
        job = check_jobs.submit(ctx)
        self.assertTrue(self.run_job(Compiler)['passed'])
        result = check_jobs.result(ctx, job['id'])
        self.assertTrue(result['accepted_for_current_source'])
        self.assertTrue(result['result']['passed'])
        self.assertEqual(result['result']['cache_input'], initial_input)
        self.assertIsNone(result['result']['cache_output'])
        self.assertEqual(check_jobs.read(self.project, job['id'])['cache_input'], initial_input)
        self.assertFalse(self.cache.exists())
        self.assertEqual(result['cache_diagnostics'], [
            {'phase': 'output', 'reason': 'byte_limit', 'path': 'target/object'}])
        self.assertEqual(result['result']['cache_diagnostics'], result['cache_diagnostics'])
        self.assertTrue(check_jobs.available(self.context('reviewer')))
        self.assertEqual(check_jobs.submit(ctx)['status'], 'completed')

    def test_running_result_does_not_wait_for_its_cache_owner(self):
        ctx = self.context()
        job = check_jobs.submit(ctx)
        path = check_jobs.root(self.project) / job['id'] / 'job.json'
        write_json(path, {**read_json(path), 'status': 'running'})
        with lock(self.project.root / 'locks/check-cache.lock'):
            self.assertEqual(check_jobs.result(ctx, job['id'])['status'], 'running')

    def test_concurrent_edit_of_an_already_hashed_subtree_is_unbound(self):
        self.seed()
        (self.cache / 'z').mkdir()
        real_scandir = check_jobs.os.scandir
        calls = []
        def changed(node):
            calls.append(node)
            if len(calls) == 2:
                # object sorts before z, so this edit follows its file hash.
                (self.cache / 'object').write_text('changed during traversal')
            return real_scandir(node)
        with patch.object(check_jobs.os, 'scandir', side_effect=changed):
            self.assertIsNone(self.fingerprint())
        self.assertEqual(len(calls), 2)

    def test_a_retained_build_reuses_everything_unchanged(self):
        workspace = self.project.workspace
        (workspace / 'app').mkdir()
        (workspace / 'app' / 'one.py').write_text('ONE = 1\n')
        (workspace / 'app' / 'two.py').write_text('TWO = 2\n')
        (workspace / 'app' / 'build.py').write_text('# the tool is the sandbox double\n')
        self.project.verify = ('app/build.py',)

        def build():
            ctx = self.context()
            job = check_jobs.submit(ctx, fresh=True)
            self.assertEqual(self.run_job(MtimeBuildSandbox)['status'], 'completed')
            return check_jobs.result(ctx, job['id'])['result']['commands'][0]['stdout']

        self.assertEqual(build(), 'rebuilt: one.py two.py')
        # The same sources are written again but keep their times: nothing rebuilds.
        self.assertEqual(build(), 'rebuilt:')
        (workspace / 'app' / 'one.py').write_text('ONE = 3\n')
        self.assertEqual(build(), 'rebuilt: one.py')

class ExplicitWaitWakeTests(CheckJobFixture):
    """Opting out of automatic wakes preserves exact explicit-wait behavior."""

    def setUp(self):
        super().setUp()
        roles = {k: dataclasses.replace(v, check_result_wake=False)
                 for k, v in self.config.roles.items()}
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config

    def due(self, role='worker'):
        return _role_events_due(self.project, role)

    def wait_path(self, role='worker'):
        return check_jobs.root(self.project) / (role + '.wait.json')

    def assert_no_wake(self, role='worker'):
        self.assertFalse(check_jobs.wake_ready(self.project, role))
        self.assertFalse(self.due(role))

    def test_completed_job_without_wait_stays_visible_but_wakes_nobody(self):
        _, job = self.submit()
        self.run_job()
        self.assertEqual([entry['id'] for entry in check_jobs.pending(self.project, 'worker')], [job['id']])
        self.assert_no_wake()

    def test_explicit_wait_wake_follows_the_wait_record(self):
        """Only an exact, live, unacknowledged completion wakes an explicit wait."""
        cases = (
            # label, set_wait arguments, what happens after submission, wakes
            ('exact completion', {}, None, True),
            ('running job is a hold', {}, 'hold', False),
            ('expired bound', {'wait_until': time.time() - 1}, None, False),
            ('stale inputs', {}, 'stale', False),
            ('acknowledged completion', {}, 'acknowledge', False),
        )
        for label, wait, after, wakes in cases:
            with self.subTest(label):
                _, job = self.submit()
                check_jobs.set_wait(self.project, 'worker', job['id'], **wait)
                if after == 'hold':
                    self.assertTrue(check_jobs.waiting(self.project, 'worker'))
                else:
                    self.run_job()
                if after == 'stale':
                    path = self.wait_path()
                    write_json(path, {**read_json(path), 'inputs': {'snapshot': 'stale'}})
                elif after == 'acknowledge':
                    self.assertTrue(self.due())
                    check_jobs.acknowledge(self.project, 'worker', {job['id']})
                    self.assertFalse(check_jobs.pending(self.project, 'worker'))
                elif after != 'hold':
                    self.assertTrue(check_jobs.pending(self.project, 'worker'))
                self.assertEqual(check_jobs.wake_ready(self.project, 'worker'), wakes)
                self.assertEqual(self.due(), wakes)
                if after == 'hold':
                    self.run_job()  # Settle the held job before the next case.
                if after != 'acknowledge':
                    # Leave no unread result behind for the next case.
                    check_jobs.acknowledge(self.project, 'worker', {job['id']})

    def test_wait_on_another_job_ignores_unwaited_completion(self):
        _, first = self.submit()
        self.run_job()
        _, second = self.submit()
        check_jobs.set_wait(self.project, 'worker', second['id'])
        self.assertEqual([entry['id'] for entry in check_jobs.pending(self.project, 'worker')], [first['id']])
        self.assert_no_wake()

    def test_wait_naming_another_roles_job_wakes_nobody(self):
        _, job = self.submit()
        check_jobs.submit(self.context('reviewer'), 'printf independent', kind='exec')
        self.run_job()
        self.run_job()
        record = {'id': job['id'], 'inputs': check_jobs.wait_signature(self.project),
                  'wait_until': time.time() + 600}
        write_json(self.wait_path('reviewer'), record)
        self.assert_no_wake('reviewer')


class TerminalResultWakeTests(CheckJobFixture):
    def submit(self, script='printf first', role='worker'):
        return check_jobs.submit(self.context(role), script, kind='experiment')

    def mark(self, *jobs, role='worker'):
        check_jobs.mark_wake_delivered(self.project, role, [j['id'] for j in jobs], 'dispatch')

    def park(self):
        # Block without a handoff so only an independent wake can resume
        # the writer.
        def finish(ctx, *_):
            ctx.handle('finish', {'outcome': 'blocked', 'summary': 'No change',
                                  'state': 'Now: No change\nNext: Inspect the check result'})
        driver = ScriptDriver(finish)
        engine = Engine(self.config, driver=driver)
        # Consume initial goal/operator inputs, then publish a no-progress finish.
        engine.run(self.project, 'worker')
        engine.run(self.project, 'worker')
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        return engine, driver

    def test_pending_check_reads_cannot_admit_a_followup_writer(self):
        self.park()
        # Even configured empty-unit allowances/timers cannot turn polling into work.
        self.config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, no_progress_continuations=100, no_progress_backoff_seconds=1))
        self.project.config = self.config
        for status in ('queued', 'running'):
            with self.subTest(status=status):
                job = self.submit('printf ' + status)
                path = check_jobs.root(self.project) / job['id'] / 'job.json'
                write_json(path, {**read_json(path), 'status': status})
                def poll(ctx, *_):
                    self.assertEqual(ctx.handle('check_job', {
                        'action': 'result', 'id': job['id']})['status'], status)
                    ctx.handle('check_job', {'action': 'list'})
                    ctx.handle('check_job', {'action': 'logs', 'id': job['id']})
                    ctx.handle('files', {})
                    self.assertFalse(ctx.progress_tool)
                    self.assertFalse(getattr(ctx, "check_results_read", set()))
                    ctx.handle('finish', {'outcome': 'blocked', 'summary': 'Still pending',
                        'state': 'Now: observed only.\nNext: Inspect pending result for ' + status})
                engine = Engine(self.config, driver=ScriptDriver(poll))
                self.assertEqual(engine.run(self.project, 'worker')['status'], 'completed')
                snapshot = self.project.snapshots.get()
                self.assertFalse(snapshot['progress']['signals']['tool'])
                self.assertFalse(should_run(self.project, snapshot, role_name='worker',
                                            current_time=time.time() + 10000))
                self.assertEqual(engine.run(self.project, 'worker', event_trigger=True)['skipped'], 'no-event')
                role = dataclasses.replace(self.config.roles['worker'], on_change=True)
                self.assertEqual(engine._dispatch_state(self.project, 'worker', role,
                                                       event_trigger=False)['skip']['skipped'], 'unchanged')
        # A genuinely new trigger still admits the parked role.
        self.project.set_control(wake_generation='new-operator-input')
        self.assertTrue(should_run(self.project, self.project.snapshots.get(), role_name='worker'))

    def test_blocked_writer_wakes_once_without_acknowledging_unread_output(self):
        engine, driver = self.park()
        job = self.submit()
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))
        self.run_job()
        # Readiness checks are pure and an unrelated role gets no wake.
        for _ in range(2):
            self.assertTrue(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
            self.assertFalse(check_jobs.wake_ready(self.project, 'reviewer'))
        status = self.project.status()
        self.assertEqual(status['progress']['disposition'], 'not_applicable')
        self.assertTrue(status['check_results']['worker'][0]['automatic_wake_pending'])
        self.assertEqual(engine.run(self.project, 'worker', event_trigger=True)['status'], 'completed')
        self.assertEqual(json.loads(driver.calls[-1][1])['check_jobs'][0]['id'], job['id'])
        self.assertFalse(check_jobs.read(self.project, job['id'])['acknowledged'])
        self.assertTrue(check_jobs.pending(self.project, 'worker'))
        self.assertFalse(self.project.status()['check_results']['worker'][0]['automatic_wake_pending'])
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        self.assertEqual(engine.run(self.project, 'worker', event_trigger=True)['skipped'], 'no-event')
        # A wake marker cannot import verification or prevent ordinary retrieval/ack.
        ctx = self.context()
        self.assertIsNone(ctx.verification)
        check_jobs.result(ctx, job['id'])
        check_jobs.acknowledge(self.project, 'worker', ctx.check_results_read)
        self.assertNotIn('worker', self.project.status()['check_results'])
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))

    def test_multiple_results_and_arrival_during_dispatch_have_independent_markers(self):
        first = self.submit()
        self.run_job()
        second = self.submit('printf second')
        projection = check_jobs.prompt_projection(self.context())
        self.run_job()  # The second summary was queued in the captured prompt.
        terminal = [j['id'] for j in projection['check_jobs']
                    if j['status'] in check_jobs.TERMINAL_WAKE_STATUSES]
        check_jobs.mark_wake_delivered(self.project, 'worker', terminal, 'first-dispatch')
        self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
        self.mark(second)
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))
        self.mark(first, second)  # Idempotent; unread output is never acknowledged.
        self.assertEqual(read_json(check_jobs.root(self.project) / first['id'] / 'wake.json')['run'],
                         'first-dispatch')
        self.assertEqual(len(check_jobs.pending(self.project, 'worker')), 2)
        third = self.submit('printf third')
        self.run_job()
        check_jobs.acknowledge(self.project, 'worker', {third['id']})
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))

    def test_undelivered_result_is_not_hidden_behind_a_full_page_of_seen_results(self):
        # Synthetic discovery page: no commands or sustained load needed.
        job = self.submit()
        self.run_job()
        original = check_jobs.read(self.project, job['id'])
        records = {}
        for i in range(33):
            identifier = f'{i:064x}'
            records[identifier] = {**original, 'id': identifier,
                                   'created_at': f'2026-01-01T00:00:{i:02d}+00:00'}
            if i:
                write_json(check_jobs.root(self.project) / identifier / 'wake.json', {})
        discovery = (records, [])
        with patch('mizu.acceptance.discover', return_value=discovery):
            projection = check_jobs.prompt_projection(self.context())
        self.assertEqual(len(projection['check_jobs']), 32)
        self.assertEqual(projection['check_jobs'][0]['id'], f'{0:064x}')
        self.assertNotIn(f'{0:064x}', [j['id'] for j in check_jobs.list_jobs(
            self.project, 'worker', discovery=discovery)])

    def test_result_wakes_for_every_finish_outcome_but_not_without_capability(self):
        self.park()
        job = self.submit()
        self.run_job()
        current = self.project.snapshots.get()
        snapshots = [{**current, 'outcome': outcome, 'wake_at': time.time() + 600}
                     for outcome in ('continue', 'bounded', 'wait', 'blocked', 'done')]
        for snapshot in snapshots:
            with self.subTest(outcome=snapshot['outcome']):
                self.assertTrue(should_run(self.project, snapshot, role_name='worker'))
        roles = {**self.config.roles, 'worker': dataclasses.replace(self.config.roles['worker'],
                 capabilities=tuple(c for c in self.config.roles['worker'].capabilities if c != 'check_job'))}
        self.project.config = dataclasses.replace(self.config, roles=roles)
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))
        self.assertFalse(check_jobs.pending(self.project, 'worker'))
        self.project.config = self.config
        self.mark(job)
        for snapshot in snapshots:
            with self.subTest(delivered_outcome=snapshot['outcome']):
                self.assertFalse(should_run(self.project, snapshot, role_name='worker'))

    def test_wake_delivery_neither_imports_nor_blocks_explicit_verification_claim(self):
        job = check_jobs.submit(self.context())
        self.run_job()
        self.mark(job)
        ctx = self.context()
        self.assertIsNone(ctx.verification)
        self.assertFalse(check_jobs.read(self.project, job['id'])['acknowledged'])
        self.assertTrue(check_jobs.result(ctx, job['id'])['accepted_for_current_source'])
        self.assertTrue(ctx.verification['passed'])
        check_jobs.acknowledge(self.project, 'worker', ctx.check_results_read)
        self.assertFalse(check_jobs.pending(self.project, 'worker'))

    def test_opt_out_and_explicit_wait_after_automatic_delivery(self):
        job = self.submit()
        self.run_job()
        self.mark(job)
        check_jobs.set_wait(self.project, 'worker', job['id'])
        self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
        roles = {**self.config.roles, 'worker': dataclasses.replace(self.config.roles['worker'],
                                                                  check_result_wake=False)}
        self.project.config = dataclasses.replace(self.config, roles=roles)
        self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
        check_jobs.clear_wait(self.project, 'worker')
        self.submit('printf other')
        self.run_job()
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))
        self.assertEqual(len(check_jobs.pending(self.project, 'worker')), 2)

    def test_live_explicit_wait_still_holds_admission_for_other_terminal_results(self):
        first = self.submit()
        self.run_job()
        second = self.submit('printf second')
        check_jobs.set_wait(self.project, 'worker', second['id'])
        self.assertTrue(check_jobs.waiting(self.project, 'worker'))
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name='worker'))
        with self.assertRaises(Busy):
            Engine(self.config, driver=ScriptDriver()).run(self.project, 'worker', event_trigger=True)
        self.assertFalse((check_jobs.root(self.project) / first['id'] / 'wake.json').exists())

    def test_markers_are_owner_bound_and_malformed_marker_cannot_acknowledge(self):
        job = self.submit()
        self.run_job()
        with self.assertRaises(Denied):
            self.mark(job, role='reviewer')
        path = check_jobs.root(self.project) / job['id'] / 'wake.json'
        path.write_text('not JSON')
        forget_ledger(self.project.root)
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))
        ctx = self.context()
        self.assertEqual(check_jobs.result(ctx, job['id'])['status'], 'completed')
        self.assertFalse(check_jobs.read(self.project, job['id'])['acknowledged'])

    def test_terminal_statuses_and_shared_subscribers_wake_only_their_owners(self):
        # Shared execution retains independent owner-bound scheduling markers.
        self.config = dataclasses.replace(self.config, sandbox=dataclasses.replace(
            self.config.sandbox, check_reuse=True))
        self.project.config = self.config
        first = check_jobs.submit(self.context())
        second = check_jobs.join(self.context('reviewer'), first['id'])
        self.run_job()
        self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
        self.assertTrue(check_jobs.wake_ready(self.project, 'reviewer'))
        self.mark(first)
        self.assertTrue(check_jobs.wake_ready(self.project, 'reviewer'))
        self.mark(second, role='reviewer')
        self.assertFalse(check_jobs.wake_ready(self.project, 'reviewer'))
        check_jobs.acknowledge(self.project, 'worker', {first['id']})
        for status in check_jobs.TERMINAL_WAKE_STATUSES:
            job = self.submit('printf ' + status)
            check_jobs.cancel(self.context(), job['id'])
            path = check_jobs.root(self.project) / job['id'] / 'job.json'
            write_json(path, {**read_json(path), 'status': status})
            with self.subTest(status=status):
                self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
                self.mark(job)
                self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))


class ResultDeliveryLifecycleTests(CheckJobFixture):
    """Opening delivery and supersession end of life, without sustained load."""

    def submit(self, script='printf first'):
        return check_jobs.submit(self.context(), script, kind='experiment')

    def test_opening_delivery_hides_replay_but_result_read_still_works(self):
        job = self.submit()
        self.run_job()
        check_jobs.mark_opening_delivered(self.project, 'worker', [job['id']], 'opening-run')
        check_jobs.mark_opening_delivered(self.project, 'worker', [job['id']], 'opening-run')
        sidecar = check_jobs.root(self.project) / job['id'] / 'delivered.json'
        self.assertEqual(read_json(sidecar)['run'], 'opening-run')
        def shown():
            return [j['id'] for j in check_jobs.prompt_projection(self.context())['check_jobs']]
        self.assertNotIn(job['id'], shown())
        self.assertNotIn(job['id'], [j['id'] for j in check_jobs.list_jobs(
            self.project, 'worker', include_acknowledged=False,
            opening_snapshot=self.project.snapshots.get())])
        self.assertIn(job['id'], [j['id'] for j in check_jobs.list_jobs(
            self.project, 'worker', include_acknowledged=True)])
        ctx = self.context()
        self.assertEqual(check_jobs.result(ctx, job['id'])['status'], 'completed')
        self.assertFalse(check_jobs.read(self.project, job['id'])['acknowledged'])
        with self.assertRaises(Denied):
            check_jobs.mark_opening_delivered(self.project, 'reviewer', [job['id']], 'other')
        # A wake marker alone is not result delivery: the unread output stays shown.
        other = self.submit('printf other')
        self.run_job()
        check_jobs.mark_wake_delivered(self.project, 'worker', [other['id']], 'wake-only')
        self.assertIn(other['id'], shown())
        # Queued/running jobs never receive a delivery sidecar.
        queued = self.submit('printf queued')
        check_jobs.mark_opening_delivered(self.project, 'worker', [queued['id']], 'opening-run')
        self.assertFalse((check_jobs.root(self.project) / queued['id'] / 'delivered.json').exists())

    def test_finish_without_reading_shown_result_does_not_replay_it(self):
        def finish(ctx, *_):
            ctx.handle('finish', {'outcome': 'continue', 'summary': 'Saw the result, did not read it',
                                  'next_step': 'Inspect the result later',
                                  'state': 'Now: observed.\nNext: inspect the result later'})
        engine = Engine(self.config, driver=ScriptDriver(finish))
        engine.run(self.project, 'worker')  # Consume the opening inputs.
        engine.run(self.project, 'worker')
        job = self.submit()
        self.run_job()
        self.assertEqual(engine.run(self.project, 'worker', event_trigger=True)['status'], 'completed')
        shown = [j['id'] for j in check_jobs.prompt_projection(self.context())['check_jobs']]
        self.assertNotIn(job['id'], shown)
        self.assertIn(job['id'], [j['id'] for j in check_jobs.pending(self.project, 'worker')])
        self.assertFalse(check_jobs.read(self.project, job['id'])['acknowledged'])
        # Delivery is not acknowledgement: explicit waits and fresh wakes still work.
        check_jobs.set_wait(self.project, 'worker', job['id'])
        self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
        fresh = self.submit('printf fresh')
        self.run_job()
        self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
        self.assertIn(fresh['id'], [j['id'] for j in
                                    check_jobs.prompt_projection(self.context())['check_jobs']])

    def test_setup_failure_before_handoff_keeps_terminal_result_eligible(self):

        def finish(ctx, *_):
            ctx.handle('finish', {'outcome': 'continue', 'summary': 'Observed the check result',
                                  'next_step': 'Inspect the result later',
                                  'state': 'Now: observed.\nNext: inspect the result later'})

        job = self.submit()
        self.run_job()
        job_id = job['id']
        def shown():
            # Terminal rows only: a queued or running job is never a result.
            return [j['id'] for j in check_jobs.prompt_projection(self.context())['check_jobs']
                    if j.get('status') in check_jobs.TERMINAL_WAKE_STATUSES]
        self.assertIn(job_id, shown())
        self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
        sidecars = check_jobs.root(self.project) / job_id

        # The prompt is built but never reaches the driver: a failure inside
        # dispatch_evidence.execute, before its handoff callback, must not
        # consume the wake or hide the result from a later opening.
        with patch('mizu.engine_run.dispatch_evidence.execute',
                   side_effect=OSError('setup failed before handoff')), \
                self.assertRaisesRegex(OSError, 'setup failed before handoff'):
            Engine(self.config, driver=ScriptDriver(finish)).run(
                self.project, 'worker', event_trigger=True)
        self.assertFalse((sidecars / 'wake.json').exists())
        self.assertFalse((sidecars / 'delivered.json').exists())
        self.assertTrue(check_jobs.wake_ready(self.project, 'worker'))
        self.assertIn(job_id, shown())
        self.assertEqual(check_jobs.result(self.context(), job_id)['status'], 'completed')

        # A successful handoff then delivers the same result exactly once.
        engine = Engine(self.config, driver=ScriptDriver(finish))
        self.assertEqual(engine.run(self.project, 'worker', event_trigger=True)['status'],
                         'completed')
        self.assertFalse(check_jobs.wake_ready(self.project, 'worker'))
        self.assertNotIn(job_id, shown())
        self.assertIn(job_id, [j['id'] for j in check_jobs.list_jobs(
            self.project, 'worker', include_acknowledged=True)])
        self.assertEqual(check_jobs.result(self.context(), job_id)['status'], 'completed')
        # A further opening cannot replay it, while explicit reads stay available.
        engine.run(self.project, 'worker', event_trigger=True)
        self.assertNotIn(job_id, shown())
        self.assertEqual(check_jobs.result(self.context(), job_id)['status'], 'completed')

    def test_lifecycle_releases_superseded_results_and_keeps_current_ones(self):
        jobs = [self.submit() for _ in range(5)]
        for job in jobs:
            self.run_job()
        snapshot = self.project.snapshots.get()
        def synthetic(job, created, purpose, code_digest):
            current = check_jobs.read(self.project, job['id'])
            return {**current, 'id': job['id'], 'created_at': created,
                    'purpose': purpose, 'code_digest': code_digest}
        earlier, later, future = ('2026-01-01T00:00:00+00:00',
                                  '2026-01-02T00:00:00+00:00',
                                  '2099-01-01T00:00:00+00:00')
        records = {
            jobs[0]['id']: synthetic(jobs[0], earlier, 'suite', snapshot['code_digest']),
            jobs[1]['id']: synthetic(jobs[1], later, 'suite', snapshot['code_digest']),
            jobs[2]['id']: synthetic(jobs[2], earlier, None, 'b' * 64),
            jobs[3]['id']: synthetic(jobs[3], future, None, 'c' * 64),
            jobs[4]['id']: synthetic(jobs[4], earlier, None, snapshot['code_digest']),
        }
        discovery = (records, [])
        check_jobs.apply_result_lifecycle(self.project, 'worker', snapshot, discovery=discovery)
        for index in (0, 2):
            self.assertFalse((check_jobs.root(self.project) / jobs[index]['id']).exists())
        for index in (1, 3, 4):
            self.assertTrue((check_jobs.root(self.project) / jobs[index]['id']).exists())
            self.assertFalse(check_jobs.read(self.project, jobs[index]['id'])['acknowledged'])

    def test_one_lifecycle_application_bounds_many_stale_results(self):
        job = self.submit()
        self.run_job()
        raw = check_jobs.read(self.project, job['id'])
        identifiers = ['f' * 60 + f'{index:04x}' for index in range(40)]
        with lock(self.project.root / 'locks/check-jobs.lock'):
            for index, identifier in enumerate(identifiers):
                check_jobs.write_job(self.project, identifier,
                                     {**raw, 'id': identifier, 'purpose': 'suite',
                                      'created_at': f'2026-01-01T00:00:{index:02d}+00:00'})
        queued = check_jobs.submit(self.context(), 'printf in-flight', purpose='suite')
        before = discover(self.project)
        self.assertEqual(len(before[0]), 42)
        check_jobs.apply_result_lifecycle(self.project, 'worker',
                                          self.project.snapshots.get(), discovery=before)
        after = discover(self.project)
        self.assertEqual(len(after[0]), 3)  # One newest, one in-flight and the unrelated job.
        self.assertIn(identifiers[-1], after[0])
        self.assertIn(queued['id'], after[0])
        self.assertEqual(check_jobs.read(self.project, queued['id'])['status'], 'queued')

    def test_newer_published_digest_hides_older_measured_result(self):
        job = self.submit()
        self.run_job()
        original = check_jobs.read(self.project, job['id'])
        snapshot = self.project.snapshots.get()
        stale = {**original, 'code_digest': 'b' * 64,
                 'created_at': '2026-01-01T00:00:00+00:00'}
        def shown(record):
            discovery = ({job['id']: record}, [])
            with patch('mizu.acceptance.discover', return_value=discovery):
                return [j['id'] for j in check_jobs.prompt_projection(self.context())['check_jobs']]
        self.assertNotIn(job['id'], shown(stale))
        # Same digest, tied publication time and malformed times are not stale.
        self.assertIn(job['id'], shown({**original, 'code_digest': 'b' * 64,
                                        'created_at': snapshot['created_at']}))
        self.assertIn(job['id'], shown({**original, 'created_at': '2026-01-01T00:00:00+00:00'}))
        self.assertIn(job['id'], shown({**stale, 'created_at': 'not-a-time'}))
        self.assertIn(job['id'], shown({**stale, 'created_at': '2026-01-01T00:00:00'}))


class CheckResultWakeConfigTests(CheckJobFixture):
    def test_default_opt_out_and_boolean_validation(self):
        self.assertTrue(self.config.roles['worker'].check_result_wake)
        raw = self.file.read_text()
        for value in ('true', 'false', '1', '"true"'):
            with self.subTest(value=value):
                self.file.write_text(raw.replace('[roles.worker]',
                    '[roles.worker]\ncheck_result_wake = ' + value))
                if value in ('true', 'false'):
                    self.assertEqual(load(self.file).roles['worker'].check_result_wake, value == 'true')
                else:
                    with self.assertRaises(ConfigError):
                        load(self.file)
