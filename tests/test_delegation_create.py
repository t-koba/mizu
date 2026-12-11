"""Production create adapter: exact identity, issued durability, no caller authority.

Mocked Podman wire tests; no supported-host settlement evidence.
"""
import copy
import inspect
import os
from pathlib import Path
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from mizu import delegation_create as create
from mizu.config import Limits, Sandbox
from mizu.delegation_jobs import DelegationJobs, user_cgroup
from mizu.errors import Denied
from mizu.fs import canonical
from mizu.process import Result


def trusted_config():
    return SimpleNamespace(sandbox=Sandbox(), limits=Limits())


def valid_pin(nonce='a', uid=None):
    """Minimal valid persisted pin shape for mocked capture/revalidate."""
    return {'schema': 1, 'release_authority': False,
            'uid': os.getuid() if uid is None else uid, 'nonce': nonce}


class CreateAdapterTests(unittest.TestCase):
    def setUp(self):
        if not hasattr(os, 'getuid'):
            self.skipTest('User-manager binding fixture requires a POSIX uid')
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.store = DelegationJobs(self.root)
        self.job_id = self.store.start('worker', 'fixture', {
            'role': 'helper', 'task': 'bounded fixture', 'profile': 'fixture',
            'source_snapshot': 'a' * 64, 'authority_digest': 'b' * 64})['id']
        reservation = self.store.reservation()
        self.credentials = reservation['id'], reservation['token']
        self.run_id = reservation['run_id']
        directory = self.root / self.run_id
        directory.mkdir()
        self.unit = f'mizu-delegation-{self.run_id}.service'
        self.scope = {'unit': self.unit, 'cgroup': user_cgroup(self.unit)}
        self.container = {'name': 'fixture-' + self.run_id, 'uid': os.getuid(),
                          'marker': self.run_id, 'image': 'c' * 64,
                          'config': {'CreateCommand': ['podman', 'create', '--evil'],
                                     'Cmd': ['decoy']}}
        self.intent = self.store.runner_prepare(
            *self.credentials, str(directory), self.scope, self.container)
        self.config = trusted_config()
        self.spec = {'name': self.container['name'], 'image': self.container['image'],
                     'marker': self.container['marker'], 'uid': self.container['uid']}

    def submit(self):
        return self.store.runner_effect(
            *self.credentials, self.store.reservation()['intent'], 'submit',
            lambda: self.unit, authority_digest='b' * 64)

    def run_create(self, spec=None, intent=None, **kwargs):
        return create.runner_create(
            self.store, self.config, *self.credentials,
            self.store.reservation()['intent'] if intent is None else intent,
            self.spec if spec is None else spec,
            **({'authority_digest': 'b' * 64} | kwargs))

    def test_adapter_accepts_no_caller_callback_or_argv(self):
        params = inspect.signature(create.runner_create).parameters
        self.assertNotIn('operation', params)
        self.assertNotIn('callback', params)
        self.assertNotIn('argv', params)
        self.assertNotIn('command', params)
        params = inspect.signature(create.create_argv).parameters
        self.assertEqual(set(params), {'config', 'spec'})

    def test_create_argv_is_mizu_owned_and_ignores_stored_command(self):
        argv = create.create_argv(self.config, self.spec)
        self.assertNotIn('--evil', argv)
        self.assertNotIn('/bin/sleep', argv)
        for token in argv:
            self.assertNotIn('--evil', token)
        self.assertIn('--remote=false', argv)
        self.assertIn('create', argv)
        self.assertIn('--pull=never', argv)
        self.assertIn(self.spec['name'], argv)
        self.assertIn(f"{create.CREATE_LABEL}={self.run_id}", argv)
        self.assertIn('--network=' + self.config.sandbox.network, argv)
        self.assertIn('--read-only', argv)
        self.assertIn('--cap-drop=ALL', argv)
        self.assertIn('sha256:' + self.spec['image'], argv)
        self.assertNotIn(self.container['config']['CreateCommand'], argv)
        # Resource sizing comes from Config policy, not literals.
        self.assertIn(f"{self.config.sandbox.memory_mb}m", argv)
        self.assertIn(str(self.config.sandbox.cpus), argv)
        self.assertIn(str(self.config.sandbox.pids), argv)
        # No interior command: image defaults supply the never-started payload.
        self.assertEqual(argv[-1], 'sha256:' + self.spec['image'])

    def test_config_policy_evaluated_once_per_entry(self):
        # create_argv must not evaluate the policy redundantly.
        calls = []
        real = create._config_policy
        def counting(config):
            calls.append(1)
            return real(config)
        with mock.patch.object(create, '_config_policy', side_effect=counting):
            create.create_argv(self.config, self.spec)
        self.assertEqual(len(calls), 1)
        calls.clear()
        self.submit()
        pin = valid_pin('once')
        with (mock.patch.object(create, '_config_policy', side_effect=counting),
              mock.patch('mizu.delegation_podman.capture', return_value=pin),
              mock.patch('mizu.delegation_podman.revalidate', return_value=pin),
              mock.patch('mizu.process.run', return_value=Result(0, 'd' * 64 + '\n', '', 'exited', 0))):
            self.run_create()
        # runner_create evaluates once; the internal argv helper reuses it.
        self.assertEqual(len(calls), 1)

    def test_strict_spec_validation(self):
        bad_specs = [
            {'name': self.spec['name'], 'image': self.spec['image'], 'marker': self.spec['marker']},
            {**self.spec, 'extra': 1},
            {**self.spec, 'name': 'bad name!'},
            {**self.spec, 'name': ''},
            {**self.spec, 'image': 'short'},
            {**self.spec, 'marker': 'short'},
            {**self.spec, 'uid': 'not-int'},
            {**self.spec, 'uid': os.getuid() + 1},
        ]
        for bad in bad_specs:
            with self.subTest(bad=bad):
                with self.assertRaises(Denied):
                    create.create_argv(self.config, bad)
        # Config policy gaps fail closed without literals.
        for mutate in ('timeout', 'maximum', 'memory', 'network'):
            cfg = copy.deepcopy(self.config)
            if mutate == 'timeout':
                cfg.sandbox = cfg.sandbox.__class__(**{**cfg.sandbox.__dict__, 'cleanup_timeout_seconds': 0})
            elif mutate == 'maximum':
                cfg.limits = cfg.limits.__class__(**{**cfg.limits.__dict__, 'output_bytes': 0})
            elif mutate == 'memory':
                cfg.sandbox = cfg.sandbox.__class__(**{**cfg.sandbox.__dict__, 'memory_mb': 0})
            else:
                cfg.sandbox = cfg.sandbox.__class__(**{**cfg.sandbox.__dict__, 'network': ''})
            with self.subTest(policy=mutate):
                with self.assertRaises(Denied):
                    create.create_argv(cfg, self.spec)

    def test_spec_must_equal_persisted_intent(self):
        self.submit()
        for field, value in (('name', 'other-' + self.run_id), ('image', 'd' * 64),
                             ('marker', '0' * 32), ('uid', os.getuid())):
            bad = dict(self.spec)
            if field == 'uid' and value == os.getuid():
                continue  # same uid is not a mismatch; use marker mismatch instead
            bad[field] = value
            # uid mismatch with same host uid cannot happen; marker mismatch covers it.
            if field == 'uid':
                continue
            with self.subTest(field=field):
                with (mock.patch('mizu.delegation_podman.capture') as capture,
                      mock.patch('mizu.process.run') as run):
                    with self.assertRaises(Denied):
                        self.run_create(spec=bad)
                    run.assert_not_called()
                    capture.assert_not_called()
        self.assertEqual(self.store.reservation()['intent']['attempts']['create']['state'], 'not-issued')
        self.assertIsNone(self.store.reservation()['intent'].get('podman_pin'))

    def test_unpinned_intent_cannot_create_without_pin(self):
        # Test-only prepare without a real pin remains unable to create via
        # the production adapter: a refusing capture fails closed with no
        # external create and no pin mutation. The low-level effect fence
        # itself still admits test-only lambdas (no external Podman call);
        # only the production create enforces the persisted pin.
        self.submit()
        intent = self.store.reservation()['intent']
        self.assertIsNone(intent.get('podman_pin'))
        with (mock.patch('mizu.delegation_podman.capture', side_effect=Denied('no pin')),
              mock.patch('mizu.process.run') as run):
            with self.assertRaises(Denied):
                self.run_create()
            run.assert_not_called()
        current = self.store.reservation()['intent']
        self.assertIsNone(current.get('podman_pin'))
        self.assertEqual(current['attempts']['create']['state'], 'not-issued')

    def test_invalid_pin_prevents_create(self):
        self.submit()
        # Direct pin persistence rejects malformed pins without mutation.
        for bad_pin in ({'pin': 'fixture'},
                        {'schema': True, 'release_authority': False, 'uid': os.getuid()},
                        {'schema': 2, 'release_authority': False, 'uid': os.getuid()},
                        {'schema': 1, 'release_authority': True, 'uid': os.getuid()},
                        {'schema': 1, 'release_authority': False, 'uid': os.getuid() + 100000}):
            with self.subTest(bad_pin=bad_pin):
                with self.assertRaises(Denied):
                    self.store.runner_podman_pin(
                        *self.credentials, bad_pin, authority_digest='b' * 64)
        self.assertIsNone(self.store.reservation()['intent'].get('podman_pin'))
        # runner_create with a malformed captured pin fails closed before any create.
        with (mock.patch('mizu.delegation_podman.capture', return_value={'pin': 'fixture'}),
              mock.patch('mizu.process.run') as run):
            with self.assertRaises(Denied):
                self.run_create()
            run.assert_not_called()
        self.assertIsNone(self.store.reservation()['intent'].get('podman_pin'))
        self.assertEqual(self.store.reservation()['intent']['attempts']['create']['state'], 'not-issued')

    def test_persisted_pin_in_ledger_before_process_run_and_no_replay(self):
        self.submit()
        pin = valid_pin('ledger')
        seen = {}
        def fake_run(argv, *, timeout, maximum, env):
            # Both the pin and issued are already durable before this call
            # (same store.lock); read the file directly without re-acquiring.
            from mizu.fs import loads_finite as _loads
            state = _loads((self.store.root / 'state.json').read_bytes())
            intent = state['jobs'][self.job_id]['intent']
            seen['pin'] = dict(intent['podman_pin'])
            seen['state'] = dict(intent['attempts']['create'])
            self.assertEqual(canonical(intent['podman_pin']), canonical(pin))
            self.assertEqual(argv, create.create_argv(self.config, self.spec))
            self.assertEqual(timeout, self.config.sandbox.cleanup_timeout_seconds)
            self.assertEqual(maximum, self.config.limits.output_bytes)
            return Result(0, 'd' * 64 + '\n', '', 'exited', 0)
        with (mock.patch('mizu.delegation_podman.capture', return_value=pin) as capture,
              mock.patch('mizu.delegation_podman.revalidate', return_value=pin) as revalidate,
              mock.patch('mizu.process.run', side_effect=fake_run) as run):
            self.assertEqual(self.run_create(), 'd' * 64)
            run.assert_called_once()
            capture.assert_called_once_with(self.config)
            # Consumed persisted pin is revalidated immediately before and after.
            self.assertEqual(revalidate.call_count, 2)
            for call in revalidate.call_args_list:
                self.assertEqual(call.args, (self.config, pin))
        self.assertEqual(seen['state'], {'state': 'issued', 'result': None})
        self.assertEqual(canonical(seen['pin']), canonical(pin))
        completed = self.store.reservation()['intent']
        self.assertEqual(completed['attempts']['create'],
                         {'state': 'completed', 'result': 'd' * 64})
        # The pin is preserved after the completed create.
        self.assertEqual(canonical(completed['podman_pin']), canonical(pin))
        # No replay of a completed create.
        with mock.patch('mizu.process.run') as run:
            with self.assertRaises(Denied):
                self.run_create()
            run.assert_not_called()

    def test_invalid_result_leaves_issued_and_pin_preserved(self):
        self.submit()
        stale_intent = self.store.reservation()['intent']
        pin = valid_pin('result')
        for stdout in ('short-id\n', ''):
            with self.subTest(stdout=stdout):
                with (mock.patch('mizu.delegation_podman.capture', return_value=pin),
                      mock.patch('mizu.delegation_podman.revalidate', return_value=pin) as revalidate,
                      mock.patch('mizu.process.run',
                                 return_value=Result(0, stdout, '', 'exited', 0))):
                    with self.assertRaises(Denied):
                        self.run_create()
                    self.assertEqual(revalidate.call_count, 2)
                current = self.store.reservation()['intent']
                self.assertEqual(current['attempts']['create']['state'], 'issued')
                self.assertEqual(canonical(current['podman_pin']), canonical(pin))
                # Current issued and stale pre-pin intents both refuse before
                # Podman info or create; neither can replay the uncertain call.
                for retry_intent in (current, stale_intent):
                    with (mock.patch('mizu.delegation_podman.capture') as capture,
                          mock.patch('mizu.process.run') as run):
                        with self.assertRaises(Denied):
                            self.run_create(intent=retry_intent)
                        capture.assert_not_called()
                        run.assert_not_called()
                # Reset for next subtest via fresh store.
                self.setUp()
                self.submit()

    def test_exact_pin_mismatch_refusal_prevents_create(self):
        self.submit()
        first = valid_pin('first')
        # Durably pin the first identity directly.
        persisted = self.store.runner_podman_pin(
            *self.credentials, first, authority_digest='b' * 64)
        self.assertEqual(canonical(persisted['podman_pin']), canonical(first))
        # A different captured identity conflicts before any admission.
        second = valid_pin('second')
        self.assertNotEqual(canonical(first), canonical(second))
        with (mock.patch('mizu.delegation_podman.capture', return_value=second) as capture,
              mock.patch('mizu.delegation_podman.revalidate') as revalidate,
              mock.patch('mizu.process.run') as run):
            with self.assertRaises(Denied):
                self.run_create()
            run.assert_not_called()
            capture.assert_called_once_with(self.config)
            revalidate.assert_not_called()
        current = self.store.reservation()['intent']
        self.assertEqual(canonical(current['podman_pin']), canonical(first))
        self.assertEqual(current['attempts']['create']['state'], 'not-issued')
        # A capture refusal also prevents create with no issued marker.
        self.setUp()
        self.submit()
        with (mock.patch('mizu.delegation_podman.capture', side_effect=Denied('no pin')),
              mock.patch('mizu.process.run') as run):
            with self.assertRaises(Denied):
                self.run_create()
            run.assert_not_called()
        current = self.store.reservation()['intent']
        self.assertIsNone(current.get('podman_pin'))
        self.assertEqual(current['attempts']['create']['state'], 'not-issued')

    def test_pin_revalidate_and_process_failure_preserve_pin_without_replay(self):
        self.submit()
        pin = valid_pin('stable')
        # Revalidate-before failure: no external create, but issued with pin.
        with (mock.patch('mizu.delegation_podman.capture', return_value=pin),
              mock.patch('mizu.delegation_podman.revalidate', side_effect=Denied('changed')),
              mock.patch('mizu.process.run') as run):
            with self.assertRaises(Denied):
                self.run_create()
            run.assert_not_called()
        current = self.store.reservation()['intent']
        self.assertEqual(current['attempts']['create']['state'], 'issued')
        self.assertEqual(canonical(current['podman_pin']), canonical(pin))
        with mock.patch('mizu.process.run') as run:
            with self.assertRaises(Denied):
                self.run_create()
            run.assert_not_called()
        # Revalidate-after failure: the single create ran once, then failed closed.
        self.setUp()
        self.submit()
        calls = {'n': 0}
        def flapping(config, persisted):
            calls['n'] += 1
            self.assertEqual(canonical(persisted), canonical(pin))
            if calls['n'] == 1:
                return pin
            raise Denied('changed during create')
        with (mock.patch('mizu.delegation_podman.capture', return_value=pin),
              mock.patch('mizu.delegation_podman.revalidate', side_effect=flapping),
              mock.patch('mizu.process.run', return_value=Result(0, 'd' * 64 + '\n', '', 'exited', 0)) as run):
            with self.assertRaises(Denied):
                self.run_create()
            run.assert_called_once()
        current = self.store.reservation()['intent']
        self.assertEqual(current['attempts']['create']['state'], 'issued')
        self.assertEqual(canonical(current['podman_pin']), canonical(pin))
        # Process failure also preserves the pin with no replay.
        self.setUp()
        self.submit()
        with (mock.patch('mizu.delegation_podman.capture', return_value=pin),
              mock.patch('mizu.delegation_podman.revalidate', return_value=pin) as revalidate,
              mock.patch('mizu.process.run', side_effect=OSError('lost'))):
            with self.assertRaises(OSError):
                self.run_create()
            self.assertEqual(revalidate.call_count, 2)
        current = self.store.reservation()['intent']
        self.assertEqual(current['attempts']['create']['state'], 'issued')
        self.assertEqual(canonical(current['podman_pin']), canonical(pin))
        with mock.patch('mizu.process.run') as run:
            with self.assertRaises(Denied):
                self.run_create()
            run.assert_not_called()

    def test_handback_paths_still_refuse(self):
        self.submit()
        pin = valid_pin('handback')
        with (mock.patch('mizu.delegation_podman.capture', return_value=pin),
              mock.patch('mizu.delegation_podman.revalidate', return_value=pin),
              mock.patch('mizu.process.run', return_value=Result(0, 'd' * 64 + '\n', '', 'exited', 0))):
            cid = self.run_create()
        self.store.runner_bind(*self.credentials, self.store.reservation()['intent']['directory']['path'],
                               self.scope, [{'name': self.spec['name'], 'id': cid, 'uid': self.spec['uid']}],
                               authority_digest='b' * 64)
        self.store.runner_started(*self.credentials, authority_digest='b' * 64)
        self.store.runner_finished(*self.credentials, 'failed')
        with self.assertRaisesRegex(Denied, 'handback unsupported'):
            self.store.runner_quiescent(*self.credentials, 'Evidence')
