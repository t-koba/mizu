"""Offline gate preflight and structured, privacy-safe unittest diagnostics."""
from contextlib import nullcontext, redirect_stderr
from functools import partial
import importlib.util
import io
import hashlib
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from unittest import mock
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
UPLOAD_ARTIFACT_USE = re.compile(
    r'^uses: actions/upload-artifact@[0-9a-f]{40}(?: # v[0-9]+\.[0-9]+\.[0-9]+)?$')


def load_script(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / 'scripts' / (name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CHECK = load_script('check')
CHILD = load_script('check_unittest')
INSTALLER = load_script('install')

#: The core job's plain per-cell scope: every core cell shares the same
#: 60-minute cap. The Linux/3.13 full suite plus the installer, sdist and OCI
#: steps run once in the durable-contract job instead of a 120-minute cell.
CORE_SCOPE_EXPRESSION = "timeout-minutes: 60"


def write_adapter(base: Path, deps, installed: dict):
    (base).mkdir(parents=True, exist_ok=True)
    (base / 'package.json').write_text(json.dumps({"dependencies": deps}), encoding='utf-8')
    for name, version in installed.items():
        target = base / 'node_modules' / name
        target.mkdir(parents=True, exist_ok=True)
        (target / 'package.json').write_text(json.dumps({"version": version}), encoding='utf-8')
    return base


def _absolute_bash():
    """Resolve an absolute shell; a PATH entry can be a shim, not bash."""
    system = '/bin/bash'
    if os.path.isfile(system) and os.access(system, os.X_OK):
        return system
    found = shutil.which('bash')
    return os.path.abspath(found) if found else None




class WrapperTraceDiagnosticFixture:
    """Bounded diagnostic producer for the offline failure-summary test.

    The synthetic test ID is intentionally unchanged: check.py and
    check_unittest.py allow this one closed-schema diagnostic by exact ID.
    """

    @staticmethod
    def _hermetic_wrapper_env():
        # Non-interactive bash sources BASH_ENV before the script body.
        return {k: v for k, v in os.environ.items() if k not in ('BASH_ENV', 'ENV')}

    def _bash_control(self, env=None):
        if env is None:
            env = self._hermetic_wrapper_env()
        try:
            probe = subprocess.run([_absolute_bash(), '-c', 'printf mizu-control'],
                capture_output=True, timeout=10, env=env)
        except (OSError, subprocess.TimeoutExpired):
            return False, False
        return (probe.returncode == 0 and probe.stdout == b'mizu-control',
                len(probe.stderr) == 0)

    def read_wrapper_trace(self, root, mode_index, returncode, *, stdout='', stderr=''):
        trace = root / 'trace.jsonl'
        try:
            return trace.read_text()
        except OSError as error:
            # Only fixed, relative identities may leave this disposable fixture.
            stage_paths = {'prefix': 'prefix with spaces', 'bin': 'bin with spaces',
                           'config': 'private configuration/config.toml'}
            try:
                observed = json.loads((root / 'setup.invoked.json').read_text())
            except (OSError, ValueError):
                observed = None
            wrapper_path = root / 'scripts' / 'test-install.sh'
            try:
                wrapper_bytes = wrapper_path.stat().st_size if wrapper_path.is_file() else None
            except OSError:
                wrapper_bytes = None
            try:
                with open(wrapper_path, 'rb') as handle:
                    file_digest = hashlib.sha256()
                    for chunk in iter(lambda: handle.read(1048576), b''):
                        file_digest.update(chunk)
                    wrapper_sha256 = file_digest.hexdigest()
            except OSError:
                wrapper_sha256 = None
            control_ok, control_stderr_empty = self._bash_control()
            stderr_bytes = stderr.encode('utf-8')
            error.add_note('wrapper trace diagnostic: ' + json.dumps({
                'mode_index': mode_index, 'wrapper_returncode': returncode,
                'root_exists': root.exists(), 'trace_exists': trace.exists(),
                'setup_invoked': (root / 'setup.invoked.json').exists(),
                'cli_invoked': (root / 'cli.invoked').exists(),
                'fixture_paths': {'root': '.', 'trace': 'trace.jsonl',
                    'wrapper': 'scripts/test-install.sh',
                    'setup': 'scripts/fake-setup.py', 'cli': 'scripts/fake-cli.py'},
                'stage_paths': stage_paths if observed == stage_paths else None,
                'errno': error.errno,
                'wrapper_stdout_empty': stdout == '',
                'wrapper_stderr_empty': stderr == '',
                'wrapper_bytes': wrapper_bytes,
                'wrapper_sha256': wrapper_sha256,
                'wrapper_stderr_bytes': len(stderr_bytes),
                'wrapper_stderr_sha256': hashlib.sha256(stderr_bytes).hexdigest(),
                'bash_control_ok': control_ok,
                'bash_control_stderr_empty': control_stderr_empty,
            }, sort_keys=True))
            raise


_REAL_SYNTAX_CHECK = CHECK.check_python_syntax
_SYNTAX_CHECKED = []


def _syntax_check_once(*args, **kwargs):
    """Scan the unchanged repository's syntax once per test process.

    Every gate invocation in this module would otherwise rescan the whole
    tree, which dwarfs the control flow the tests assert.
    """
    if not _SYNTAX_CHECKED:
        _SYNTAX_CHECKED.append(True)
        return _REAL_SYNTAX_CHECK(*args, **kwargs)


CHECK.check_python_syntax = _syntax_check_once


class WorkflowTriggerTests(unittest.TestCase):
    def test_integration_branch_has_no_automatic_push_ci(self):
        workflow = (ROOT / '.github' / 'workflows' / 'ci.yml').read_text(encoding='utf-8')
        lines = workflow.splitlines()
        push_blocks = []
        for index, line in enumerate(lines):
            if line != '  push:':
                continue
            body = []
            for following in lines[index + 1:]:
                if following and not following.startswith('    '):
                    break
                body.append(following)
            push_blocks.append(body)
        self.assertEqual(len(push_blocks), 1)
        push = push_blocks[0]
        self.assertIn('branches: [main]', [line.strip() for line in push])
        self.assertIn("tags: ['*']", [line.strip() for line in push])
        self.assertNotIn('mizu', '\n'.join(lines[:lines.index('permissions:')]))
        self.assertIn('  pull_request:', workflow)
        self.assertIn('  workflow_dispatch:', workflow)


class CheckTimeoutTests(unittest.TestCase):
    def test_suite_child_budget_covers_setup_child_timeout_and_receipt_path(self):
        child_timeout = CHECK._unittest_timeout_seconds()
        self.assertEqual(child_timeout, 1800)
        self.assertEqual(CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS, 600)
        workflow = (ROOT / '.github' / 'workflows' / 'ci.yml').read_text(encoding='utf-8')
        self.assertIn(CORE_SCOPE_EXPRESSION, workflow)
        # Exercise the 60-second setup case, the bounded later phase, both
        # bounded cleanup waits, process-group termination (1 s grace + 5 s
        # reap), and the suffix/receipt reserve: 3246 s total, leaving 354 s.
        required = CHECK.modelled_gate_seconds(child_timeout)
        self.assertEqual(required, 3246)
        self.assertGreaterEqual(60 * 60, required)

    def test_gate_host_cost_options_preserve_defaults_and_validate_range(self):
        parser = CHECK._gate_parser()
        defaults = parser.parse_args([])
        self.assertEqual(defaults.suite_child_timeout, 1800)
        self.assertEqual(defaults.later_phase_budget, 1200)
        self.assertEqual(defaults.check_timeout, 600)
        self.assertEqual(defaults.provision_timeout, 300)
        configured = parser.parse_args(['--suite-child-timeout', '900',
                                        '--later-phase-budget', '600',
                                        '--check-timeout', '7',
                                        '--provision-timeout', '8'])
        self.assertEqual(configured.suite_child_timeout, 900)
        self.assertEqual(configured.later_phase_budget, 600)
        self.assertEqual(configured.check_timeout, 7)
        self.assertEqual(configured.provision_timeout, 8)
        for arguments in (['--suite-child-timeout', '0'],
                          ['--later-phase-budget', '0'],
                          ['--check-timeout', '0'],
                          ['--provision-timeout', '0'],
                          ['--suite-child-timeout', 'abc'],
                          ['--later-phase-budget', '86401'],
                          ['--check-timeout', '86401'],
                          ['--provision-timeout', 'abc']):
            with mock.patch('sys.stderr', new=io.StringIO()):
                with self.assertRaises(SystemExit):
                    parser.parse_args(arguments)

    def test_configured_check_timeout_reaches_a_later_phase_child(self):
        with tempfile.TemporaryDirectory() as temporary:
            report = Path(temporary) / 'report.json'
            budgets = []

            class FakeProcess:
                def __init__(self, command, **kwargs):
                    self.stdout = io.StringIO('synthetic failure\n')

                def wait(self, timeout):
                    budgets.append(timeout)
                    return 1

                def kill(self):
                    pass

            # The budget plumbing is the subject; the whole-tree syntax phase
            # and source manifest have their own tests.
            with mock.patch.object(CHECK.sys, 'argv', [
                        'check.py', '--report', str(report), '--no-provision',
                        '--check-timeout', '7',
                        '--allow-not-run', ','.join(CHECK.SDK_GATE_NAMES)]), \
                    mock.patch.object(CHECK, 'spawn', FakeProcess), \
                    mock.patch.object(CHECK, 'popen_kwargs', return_value={}), \
                    mock.patch.object(CHECK, 'terminate_process', return_value=None), \
                    mock.patch.object(CHECK, 'javascript_sources', return_value=[]), \
                    mock.patch.object(CHECK, 'shell_sources', return_value=[]), \
                    mock.patch.object(CHECK, 'node_version', return_value='v0.test'), \
                    mock.patch.object(CHECK, 'pi_sdk_deps_status',
                                      return_value=('absent', 'not installed')), \
                    mock.patch.object(CHECK.shutil, 'which',
                                      side_effect=lambda name: '/usr/bin/node' if name == 'node' else None), \
                    mock.patch.object(CHECK, 'bash_available', return_value=False), \
                    mock.patch.object(CHECK, 'check_python_syntax', return_value=None), \
                    mock.patch.object(CHECK, 'source_manifest_sha', return_value='0' * 64), \
                    mock.patch.object(CHECK.sys, 'stdout', io.StringIO()):
                self.assertEqual(CHECK.main(), 1)
            self.assertIn(7, budgets)

    def test_configured_provision_timeout_reaches_pinned_install(self):
        with tempfile.TemporaryDirectory() as temporary:
            report = Path(temporary) / 'report.json'
            provisioned = []

            class FakeProcess:
                def __init__(self, command, **kwargs):
                    self.stdout = io.StringIO('synthetic failure\n')

                def wait(self, timeout):
                    return 1

                def kill(self):
                    pass

            def fake_provision(adapter, *, timeout):
                provisioned.append(timeout)
                time.sleep(0.02)
                return 'ready', ''

            # The budget plumbing is the subject; the whole-tree syntax phase
            # and source manifest have their own tests.
            with mock.patch.object(CHECK.sys, 'argv', [
                        'check.py', '--report', str(report), '--provision-timeout', '8']), \
                    mock.patch.object(CHECK, 'spawn', FakeProcess), \
                    mock.patch.object(CHECK, 'popen_kwargs', return_value={}), \
                    mock.patch.object(CHECK, 'terminate_process', return_value=None), \
                    mock.patch.object(CHECK, 'javascript_sources', return_value=[]), \
                    mock.patch.object(CHECK, 'shell_sources', return_value=[]), \
                    mock.patch.object(CHECK, 'node_version', return_value='v0.test'), \
                    mock.patch.object(CHECK, 'pi_sdk_deps_status',
                                      return_value=('absent', 'not installed')), \
                    mock.patch.object(CHECK, 'provision_pinned_dependencies',
                                      side_effect=fake_provision), \
                    mock.patch.object(CHECK.shutil, 'which',
                                      side_effect=lambda name: '/usr/bin/node' if name == 'node' else None), \
                    mock.patch.object(CHECK, 'bash_available', return_value=False), \
                    mock.patch.object(CHECK, 'check_python_syntax', return_value=None), \
                    mock.patch.object(CHECK, 'source_manifest_sha', return_value='0' * 64), \
                    mock.patch.object(CHECK.sys, 'stdout', io.StringIO()):
                self.assertEqual(CHECK.main(), 1)
            self.assertEqual(provisioned, [8, 8])
            phase = json.loads(report.read_text(encoding='utf-8'))['later_phase']
            self.assertEqual(phase['installs'], 2)
            self.assertGreaterEqual(phase['install_seconds'], 0.03)
            self.assertGreaterEqual(phase['consumed_seconds'], phase['install_seconds'])
            self.assertEqual(phase['budget_seconds'], CHECK.LATER_PHASE_BUDGET_SECONDS)

    def test_configured_host_cost_bounds_reach_the_modelled_path(self):
        self.assertEqual(CHECK._unittest_timeout_seconds(900), 900)
        self.assertEqual(CHECK.modelled_gate_seconds(900, 600),
                         CHECK.SETUP_RESERVE_SECONDS + 900 + 600
                         + CHECK.CLEANUP_RESERVE_SECONDS + CHECK.RECEIPT_RESERVE_SECONDS)
        self.assertEqual(CHECK.core_cell_scope_seconds(900, 10, 600),
                         CHECK.modelled_gate_seconds(900, 600) + 10)

    def test_matrix_job_scopes_hold_the_modelled_gate_path(self):
        # A job scope that is shorter than the gate's own modelled path kills
        # a healthy run before the gate can report its bounded outcome, so
        # the enclosing scope must never be the tighter bound.
        scopes = self._core_cell_scopes()
        self.assertGreaterEqual(scopes['windows'] * 60,
                                CHECK.modelled_gate_seconds(CHECK._unittest_timeout_seconds()))
        self.assertGreaterEqual(scopes['posix'] * 60,
                                CHECK.modelled_gate_seconds(CHECK._unittest_timeout_seconds()))

    def test_durable_job_scope_holds_the_gate_path_and_oci_step(self):
        # The durable job runs the source gate as its own separate step; the
        # installer and sdist stage without it, so their contribution is zero.
        # The scope holds the gate's bounded path plus the separate OCI step's
        # 600 s cap: 3246 + 600 = 3846 s inside the 70-minute job.
        oci = self._oci_step_timeout()
        required = (CHECK.core_cell_scope_seconds(CHECK._unittest_timeout_seconds(), 0)
                    + oci)
        self.assertEqual(required, 3246 + 600)
        workflow = (ROOT / '.github' / 'workflows' / 'ci.yml').read_text(encoding='utf-8')
        match = re.search(r'durable-contract:.*?timeout-minutes: (\d+)', workflow, re.S)
        self.assertIsNotNone(match)
        self.assertGreaterEqual(int(match.group(1)) * 60, required)

    def test_later_phase_counts_the_children_the_gate_actually_runs(self):
        # The later phase runs one child per check: the transport suite,
        # every SDK contract suite that is not waived, one syntax check per
        # JavaScript file, and one per shell wrapper on a POSIX host. The
        # account of the product's own CI is these counts, so they are
        # pinned here: a changed file set must change this account.
        self.assertEqual(CHECK.later_phase_child_count(platform='posix'), 21)
        self.assertEqual(CHECK.later_phase_child_count(platform='nt'), 14)
        self.assertEqual(len(CHECK.SDK_GATE_NAMES), 4)
        self.assertEqual(CHECK.later_phase_child_count(
            platform='posix', sdk_suites=len(CHECK.SDK_GATE_NAMES)), 25)
        self.assertEqual(len(CHECK.javascript_sources()), 13)
        self.assertEqual(len(CHECK.shell_sources()), 7)

    def test_later_phase_is_bounded_as_a_whole_not_per_child(self):
        # The model must hold the phase's own budget, not one child's: the
        # phase runs one child per check, so a per-child term would make
        # every enclosing scope grow with the number of checked files.
        self.assertEqual(CHECK.LATER_PHASE_BUDGET_SECONDS, 1200)
        modelled = (CHECK.SETUP_RESERVE_SECONDS + 1000
                    + CHECK.LATER_PHASE_BUDGET_SECONDS
                    + CHECK.CLEANUP_RESERVE_SECONDS + CHECK.RECEIPT_RESERVE_SECONDS)
        self.assertEqual(CHECK.modelled_gate_seconds(1000), modelled)
        per_child = (CHECK.SETUP_RESERVE_SECONDS + 1000
                     + CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS
                     + CHECK.CLEANUP_RESERVE_SECONDS + CHECK.RECEIPT_RESERVE_SECONDS)
        self.assertNotEqual(CHECK.modelled_gate_seconds(1000), per_child)
        # The budget is sized for two full child bounds: with no install the
        # first child gets its cap, and one hung child still leaves the next
        # child a positive run. Installs draw from the same budget.
        self.assertGreaterEqual(CHECK.LATER_PHASE_BUDGET_SECONDS,
                                 2 * CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS)
        phase = CHECK.LaterPhase()
        self.assertEqual(phase.timeout_for(CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS),
                         CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS)
        phase.consume(CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS)
        self.assertEqual(phase.timeout_for(CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS),
                         CHECK.LATER_PHASE_BUDGET_SECONDS
                         - CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS
                         - CHECK.CLEANUP_RESERVE_SECONDS)
        # A maximum install plus a hung child leaves 234 s, not the full cap.
        phase = CHECK.LaterPhase()
        phase.consume_install(CHECK.NPM_PROVISION_TIMEOUT_SECONDS)
        phase.consume(CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS)
        self.assertEqual(phase.timeout_for(CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS),
                         CHECK.LATER_PHASE_BUDGET_SECONDS
                         - CHECK.NPM_PROVISION_TIMEOUT_SECONDS
                         - CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS
                         - CHECK.CLEANUP_RESERVE_SECONDS)
        # Two maximum installs also reduce the next child below its cap; when
        # that child uses its bound the phase is spent and refuses the next.
        phase = CHECK.LaterPhase()
        phase.consume_install(CHECK.NPM_PROVISION_TIMEOUT_SECONDS)
        phase.consume_install(CHECK.NPM_PROVISION_TIMEOUT_SECONDS)
        bound = phase.timeout_for(CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS)
        self.assertEqual(bound, CHECK.LATER_PHASE_BUDGET_SECONDS
                         - 2 * CHECK.NPM_PROVISION_TIMEOUT_SECONDS
                         - CHECK.CLEANUP_RESERVE_SECONDS)
        self.assertLess(bound, CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS)
        phase.consume(bound)
        self.assertIsNone(phase.timeout_for(CHECK.DEFAULT_CHECK_TIMEOUT_SECONDS))

    def test_later_phase_charges_installs_to_the_same_budget(self):
        phase = CHECK.LaterPhase(budget=1000)
        phase.consume(100)
        phase.consume_install(300)
        self.assertEqual(phase.installs, 1)
        self.assertEqual(phase.install_seconds, 300)
        self.assertEqual(phase.consumed, 400)
        self.assertEqual(phase.remaining(), 600)
        # The next child still reserves its cleanup inside the remainder.
        self.assertEqual(phase.timeout_for(600), 600 - CHECK.CLEANUP_RESERVE_SECONDS)

    def test_later_phase_reserves_each_child_cleanup(self):
        phase = CHECK.LaterPhase(budget=1000)
        self.assertEqual(phase.timeout_for(600), 600)
        self.assertEqual(phase.timeout_for(5000),
                         1000 - CHECK.CLEANUP_RESERVE_SECONDS)
        # A child the phase can no longer afford is refused, never skipped.
        phase.consume(1000)
        self.assertIsNone(phase.timeout_for(600))
        entry = CHECK.phase_exhausted_entry('javascript-syntax:scripts/check-pi-sdk.mjs',
                                            phase.budget)
        self.assertEqual(entry['status'], 'fail')
        self.assertIsNone(entry['exit_code'])
        self.assertEqual(entry['reason'], 'later-phase-budget-exhausted')
        self.assertIn('1000', entry['details'])

    def test_the_later_phase_refuses_a_child_it_cannot_afford(self):
        # Half a second left in the phase: a child given that would be
        # spawned with a zero-second bound and report a plain timeout, so
        # the phase refuses the child and records its own reason.
        phase = CHECK.LaterPhase(budget=1000)
        phase.consume(1000 - CHECK.CLEANUP_RESERVE_SECONDS - 0.5)
        self.assertIsNone(phase.timeout_for(600))

    def test_gate_refuses_the_later_phase_it_cannot_afford(self):
        # The gate itself, end to end: with the phase budget spent, every
        # later child is refused and recorded as a failure with the reason,
        # and none of them runs.
        if not shutil.which('node'):
            self.skipTest('node is required for the later phase')
        with tempfile.TemporaryDirectory() as temporary:
            report = Path(temporary) / 'offline.json'
            wrapper = Path(temporary) / 'gate.py'
            waivers = ('node-durable-contract-tests,node-pi-sdk-contract-tests,'
                       'node-pi-reasoning-replay-tests,node-pi-namespace-tests')
            wrapper.write_text(
                'import importlib.util, sys\n'
                f'spec = importlib.util.spec_from_file_location("check", {str(ROOT / "scripts" / "check.py")!r})\n'
                'module = importlib.util.module_from_spec(spec)\n'
                'spec.loader.exec_module(module)\n'
                f'sys.argv = ["check.py", "--report", {str(report)!r}, "--allow-not-run", {waivers!r}, '
                '"--suite-child-timeout", "1", "--later-phase-budget", "1"]\n'
                'sys.exit(module.main())\n', encoding='utf-8')
            completed = subprocess.run([sys.executable, str(wrapper)], cwd=ROOT,
                                       capture_output=True, text=True, timeout=300)
            self.assertEqual(completed.returncode, 1)
            receipt = json.loads(report.read_text(encoding='utf-8'))
        refused = [entry for entry in receipt['checks']
                   if entry.get('reason') == 'later-phase-budget-exhausted']
        self.assertTrue(refused)
        self.assertTrue(all(entry['status'] == 'fail' for entry in refused))
        self.assertFalse(receipt['ok'])
        # The phase's own evidence matches the children it refused.
        self.assertEqual(receipt['later_phase']['children'], len(refused))
        self.assertEqual(receipt['later_phase']['suite_child_timeout_seconds'], 1)
        self.assertEqual(receipt['later_phase']['budget_seconds'], 1)
        self.assertEqual(receipt['later_phase']['consumed_seconds'], 0.0)
        self.assertEqual(receipt['later_phase']['installs'], 0)
        self.assertEqual(receipt['later_phase']['install_seconds'], 0.0)
        # Every later child the gate would run in this configuration is
        # refused, and nothing else is: the transport suite, one syntax
        # check per JavaScript file, and one per shell wrapper where the
        # gate finds a functional bash. A refused child is never a passed
        # one.
        expected = {'node-transport-and-extension-tests'}
        expected.update('javascript-syntax:' + path.relative_to(ROOT).as_posix()
                        for path in CHECK.javascript_sources())
        if os.name == 'posix' and CHECK.bash_available():
            expected.update('shell-syntax:' + path.name for path in CHECK.shell_sources())
        # An SDK contract suite is a child of the phase only where its
        # pinned dependencies are ready: the matrix cells have none, the
        # durable job has all of them.
        durable_name, pi_sdk_name, namespace_name, replay_name = CHECK.SDK_GATE_NAMES
        durable_state, _ = CHECK.pi_sdk_deps_status(ROOT / 'adapters' / 'pi-durable')
        pi_state, _ = CHECK.pi_sdk_deps_status(ROOT / 'adapters' / 'pi')
        if durable_state == 'ready':
            expected.add(durable_name)
        if pi_state == 'ready':
            expected.add(pi_sdk_name)
            expected.add(namespace_name)
        if pi_state == 'ready' and durable_state == 'ready':
            expected.add(replay_name)
        self.assertEqual({entry['name'] for entry in refused}, expected)
        passed = {entry['name'] for entry in receipt['checks']
                  if entry['status'] == 'pass'}
        self.assertFalse(passed & expected)

    def _core_cell_scopes(self) -> dict:
        """Read the core job's shared per-cell scope from the workflow.

        Every core cell shares the same plain 60-minute cap.
        """
        workflow = (ROOT / '.github' / 'workflows' / 'ci.yml').read_text(encoding='utf-8')
        self.assertIn(CORE_SCOPE_EXPRESSION, workflow)
        core = workflow.split('  core:\n', 1)[1].split('  platform-compatibility:\n', 1)[0]
        self.assertIn('    timeout-minutes: 60\n', core)
        self.assertNotIn("matrix.python == '3.13'", core)
        return {'windows': 60, 'posix': 60}

    def _oci_step_timeout(self) -> int:
        """Read the separate OCI integration step's own workflow cap."""
        workflow = (ROOT / '.github' / 'workflows' / 'ci.yml').read_text(encoding='utf-8')
        step = re.search(
            r'name: Rootless OCI persistent exec integration\n(.*?)(?=\n\s*- name:|\Z)',
            workflow, re.S)
        self.assertIsNotNone(step)
        match = re.search(r'timeout-minutes: (\d+)', step.group(1))
        self.assertIsNotNone(match)
        return int(match.group(1)) * 60

    def test_durable_contract_job_scope_covers_the_modelled_gate_path(self):
        # The authoritative job runs the whole gate on a POSIX host after
        # provisioning two pinned adapters. Each install is charged to the
        # later phase, so the scope holds the modelled path and the phase
        # budget must be able to pay for both installs at the product's own
        # per-adapter provisioning bound.
        required = CHECK.modelled_gate_seconds(CHECK._unittest_timeout_seconds())
        self.assertGreaterEqual(CHECK.LATER_PHASE_BUDGET_SECONDS,
                                 2 * CHECK.NPM_PROVISION_TIMEOUT_SECONDS)
        workflow = (ROOT / '.github' / 'workflows' / 'ci.yml').read_text(encoding='utf-8')
        match = re.search(r'durable-contract:.*?timeout-minutes: (\d+)', workflow, re.S)
        self.assertIsNotNone(match)
        self.assertGreaterEqual(int(match.group(1)) * 60, required)

    def test_ci_provisions_both_pi_adapters_for_unwaived_contract_gates(self):
        workflow = (ROOT / '.github' / 'workflows' / 'ci.yml').read_text(encoding='utf-8')
        self.assertIn('node-pi-sdk-contract-tests,node-pi-reasoning-replay-tests', workflow)
        for adapter in ('pi', 'pi-durable'):
            self.assertIn(f'working-directory: adapters/{adapter}', workflow)

    def test_gate_cleans_up_descendant_after_parent_exit(self):
        self._gate_with_inherited_stdout(timed_out=False)

    def test_gate_cleans_up_descendant_after_timeout(self):
        self._gate_with_inherited_stdout(timed_out=True)

    def _gate_with_inherited_stdout(self, *, timed_out):
        """Run main's real execute/pump and real process-tree helpers.

        Only the suite command and unrelated preflights are replaced. The
        descendant confirms startup by opening a listener before the parent
        exits/sleeps, and inherits the gate's stdout pipe for its whole life.
        """
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            ready = root / 'ready.json'
            report = root / 'report.json'
            descendant = root / 'descendant.py'
            descendant.write_text(textwrap.dedent('''\
                import json, os, socket, sys, time
                from pathlib import Path
                with socket.socket() as listener:
                    listener.bind(('127.0.0.1', 0))
                    listener.listen()
                    Path(sys.argv[1]).write_text(json.dumps({
                        'pid': os.getpid(), 'port': listener.getsockname()[1]
                    }), encoding='utf-8')
                    time.sleep(90)
                '''), encoding='utf-8')
            parent = root / 'parent.py'
            parent.write_text(textwrap.dedent('''\
                import subprocess, sys, time
                from pathlib import Path
                child = subprocess.Popen([sys.executable, sys.argv[1], sys.argv[2]])
                deadline = time.monotonic() + 20
                while not Path(sys.argv[2]).exists():
                    if child.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError('descendant failed to start')
                    time.sleep(.01)
                print('descendant confirmed', flush=True)
                print('Ran 1 test in 0.1s', flush=True)
                if sys.argv[3] == 'timeout':
                    time.sleep(90)
                '''), encoding='utf-8')
            processes, results, errors = [], [], []
            progress = threading.Event()

            class LiveOutput(io.StringIO):
                def write(self, text):
                    result = super().write(text)
                    if '[+' in text and 'descendant confirmed' in text:
                        progress.set()
                    return result

            output = LiveOutput()
            real_spawn = CHECK.spawn

            def launch(command, **kwargs):
                self.assertTrue(any('check_unittest.py' in part for part in command), command)
                process = real_spawn([sys.executable, '-u', str(parent), str(descendant),
                                      str(ready), 'timeout' if timed_out else 'exit'], **kwargs)
                processes.append(process)
                # Start the mocked timeout only after the descendant is ready,
                # retaining the parent's existing 20 s startup allowance.
                deadline = time.monotonic() + 20
                while not ready.exists():
                    self.assertIsNone(process.poll(), 'parent exited before descendant readiness')
                    self.assertLess(time.monotonic(), deadline, 'descendant failed to start')
                    time.sleep(.01)
                return process

            def run_gate():
                try:
                    results.append(CHECK.main())
                except BaseException as exc:
                    errors.append(exc)

            # A separate thread lets the test enforce a wall-clock bound and
            # still kill/reap the captured tree in finally if cleanup regresses.
            gate = threading.Thread(target=run_gate, daemon=True)
            # The patched spawn blocks until the descendant is ready. A short
            # synthetic wait still exercises timeout cleanup without a long delay.
            with mock.patch.object(CHECK, 'ROOT', root), \
                    mock.patch.object(CHECK.sys, 'argv', ['check.py', '--report', str(report)]), \
                    mock.patch.object(CHECK.sys, 'stdout', output), \
                    mock.patch.object(CHECK, 'spawn', side_effect=launch), \
                    mock.patch.object(CHECK, '_unittest_timeout_seconds', return_value=3), \
                    mock.patch.object(CHECK, 'PROCESS_CLEANUP_TIMEOUT_SECONDS', 1), \
                    mock.patch.object(CHECK.shutil, 'which', return_value=None), \
                    mock.patch.object(CHECK, 'bash_available', return_value=False):
                started = time.monotonic()
                gate.start()
                try:
                    # Startup has its own 20 s readiness wait; the mocked 10 s
                    # child cap then exercises the real timeout/cleanup path.
                    # Keep generous margins for live progress and cleanup.
                    self.assertTrue(progress.wait(45), 'confirmed descendant progress must stream live')
                    if timed_out:
                        self.assertTrue(gate.is_alive(), 'progress must arrive before the timeout')
                    gate.join(timeout=90)
                    elapsed = time.monotonic() - started
                    self.assertFalse(gate.is_alive(), 'gate blocked on inherited stdout')
                    self.assertLess(elapsed, 120, '10 s child cap plus cleanup/startup margin')
                    self.assertFalse(errors, errors)
                    self.assertEqual(results, [1])  # node is deliberately unavailable
                    self.assertEqual(len(processes), 1)
                    self.assertIsNotNone(processes[0].returncode, 'direct child must be reaped')
                    self.assertTrue(processes[0].stdout.closed, 'reader must reach EOF and close its stream')
                    receipt = json.loads(report.read_text(encoding='utf-8'))
                    entry = next(c for c in receipt['checks'] if c['name'] == 'python-unit-and-contract-tests')
                    self.assertEqual(entry['tests'], {'run': 1, 'failed': 0, 'skipped': 0})
                    self.assertEqual(entry['status'], 'fail' if timed_out else 'pass')
                    if timed_out:
                        # Windows Job Object termination can report process exit
                        # status 0; the gate records timeout in status/details.
                        self.assertIn('timed out after 3 s', entry['details'])
                        self.assertIn('unittest failure details unavailable', entry['details'])
                    else:
                        self.assertEqual(entry['exit_code'], 0)
                        self.assertNotIn('details', entry)
                    # Grandchildren aren't waitpid-able by this process on POSIX (and
                    # may briefly be zombies). A closed listener verifies portably that
                    # the confirmed descendant no longer runs holding its resources.
                    port = json.loads(ready.read_text(encoding='utf-8'))['port']
                    deadline = time.monotonic() + 3
                    while True:
                        with socket.socket() as probe:
                            probe.settimeout(.2)
                            stopped = probe.connect_ex(('127.0.0.1', port)) != 0
                        if stopped or time.monotonic() >= deadline:
                            break
                        time.sleep(.02)
                    self.assertTrue(stopped, 'descendant must not survive gate completion')
                finally:
                    for process in processes:
                        CHECK.terminate_process(process)
                    gate.join(timeout=5)


class PiSdkDepsProbeTests(unittest.TestCase):
    def test_status_of_the_installed_tree(self):
        # scenario, manifest, installed, state, exact details, shown, hidden
        cases = [
            ("ready when pinned versions installed",
             {"left-pad": "1.3.0"}, {"left-pad": "1.3.0"}, "ready", "", (), ()),
            ("absent when nothing installed",
             {"left-pad": "1.3.0"}, {}, "absent", None, ("left-pad@1.3.0",), ()),
            # A tree that holds some of the pinned packages is not absent:
            # the clean install would delete what the operator provisioned.
            ("partial when the tree holds some pinned packages",
             {"left-pad": "1.3.0", "right-pad": "2.0.0"}, {"right-pad": "2.0.0"},
             "partial", None, ("left-pad@1.3.0",), ("right-pad",)),
            ("mismatch when version differs",
             {"left-pad": "1.3.0"}, {"left-pad": "9.9.9"}, "mismatch", None,
             ("9.9.9",), ()),
        ]
        for scenario, manifest, installed, state, details, shown, hidden in cases:
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as td:
                adapter = write_adapter(Path(td), manifest, installed)
                actual_state, actual_details = CHECK.pi_sdk_deps_status(adapter)
                self.assertEqual(actual_state, state)
                if details is not None:
                    self.assertEqual(actual_details, details)
                for needle in shown:
                    self.assertIn(needle, actual_details)
                for needle in hidden:
                    self.assertNotIn(needle, actual_details)

    def test_mismatch_when_manifest_unreadable(self):
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            (base / 'package.json').write_text("not json", encoding='utf-8')
            state, _ = CHECK.pi_sdk_deps_status(base)
            self.assertEqual(state, "mismatch")

    def test_real_adapter_reports_ready_where_provisioned(self):
        # Environment-coupled by nature: where the operator provisioned the
        # pinned SDK the probe must agree; elsewhere it skips instead of
        # failing the gate for provisioning. A version mismatch still fails:
        # wrong versions are a contract violation, not missing provisioning.
        state, details = CHECK.pi_sdk_deps_status(ROOT / 'adapters/pi-durable')
        if state == "absent":
            self.skipTest(f"pinned SDK not provisioned here: {details}")
        self.assertEqual((state, details), ("ready", ""))


class ProjectImportDiagnosticExportTests(unittest.TestCase):
    @staticmethod
    def payload():
        return {'operation': 'managed-import', 'target': 'project.toml',
                'chain': [{'type': 'RuntimeError', 'frames': [
                    {'file': 'canary.py', 'function': 'fail', 'line': 7}]}]}

    def test_accepts_only_allowlisted_fixture_relative_targets(self):
        valid = ('<redacted>', 'PROJECT.md', 'control.json', 'current.json',
                 'locks/control.lock', 'locks/publication.lock', 'locks/workspace.lock',
                 'project.toml', 'spool/editor/.mizu-outbox', 'workspace/app.py',
                 'histories/' + 'a' * 64 + '.json', 'objects/' + 'b' * 64,
                 'snapshots/' + 'c' * 64 + '.json')
        for target in valid:
            with self.subTest(target=target):
                data = self.payload()
                data['target'] = target
                self.assertTrue(CHECK._valid_project_import_diagnostic(data))
        for target in ('/workspace/app.py', 'etc/passwd', 'locks/other.lock',
                       'histories/' + 'g' * 64 + '.json'):
            with self.subTest(target=target):
                data = self.payload()
                data['target'] = target
                self.assertFalse(CHECK._valid_project_import_diagnostic(data))

    def test_rejects_private_malformed_or_out_of_bounds_scratch_without_masking_failure(self):
        invalid = [b'not JSON MESSAGE_CANARY', b'x' * 8193, b'\xff', b'[]']
        for path, value in [
                (('message',), 'MESSAGE_CANARY'),
                (('target',), 'PATH_CANARY/project.toml'),
                (('target',), 'locks/unknown.lock'),
                (('target',), '../project.toml'),
                (('operation',), 'safe_read'),
                (('chain',), []), (('chain',), self.payload()['chain'] * 5),
                (('chain', 0, 'message'), 'MESSAGE_CANARY'),
                (('chain', 0, 'type'), 'PATH_CANARY/Error'),
                (('chain', 0, 'errno'), True), (('chain', 0, 'winerror'), 2**31),
                (('chain', 0, 'frames'), self.payload()['chain'][0]['frames'] * 7),
                (('chain', 0, 'frames', 0, 'file'), 'PATH_CANARY/canary.py'),
                (('chain', 0, 'frames', 0, 'function'), 'bad name'),
                (('chain', 0, 'frames', 0, 'line'), -1),
                (('chain', 0, 'frames', 0, 'locals'), 'MESSAGE_CANARY')]:
            data = self.payload()
            owner = data
            for key in path[:-1]:
                owner = owner[key]
            owner[path[-1]] = value
            invalid.append(json.dumps(data).encode('ascii'))
        with tempfile.TemporaryDirectory() as temporary, \
             mock.patch.object(CHECK, 'ROOT', Path(temporary)), \
             mock.patch.object(sys, 'platform', 'win32'):
            root = Path(temporary)
            for raw in invalid:
                with self.subTest(raw=invalid.index(raw)):
                    env = {'GITHUB_SHA': 'a' * 40}
                    failure = RuntimeError('Synthetic original failure')
                    with self.assertRaises(RuntimeError) as raised:
                        with CHECK.project_import_diagnostic(env, root, 'b' * 64):
                            Path(env[CHECK.PROJECT_IMPORT_DIAGNOSTIC_ENV]).write_bytes(raw)
                            raise failure
                    self.assertIs(raised.exception, failure)
                    self.assertNotIn(CHECK.PROJECT_IMPORT_DIAGNOSTIC_ENV, env)
                    self.assertFalse((root / 'private-validation/project-import-diagnostic.json').exists())

    def test_missing_capture_invalid_identity_and_export_failure_do_not_change_outcome(self):
        with tempfile.TemporaryDirectory() as temporary, \
             mock.patch.object(CHECK, 'ROOT', Path(temporary)), \
             mock.patch.object(sys, 'platform', 'win32'):
            root = Path(temporary)
            output = root / 'private-validation/project-import-diagnostic.json'
            output.parent.mkdir()
            output.write_text('STALE_CANARY')
            env = {'GITHUB_SHA': 'a' * 40}
            with CHECK.project_import_diagnostic(env, root, 'b' * 64):
                pass
            self.assertFalse(output.exists())
            for platform, commit, manifest in [('linux', 'a' * 40, 'b' * 64),
                                               ('win32', '', 'b' * 64),
                                               ('win32', 'PATH_CANARY', 'b' * 64),
                                               ('win32', 'a' * 40, 'bad')]:
                with mock.patch.object(sys, 'platform', platform):
                    env = {'GITHUB_SHA': commit, CHECK.PROJECT_IMPORT_DIAGNOSTIC_ENV: 'ignored'}
                    with CHECK.project_import_diagnostic(env, root, manifest):
                        self.assertNotIn(CHECK.PROJECT_IMPORT_DIAGNOSTIC_ENV, env)
                self.assertFalse(output.exists())
            failure = RuntimeError('Synthetic original failure')
            with self.assertRaises(RuntimeError) as raised:
                with CHECK.project_import_diagnostic({'GITHUB_SHA': 'a' * 40}, root, 'b' * 64):
                    (root / 'project-import-diagnostic.json').write_text(json.dumps(self.payload()))
                    # A directory at the export destination makes exclusive open fail.
                    output.mkdir()
                    raise failure
            self.assertIs(raised.exception, failure)
            self.assertTrue(output.is_dir())

    def test_refuses_artifact_directory_escape(self):
        with tempfile.TemporaryDirectory() as temporary, \
             mock.patch.object(CHECK, 'ROOT', Path(temporary)), \
             mock.patch.object(sys, 'platform', 'win32'):
            root = Path(temporary)
            outside = root / 'outside-canary'
            outside.mkdir()
            try:
                (root / 'private-validation').symlink_to(outside, target_is_directory=True)
            except OSError:
                self.skipTest('Directory symlinks unavailable')
            env = {'GITHUB_SHA': 'a' * 40}
            with CHECK.project_import_diagnostic(env, root, 'b' * 64):
                self.assertNotIn(CHECK.PROJECT_IMPORT_DIAGNOSTIC_ENV, env)
                (root / 'project-import-diagnostic.json').write_text(json.dumps(self.payload()))
            self.assertEqual(list(outside.iterdir()), [])

    def test_workflow_selects_only_exact_diagnostic_file_on_windows(self):
        workflow = (ROOT / '.github/workflows/ci.yml').read_text(encoding='utf-8')
        marker = '      - name: Upload managed-import diagnostic\n'
        parts = workflow.split(marker)
        self.assertEqual(len(parts), 2, 'expected one diagnostic block, in the core job')
        upload = parts[1].split('  platform-compatibility:', 1)[0]
        self.assertEqual([line.strip() for line in upload.splitlines()
                          if line.strip().startswith('if:')],
                         ["if: always() && runner.os == 'Windows'"])
        uses = [line.strip() for line in upload.splitlines()
                if line.strip().startswith('uses: actions/upload-artifact@')]
        self.assertEqual(len(uses), 1)
        self.assertRegex(uses[0], UPLOAD_ARTIFACT_USE)
        self.assertEqual([line.strip() for line in upload.splitlines() if 'path:' in line],
                         ['path: private-validation/project-import-diagnostic.json'])
        # Shards of one cell must not overwrite each other's artifact.
        self.assertIn('name: project-import-diagnostic-${{ matrix.os }}-${{ matrix.python }}'
                      "${{ matrix.shard && format('-shard-{0}', matrix.shard) || '' }}", upload)
        self.assertIn('retention-days: 7', upload)
        self.assertIn('if-no-files-found: ignore', upload)


class UnittestFailureSummaryTests(unittest.TestCase):
    def run_case(self, case):
        """Exercise the real TextTestResult and the parent's sidecar reader."""
        stream = io.StringIO()
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'failures.jsonl'
            with path.open('w', encoding='utf-8') as sidecar:
                result = unittest.TextTestRunner(
                    stream=stream, verbosity=2,
                    resultclass=partial(CHILD.SafeTextTestResult, sidecar=sidecar),
                ).run(unittest.defaultTestLoader.loadTestsFromTestCase(case))
            data = path.read_text(encoding='utf-8')
            summary = CHECK.unittest_failure_summary(path)
        return result, stream.getvalue(), data, summary

    def assert_private(self, output, data, summary, *values):
        for text in (output, data, summary):
            self.assertNotIn(str(ROOT), text)
            for value in values:
                self.assertNotIn(value, text)

    def test_wrapper_trace_diagnostic_survives_real_runner_and_summary(self):
        fixture = WrapperTraceDiagnosticFixture()
        # Stable synthetic ID: the gate's diagnostic allowlist is keyed by it.
        identifier = ('test_install_ci.InstallWrapperCITests.'
                      'test_all_modes_reach_same_bounded_smoke_flow_with_mock_setup_and_cli')
        sentinel = 'SYNTHETIC-CREDENTIAL-DO-NOT-EMIT'
        stage = {'prefix': 'prefix with spaces', 'bin': 'bin with spaces',
                 'config': 'private configuration/config.toml'}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'cli.invoked').touch()

            class MissingTrace(unittest.TestCase):
                def id(self):
                    return identifier

                def test_trace(self):
                    try:
                        fixture.read_wrapper_trace(root, 2, 0)
                    except FileNotFoundError as error:
                        error.add_note(f'arbitrary note {temporary} {sentinel}')
                        raise

            for observed in (stage, {'config': str(root / sentinel)}):
                with self.subTest(normalized=observed == stage):
                    (root / 'setup.invoked.json').write_text(json.dumps(observed))
                    with mock.patch.object(fixture, '_bash_control',
                                            return_value=(True, True)):
                        result, output, data, summary = self.run_case(MissingTrace)
                    self.assertEqual(len(result.errors), 1)
                    self.assertEqual(json.loads(data)['wrapper_trace_diagnostic'], {
                        'mode_index': 2, 'wrapper_returncode': 0,
                        'root_exists': True, 'trace_exists': False,
                        'setup_invoked': True, 'cli_invoked': True,
                        'fixture_paths': {'root': '.', 'trace': 'trace.jsonl',
                            'wrapper': 'scripts/test-install.sh',
                            'setup': 'scripts/fake-setup.py', 'cli': 'scripts/fake-cli.py'},
                        'stage_paths': stage if observed == stage else None, 'errno': 2,
                        'wrapper_stdout_empty': True, 'wrapper_stderr_empty': True,
                        'wrapper_bytes': None, 'wrapper_sha256': None,
                        'wrapper_stderr_bytes': 0,
                        'wrapper_stderr_sha256': 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
                        'bash_control_ok': True, 'bash_control_stderr_empty': True,
                    })
                    self.assertIn(identifier, summary)
                    self.assertIn('[FileNotFoundError]', summary)
                    detail = ('wrapper trace diagnostic: mode=2 rc=0 root=1 trace=0 '
                              'setup=1 cli=1 fixture_paths=.:trace.jsonl:scripts/test-install.sh:'
                              'scripts/fake-setup.py:scripts/fake-cli.py stage_paths=' +
                              ('prefix with spaces|bin with spaces|private configuration/config.toml'
                               if observed == stage else 'null') + ' errno=2' +
                              ' ctl=1 ctl_err=1 out_empty=1 err_empty=1 bytes=null sha=null ' +
                              'err_bytes=0 err_sha=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855')
                    self.assertLessEqual(len(summary), 500)
                    if observed == stage:
                        # Long stage_paths rendering exceeds the 500-char
                        # per-failure bound, so the summary preserves only the
                        # truncated prefix; err_bytes survives truncation.
                        self.assertIn(detail[:200], summary)
                        self.assertIn('err_bytes=0', summary)
                    else:
                        self.assertIn(detail, summary)
                    retained = '\n'.join(CHECK.failure_summary_lines([{
                        'name': 'python-unit-and-contract-tests', 'status': 'fail',
                        'exit_code': 1, 'details': summary,
                    }]))
                    if observed == stage:
                        self.assertIn(detail[:200], retained)
                        self.assertIn('err_bytes=0', retained)
                    else:
                        self.assertIn(detail, retained)
                    self.assert_private(output, data, summary, temporary, sentinel, 'arbitrary note')

    def test_wrapper_trace_diagnostic_is_validated_at_both_boundaries(self):
        identifier = ('test_install_ci.InstallWrapperCITests.'
                      'test_all_modes_reach_same_bounded_smoke_flow_with_mock_setup_and_cli')
        valid = {'mode_index': 0, 'wrapper_returncode': 0,
                 'root_exists': False, 'trace_exists': False,
                 'setup_invoked': False, 'cli_invoked': False,
                 'fixture_paths': {'root': '.', 'trace': 'trace.jsonl',
                     'wrapper': 'scripts/test-install.sh', 'setup': 'scripts/fake-setup.py',
                     'cli': 'scripts/fake-cli.py'}, 'stage_paths': None, 'errno': None,
                 'wrapper_stdout_empty': True, 'wrapper_stderr_empty': True,
                 'wrapper_bytes': 3038, 'wrapper_sha256': '0123456789abcdef' * 4,
                 'wrapper_stderr_bytes': 0,
                 'wrapper_stderr_sha256': 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
                 'bash_control_ok': True, 'bash_control_stderr_empty': True}
        private = '/synthetic-private-host/SYNTHETIC-CREDENTIAL-DO-NOT-EMIT'
        cases = [(identifier, FileNotFoundError, valid, True)]
        for field, values in (
                ('mode_index', (-1, 3, True, '0')),
                ('wrapper_returncode', (-1, 1, 255, 256, False, '0')),
                ('root_exists', (0,)), ('trace_exists', (True, None, 1)),
                ('setup_invoked', (1,)), ('cli_invoked', ('true',)),
                ('fixture_paths', (None, {**valid['fixture_paths'], 'root': private})),
                ('stage_paths', ({'config': private},)),
                ('errno', (True, -1, 0, 2**31, 2.0, private)),
                ('wrapper_stdout_empty', (0, 1, None, 'true')),
                ('wrapper_stderr_empty', (0, 1, None, 'true')),
                ('bash_control_ok', (0, 1, None, 'true')),
                ('bash_control_stderr_empty', (0, 1, None, 'true')),
                ('wrapper_bytes', (-1, 2**31, True, 1.0, '3038')),
                ('wrapper_sha256', (0, True, '', 'abc', '0' * 63, '0' * 65,
                    'X' * 64, 'A' * 64, 'g' * 64, 'z' * 64)),
                ('wrapper_stderr_bytes', (-1, 2**31, True, 1.0, '0')),
                ('wrapper_stderr_sha256', (0, True, '', 'abc', '0' * 63, '0' * 65,
                    'X' * 64, 'A' * 64, 'g' * 64, 'z' * 64)),
                ('extra', (private,))):
            cases.extend((identifier, FileNotFoundError, {**valid, field: value}, False)
                         for value in values)
        cases.extend((identifier, FileNotFoundError, value, False)
                     for value in (None, [], private, {k: v for k, v in valid.items() if k != 'errno'}))
        cases.extend(((identifier + '_other', FileNotFoundError, valid, False),
                      (identifier, OSError, valid, False)))
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'failures.jsonl'
            for test_id, error_type, diagnostic, accepted in cases:
                with self.subTest(test_id=test_id, error_type=error_type, diagnostic=diagnostic):
                    test = mock.Mock(id=lambda: test_id)
                    error = error_type(private)
                    error.add_note('wrapper trace diagnostic: ' + json.dumps(diagnostic))
                    record = CHILD.failure_record('ERROR', test, (error_type, error, None))
                    self.assertEqual('wrapper_trace_diagnostic' in record, accepted)
                    self.assertNotIn(private, json.dumps(record))
                    # Inject the input even when the child rejected it: the
                    # parent cannot rely on the child's validation.
                    record['wrapper_trace_diagnostic'] = diagnostic
                    path.write_text(json.dumps(record))
                    summary = CHECK.unittest_failure_summary(path)
                    self.assertEqual('wrapper trace diagnostic:' in summary, accepted)
                    if accepted and diagnostic['errno'] is None:
                        self.assertIn('errno=null', summary)
                    self.assertNotIn(private, summary)
            for note in ('arbitrary note ' + private,
                         'wrapper trace diagnostic: {malformed ' + private,
                         'wrapper trace diagnostic:' + json.dumps(valid),
                         'wrapper trace diagnostic: ' + 'x' * 2048):
                error = FileNotFoundError(private)
                error.add_note(note)
                record = CHILD.failure_record('ERROR', mock.Mock(id=lambda: identifier),
                                              (FileNotFoundError, error, None))
                self.assertNotIn('wrapper_trace_diagnostic', record)
                self.assertNotIn(private, json.dumps(record))

    def test_failure_summary_keeps_stable_id_repo_location_and_type(self):
        class FailureTest(unittest.TestCase):
            def test_expected_result(self):
                """private_description_value"""
                self.assertEqual('private_fixture_value', 'expected_value')
        result, output, data, summary = self.run_case(FailureTest)
        self.assertEqual(len(result.failures), 1)
        self.assertIn('FAIL ' + FailureTest('test_expected_result').id(), summary)
        self.assertIn('tests/test_check_offline.py:', summary)
        self.assertIn('[AssertionError]', summary)
        self.assert_private(output, data, summary, 'private_fixture_value',
                            'expected_value', 'private_description_value')

    def test_exception_types_without_common_suffix_are_reported(self):
        class ErrorTest(unittest.TestCase):
            def test_exit(self):
                raise SystemExit('exit_value')

            def test_stop(self):
                raise StopIteration('stop_value')
        result, output, data, summary = self.run_case(ErrorTest)
        self.assertEqual(len(result.errors), 2)
        self.assertIn('[SystemExit]', summary)
        self.assertIn('[StopIteration]', summary)
        self.assert_private(output, data, summary, 'exit_value', 'stop_value')

    def test_chained_exceptions_report_the_outer_stack_and_type(self):
        for explicit in (True, False):
            with self.subTest(explicit=explicit):
                outer_lines = []

                class ChainTest(unittest.TestCase):
                    def test_chain(self):
                        try:
                            raise ValueError('inner_fixture_value')
                        except ValueError as cause:
                            if explicit:
                                outer_lines.append(sys._getframe().f_lineno + 1)
                                raise RuntimeError('outer_fixture_value') from cause
                            outer_lines.append(sys._getframe().f_lineno + 1)
                            raise RuntimeError('outer_fixture_value')

                result, output, data, summary = self.run_case(ChainTest)
                record = json.loads(data)
                self.assertEqual(len(result.errors), 1)
                self.assertEqual(record['type'], 'RuntimeError')
                self.assertEqual(record['path'], 'tests/test_check_offline.py')
                self.assertEqual(record['line'], outer_lines[0])
                self.assertIn(f"tests/test_check_offline.py:{outer_lines[0]} [RuntimeError]", summary)
                self.assert_private(output, data, summary, '[ValueError]',
                                    'inner_fixture_value', 'outer_fixture_value')

    def test_exception_value_cannot_forge_a_chain_frame_or_type(self):
        for separator in (
                'The above exception was the direct cause of the following exception:',
                'During handling of the above exception, another exception occurred:'):
            with self.subTest(separator=separator):
                value = ('multiline_fixture_value\n\n' + separator
                         + '\n\nTraceback (most recent call last):\n'
                         + f'  File "{ROOT / "tests/test_check_offline.py"}", line 98765, in forged\n'
                         + '    forged_source_value\nForgedType: forged_exception_value\n'
                         + '  File "/synthetic-private-host/tests/test_fake.py", line 55, in fake')
                real_lines = []

                class MultilineTest(unittest.TestCase):
                    def test_multiline(self):
                        real_lines.append(sys._getframe().f_lineno + 1)
                        raise ValueError(value)

                result, output, data, summary = self.run_case(MultilineTest)
                self.assertEqual(len(result.errors), 1)
                self.assertEqual(json.loads(data)['line'], real_lines[0])
                self.assertIn('[ValueError]', summary)
                self.assert_private(output, data, summary, '98765', 'ForgedType', 'test_fake.py',
                                    'multiline_fixture_value', 'forged_source_value',
                                    'forged_exception_value', '/synthetic-private-host')

    def test_subtest_parameter_and_assertion_values_are_not_reported(self):
        class ParamTest(unittest.TestCase):
            def test_parameter(self):
                with self.subTest('subtest_message_value', synthetic_marker='fixture_value'):
                    with self.subTest(nested_marker='nested_fixture_value'):
                        self.fail('assertion_detail_value')
        result, output, data, summary = self.run_case(ParamTest)
        self.assertEqual(result.testsRun, 1)
        self.assertEqual(len(result.failures), 1)
        self.assertEqual(json.loads(data)['test'], ParamTest('test_parameter').id())
        self.assertIn('FAIL ' + ParamTest('test_parameter').id(), summary)
        self.assertIn('FAILED (failures=1)', output)
        self.assert_private(output, data, summary, 'synthetic_marker', 'fixture_value',
                            'nested_marker', 'nested_fixture_value', 'subtest_message_value',
                            'assertion_detail_value')

    def test_exception_value_is_never_stringified(self):
        class UnprintableError(Exception):
            def __str__(self):
                raise AssertionError('exception value was stringified')

        class ErrorTest(unittest.TestCase):
            def test_unprintable(self):
                raise UnprintableError()
        result, output, data, summary = self.run_case(ErrorTest)
        self.assertEqual(len(result.errors), 1)
        self.assertIn('[UnprintableError]', summary)
        self.assert_private(output, data, summary, 'exception value was stringified')

    def test_only_real_repository_frames_are_recorded(self):
        # An unrelated directory named tests is NOT a repository frame.
        with tempfile.TemporaryDirectory() as temporary:
            external = Path(temporary) / 'tests/test_external.py'
            external.parent.mkdir()
            external.write_text("raise ValueError('external_fixture_value')", encoding='utf-8')
            namespace = {}
            try:
                exec(compile(external.read_text(), str(external), 'exec'), namespace)
            except ValueError:
                # Drop this test's real frame so only the external one remains.
                error_type, value, tb = sys.exc_info()
                record = CHILD.failure_record('ERROR', self, (error_type, value, tb.tb_next))
            self.assertIsNone(record['path'])
            self.assertIsNone(record['line'])
            self.assertNotIn(str(external), json.dumps(record))

    def test_counts_and_skip_expected_failure_unexpected_success_display(self):
        class OutcomesTest(unittest.TestCase):
            def test_error(self):
                raise OSError('error_value')

            def test_failure(self):
                self.fail('failure_value')

            def test_skip(self):
                self.skipTest('/synthetic-private-host/skip_value')

            @unittest.expectedFailure
            def test_expected_failure(self):
                self.fail('expected_failure_value')

            @unittest.expectedFailure
            def test_unexpected_success(self):
                pass
        result, output, data, summary = self.run_case(OutcomesTest)
        self.assertEqual(result.testsRun, 5)
        self.assertEqual(len(result.failures), 1)
        self.assertEqual(len(result.errors), 1)
        self.assertEqual(len(result.skipped), 1)
        self.assertEqual(len(result.expectedFailures), 1)
        self.assertEqual(len(result.unexpectedSuccesses), 1)
        self.assertEqual(len(data.splitlines()), 3)
        self.assertIn('Ran 5 tests', output)
        self.assertIn('FAILED (failures=1, errors=1, skipped=1, expected failures=1, unexpected successes=1)', output)
        for kind, method in (('ERROR', 'test_error'), ('FAIL', 'test_failure'),
                             ('UNEXPECTED SUCCESS', 'test_unexpected_success')):
            self.assertIn(kind + ' ' + OutcomesTest(method).id(), summary)
        self.assert_private(output, data, summary, 'error_value', 'failure_value',
                            'skip_value', '/synthetic-private-host', 'expected_failure_value')

    def test_missing_empty_malformed_and_oversized_sidecars_fail_generically(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'missing.jsonl'
            generic = 'unittest failure details unavailable'
            self.assertEqual(CHECK.unittest_failure_summary(path), generic)
            for content in (b'', b'{malformed', b'\xff', b'{}\n', b'[]\n', b'x' * 1_000_001):
                with self.subTest(content_length=len(content)):
                    path.write_bytes(content)
                    self.assertEqual(CHECK.unittest_failure_summary(path), generic)

    def test_sidecar_rejects_unsafe_metadata_and_bounds_summary(self):
        record = {'kind': 'ERROR', 'test': 'tests.ExampleTests.test_example',
                  'type': 'ValueError', 'path': 'tests/test_check_offline.py', 'line': 10}
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'failures.jsonl'
            for field, value in (('test', '/synthetic-private-host/test'),
                                 ('test', 'test_example (fixture_value)'),
                                 ('type', 'ValueError: fixture_value'),
                                 ('type', None),
                                 ('kind', 'UNEXPECTED SUCCESS'),
                                 ('path', '/synthetic-private-host/tests/test_fake.py'),
                                 ('path', '../tests/test_check_offline.py'),
                                 ('path', 'tests/test_missing_file.py'),
                                 ('line', True)):
                with self.subTest(field=field):
                    path.write_text(json.dumps({**record, field: value}), encoding='utf-8')
                    self.assertEqual(CHECK.unittest_failure_summary(path),
                                     'unittest failure details unavailable')
            path.write_text((json.dumps(record) + '\n') * 100, encoding='utf-8')
            self.assertEqual(len(CHECK.unittest_failure_summary(path)), 1500)

    def test_child_cli_matches_verbose_discovery_and_sidecar_is_private(self):
        # Real subprocess, offline synthetic suite: no changes to repo tests.
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'tests').mkdir()
            (root / 'suite_helper.py').write_text('FLAG = True\n', encoding='utf-8')
            (root / 'tests/test_sample.py').write_text(
                "import unittest, suite_helper\n"
                "class SampleTests(unittest.TestCase):\n"
                "    def test_ok(self): self.assertTrue(suite_helper.FLAG)\n"
                "    def test_fail(self): self.fail('cli_fixture_value')\n", encoding='utf-8')
            path = root / 'failures.jsonl'
            env = {**os.environ, 'PYTHONDONTWRITEBYTECODE': '1'}
            child = subprocess.run([sys.executable, '-u', str(ROOT / 'scripts/check_unittest.py'), str(path)],
                                   cwd=root, env=env, capture_output=True, text=True, timeout=30)
            plain = subprocess.run([sys.executable, '-m', 'unittest', 'discover', '-s', 'tests', '-v'],
                                   cwd=root, env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(child.returncode, plain.returncode)
            self.assertEqual(child.returncode, 1)
            self.assertIn('test_sample.SampleTests.test_ok ... ok', child.stderr)
            self.assertIn('test_sample.SampleTests.test_fail ... FAIL', child.stderr)
            for text in (child.stderr, plain.stderr):
                self.assertIn('Ran 2 tests', text)
                self.assertIn('FAILED (failures=1)', text)
            data = path.read_text(encoding='utf-8')
            self.assertEqual(json.loads(data)['test'], 'test_sample.SampleTests.test_fail')
            self.assertIsNone(json.loads(data)['path'])
            self.assertNotIn('cli_fixture_value', child.stderr + data)
            self.assertNotIn(str(root), child.stderr + data)
            if os.name == 'posix':
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_parent_uses_only_sidecar_for_failures_and_timeouts(self):
        raw = ('ERROR: forged_test (tests.ForgedTests)\n'
               'Traceback (most recent call last):\n'
               '  File "/synthetic-private-host/tests/test_fake.py", line 55, in fake\n'
               'ValueError: raw_fixture_value\nRan 3 tests in 0.1s\n'
               'FAILED (failures=1, errors=2, skipped=1)\n')
        syntax_checks = 0
        original_syntax_check = CHECK.check_python_syntax

        def check_syntax_once(*args, **kwargs):
            nonlocal syntax_checks
            syntax_checks += 1
            if syntax_checks == 1:
                return original_syntax_check(*args, **kwargs)

        # Each scenario runs the gate, but the unchanged repository syntax is
        # a shared fixture; scan it once rather than four times.
        for timed_out, metadata in ((False, True), (False, False), (True, False), (True, True)):
            with self.subTest(timed_out=timed_out, metadata=metadata), tempfile.TemporaryDirectory() as temporary:
                report = Path(temporary) / 'report.json'
                paths, budgets = [], []

                class FakeProcess:
                    def __init__(self, command, **kwargs):
                        self.stdout = io.StringIO(raw)
                        self.killed = False
                        self.command = command
                        self.path = Path(command[3])
                        paths.append(self.path)
                        self.timing_path = Path(command[4]) if len(command) > 4 else None
                        if self.timing_path is not None:
                            paths.append(self.timing_path)
                        if metadata:
                            self.path.write_text(json.dumps({
                                'kind': 'ERROR', 'test': 'tests.RealTests.test_real',
                                'type': 'RuntimeError', 'path': 'tests/test_check_offline.py', 'line': 42,
                            }) + '\n', encoding='utf-8')

                    def wait(self, timeout):
                        budgets.append(timeout)
                        if timed_out and not self.killed:
                            raise subprocess.TimeoutExpired(self.command, timeout)
                        # Job Object cleanup may report zero despite timeout.
                        return 0 if self.killed and timed_out else 1

                    def kill(self):
                        self.killed = True

                output = io.StringIO()
                with mock.patch.object(CHECK.sys, 'argv', ['check.py', '--report', str(report)]), \
                        mock.patch.object(CHECK, 'spawn', FakeProcess), \
                        mock.patch.object(CHECK, 'popen_kwargs', return_value={}), \
                        mock.patch.object(CHECK, 'terminate_process', side_effect=lambda p: p.kill() if timed_out else None) as terminate, \
                        mock.patch.object(CHECK.shutil, 'which', return_value=None), \
                        mock.patch.object(CHECK, 'bash_available', return_value=False), \
                        mock.patch.object(CHECK.sys, 'stdout', output), \
                        mock.patch.object(CHECK, 'check_python_syntax', side_effect=check_syntax_once):
                    self.assertEqual(CHECK.main(), 1)
                receipt = json.loads(report.read_text(encoding='utf-8'))
                entry = next(c for c in receipt['checks'] if c['name'] == 'python-unit-and-contract-tests')
                details = entry['details']
                self.assertEqual(entry['status'], 'fail')
                terminate.assert_called_once()
                self.assertEqual(budgets[-1], CHECK.PROCESS_CLEANUP_TIMEOUT_SECONDS)
                timeout = CHECK._unittest_timeout_seconds()
                self.assertEqual(budgets[0], timeout)
                self.assertEqual(entry['tests'], {'run': 3, 'failed': 3, 'skipped': 1})
                if timed_out:
                    # The child was stopped for time: it reported no exit
                    # code of its own, so the receipt names its outcome
                    # rather than the platform's code for a killed child.
                    self.assertIsNone(entry['exit_code'])
                    self.assertEqual(entry['reason'], 'timeout')
                else:
                    self.assertEqual(entry['exit_code'], 1)
                self.assertFalse(paths[0].parent.exists(), 'private sidecar directory must be cleaned')
                self.assertEqual(len(paths), 1, 'local checks do not collect timing sidecars without opt-in')
                self.assertFalse((Path(temporary) / 'private-validation'
                                  / 'test-timings.json').exists())
                self.assertNotIn('raw_fixture_value', details)
                self.assertNotIn('forged_test', details)
                self.assertNotIn('test_fake.py', details)
                self.assertNotIn('/synthetic-private-host', details)
                if metadata:
                    self.assertIn('ERROR tests.RealTests.test_real', details)
                    self.assertIn('tests/test_check_offline.py:42 [RuntimeError]', details)
                else:
                    self.assertIn('unittest failure details unavailable', details)
                if timed_out:
                    self.assertIn(f'timed out after {timeout} s', details)
                self.assertIn('[+', output.getvalue(), 'live timestamped output is still relayed')
        self.assertEqual(syntax_checks, 4)


class GateRelayBudgetTests(unittest.TestCase):
    """The gate's own stdout stays inside the harness's command cap."""

    def run_gate(self, raw: str, *, failure_after_line=None):
        with tempfile.TemporaryDirectory() as temporary:
            report = Path(temporary) / 'report.json'
            failure = json.dumps({
                'kind': 'FAIL', 'test': 'tests.RealTests.test_real',
                'type': 'RuntimeError', 'path': 'tests/test_check_offline.py', 'line': 42,
            }) + '\n'

            class FakeStream:
                def __init__(self, path):
                    self.path = path
                    self.lines = raw.splitlines(keepends=True)

                def __iter__(self):
                    for index, line in enumerate(self.lines):
                        if failure_after_line == index:
                            self.path.write_text(failure, encoding='utf-8')
                        yield line

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return False

            class FakeProcess:
                def __init__(self, command, **kwargs):
                    self.command = command
                    self.path = Path(command[3])
                    if failure_after_line is None:
                        self.path.write_text(failure, encoding='utf-8')
                    self.stdout = FakeStream(self.path)

                def wait(self, timeout):
                    return 1

                def kill(self):
                    pass

            output = io.StringIO()
            with mock.patch.object(CHECK.sys, 'argv', ['check.py', '--report', str(report)]), \
                    mock.patch.object(CHECK, 'spawn', FakeProcess), \
                    mock.patch.object(CHECK, 'popen_kwargs', return_value={}), \
                    mock.patch.object(CHECK, 'terminate_process', return_value=None), \
                    mock.patch.object(CHECK.shutil, 'which', return_value=None), \
                    mock.patch.object(CHECK, 'bash_available', return_value=False), \
                    mock.patch.object(CHECK.sys, 'stdout', output):
                status = CHECK.main()
            receipt = json.loads(report.read_text(encoding='utf-8'))
            return status, output.getvalue(), receipt

    def test_a_verbose_child_cannot_grow_the_gate_own_output(self):
        # A suite that runs many tests writes one progress line per test.
        # The harness captures a command's stdout and stderr under one
        # documented cap, so a gate that relays every line is killed by its
        # own harness before it can report its outcome.
        from mizu.config import Limits
        raw = ''.join(f'test_suite.test_case_{index:05d} ... ok\n' for index in range(8000))
        raw += 'Ran 8000 tests in 1.0s\nFAILED (failures=1)\n'
        status, stdout, receipt = self.run_gate(raw)
        self.assertEqual(status, 1)
        self.assertLess(len(stdout.encode('utf-8')), Limits().output_bytes,
                        'the gate output must fit the documented per-command cap')
        self.assertLessEqual(len(stdout.encode('utf-8')),
                              CHECK.RELAY_BUDGET_BYTES + CHECK.RELAY_TAIL_BYTES + 30000,
                              'the gate output is bounded by the shared relay budgets')
        entry = next(c for c in receipt['checks'] if c['name'] == 'python-unit-and-contract-tests')
        self.assertEqual(entry['status'], 'fail')
        self.assertEqual(entry['tests'], {'run': 8000, 'failed': 1, 'skipped': 0})
        self.assertIn('[+', stdout, 'live timestamped output is still relayed')
        self.assertIn('relay budget spent', stdout)
        self.assertIn('Ran 8000 tests', stdout,
                      'the child summary stays visible in the step tail')

    def test_first_failure_after_relay_cap_is_reported_while_suite_continues(self):
        failure_index = 7000
        lines = []
        for index in range(8000):
            test = ('tests.RealTests.test_real' if index == failure_index
                    else f'test_suite.test_case_{index:05d}')
            result = 'FAIL' if index == failure_index else 'ok'
            lines.append(f'{test} ... {result}\n')
        raw = ''.join(lines)
        raw += 'Ran 8000 tests in 1.0s\nFAILED (failures=1)\n'
        status, stdout, receipt = self.run_gate(raw, failure_after_line=failure_index)
        self.assertEqual(status, 1)
        self.assertIn('first unittest failure: FAIL tests.RealTests.test_real', stdout)
        self.assertNotIn('tests.RealTests.test_real ... FAIL', stdout,
                         'the suppressed failure line is represented by its safe identity')
        self.assertLess(stdout.index('first unittest failure'), stdout.index('Ran 8000 tests'),
                        'failure identity is emitted before the suite summary')
        entry = next(c for c in receipt['checks'] if c['name'] == 'python-unit-and-contract-tests')
        self.assertEqual(entry['tests'], {'run': 8000, 'failed': 1, 'skipped': 0})

    def test_the_relay_budget_is_shared_and_the_tail_is_bounded(self):
        output = io.StringIO()
        with mock.patch.object(CHECK.sys, 'stdout', output):
            relay = CHECK.OutputRelay(budget=100, tail=20)
            self.assertTrue(relay.live('a' * 50))
            self.assertFalse(relay.live('b' * 60))
            self.assertEqual(relay.tail('c' * 100), 'c' * 20)
            # The tail budget is shared: a second step keeps nothing.
            self.assertEqual(relay.tail('d' * 10), '')
        self.assertEqual(output.getvalue(), 'a' * 50)

    def test_a_capped_failing_step_keeps_its_evidence_in_the_receipt(self):
        # The step that spends the shared relay budget hides the output of
        # the steps that follow it, so a failing step must carry its own
        # evidence in the receipt. Without that copy the reason the gate
        # failed is lost: the live output is capped and the shared tail
        # budget is already spent.
        verbose = ''.join(f'test_suite.test_case_{index:05d} ... ok\n'
                          for index in range(8000))
        verbose += 'Ran 8000 tests in 1.0s\nOK\n'
        failure = 'Error: unexpected token in bridge.test.mjs\n'

        class FakeProcess:
            def __init__(self, command, **kwargs):
                self.command = command
                self.stdout = io.StringIO(failure if command[0] == 'node' else verbose)

            def wait(self, timeout):
                return 1

            def kill(self):
                pass

        with tempfile.TemporaryDirectory() as temporary:
            report = Path(temporary) / 'report.json'
            output = io.StringIO()
            with mock.patch.object(CHECK.sys, 'argv',
                                   ['check.py', '--report', str(report), '--no-provision']), \
                    mock.patch.object(CHECK, 'spawn', FakeProcess), \
                    mock.patch.object(CHECK, 'popen_kwargs', return_value={}), \
                    mock.patch.object(CHECK, 'terminate_process', return_value=None), \
                    mock.patch.object(CHECK.shutil, 'which',
                                      side_effect=lambda name: '/usr/bin/node' if name == 'node' else None), \
                    mock.patch.object(CHECK, 'bash_available', return_value=False), \
                    mock.patch.object(CHECK.sys, 'stdout', output):
                status = CHECK.main()
            receipt = json.loads(report.read_text(encoding='utf-8'))
        self.assertEqual(status, 1)
        entry = next(c for c in receipt['checks']
                     if c['name'] == 'node-transport-and-extension-tests')
        self.assertEqual(entry['status'], 'fail')
        self.assertIn('unexpected token', str(entry.get('details', '')),
                      'a capped failing step keeps its own evidence in the receipt')


    def test_the_printed_receipt_matches_the_receipt_the_gate_wrote(self):
        status, stdout, receipt = self.run_gate('Ran 1 test in 0.0s\nOK\n')
        self.assertEqual(status, 1)
        self.assertIn(json.dumps(receipt, indent=2), stdout,
                      'the printed receipt is the receipt the gate wrote')


class GateReceiptOutputBudgetTests(unittest.TestCase):
    """The complete printed gate output stays under a byte budget."""

    def failing_checks(self, count, *, detail='child output ' + 'x' * 2000):
        return [{'name': f'step-{index}', 'status': 'fail', 'exit_code': 1,
                 'details': detail}
                for index in range(count)]

    def test_many_failing_steps_cannot_grow_the_printed_receipt(self):
        receipt = {'suite': 'offline', 'ok': False,
                   'checks': self.failing_checks(120)}
        text, shortened = CHECK.receipt_text(receipt)
        parsed = json.loads(text)
        self.assertTrue(shortened)
        self.assertLessEqual(len(text.encode('utf-8')),
                             CHECK.RECEIPT_OUTPUT_BUDGET_BYTES)
        self.assertTrue(parsed['truncated'])
        self.assertEqual(parsed['checks_omitted'], 0)
        self.assertEqual(parsed['failed_checks_omitted'], 0)
        self.assertEqual(len(parsed['checks']), 120)
        for index in range(120):
            self.assertIn(f'"step-{index}"', text)

    def test_thousands_of_multibyte_failures_are_byte_bounded_and_counted(self):
        checks = self.failing_checks(3000, detail='日本語の詳細🧪' * 200)
        for index, check in enumerate(checks):
            check['name'] = f'失敗-{index}-日本語'
        receipt = {'suite': 'offline', 'ok': False, 'checks': checks,
                   'counts': {f'step-{index}': index for index in range(3000)}}
        text, shortened = CHECK.receipt_text(receipt)
        printed = json.loads(text)
        self.assertTrue(shortened)
        self.assertLessEqual(len(text.encode('utf-8')),
                             CHECK.RECEIPT_OUTPUT_BUDGET_BYTES)
        self.assertTrue(printed['truncated'])
        self.assertEqual(printed['checks_total'], 3000)
        self.assertEqual(printed['failed_checks_total'], 3000)
        self.assertGreater(printed['checks_omitted'], 0)
        self.assertEqual(printed['checks_omitted'], printed['failed_checks_omitted'])
        self.assertLess(len(printed['checks']), len(checks))
        self.assertEqual(len(checks), 3000, 'printing must not mutate the full receipt')
        self.assertEqual(checks[-1]['details'], '日本語の詳細🧪' * 200)

    def test_failure_summary_bounds_names_details_and_omission_notice_in_bytes(self):
        checks = self.failing_checks(3000, detail='詳細🧪' * 1000)
        lines = CHECK.failure_summary_lines(checks)
        combined = CHECK.FAILURE_SUMMARY_HEADING + '\n' + '\n'.join(lines) + '\n'
        self.assertLessEqual(len(combined.encode('utf-8')),
                             CHECK.SUMMARY_OUTPUT_BUDGET_BYTES)
        self.assertTrue(lines[0].startswith('- '))
        self.assertIn('omitted', lines[0])
        self.assertIn('step-2999', lines[-1])
        self.assertIn('詳細', combined)

    def test_summary_clips_long_multibyte_names_and_details_within_the_budget(self):
        checks = self.failing_checks(1, detail='日本語🧪' * 5000)
        checks[0]['name'] = '失敗名称' * 2000
        lines = CHECK.failure_summary_lines(checks)
        combined = CHECK.FAILURE_SUMMARY_HEADING + '\n' + '\n'.join(lines) + '\n'
        self.assertLessEqual(len(combined.encode('utf-8')),
                             CHECK.SUMMARY_OUTPUT_BUDGET_BYTES)
        self.assertGreaterEqual(lines[-1].count('…'), 2,
                                'both the clipped name and detail are marked')
        self.assertIn('exit=1', combined)

    def test_a_short_receipt_is_printed_whole(self):
        receipt = {'suite': 'offline', 'checks': [{'name': 'a', 'status': 'pass'}]}
        text, shortened = CHECK.receipt_text(receipt)
        self.assertFalse(shortened)
        self.assertEqual(text, json.dumps(receipt, indent=2))

    def test_the_failure_summary_names_every_failing_step_that_fits(self):
        checks = self.failing_checks(120)
        lines = CHECK.failure_summary_lines(checks)
        self.assertEqual(len(lines), 120)
        self.assertIn('step-0', lines[0])
        self.assertIn('step-119', lines[-1])
        # The summary is the view a truncated log keeps, so its remaining
        # text budget is spent on the latest failures first.
        self.assertIn('x' * 100, lines[-1])
        self.assertNotIn('child output', lines[0])
        combined = CHECK.FAILURE_SUMMARY_HEADING + '\n' + '\n'.join(lines) + '\n'
        self.assertLessEqual(len(combined.encode('utf-8')),
                             CHECK.SUMMARY_OUTPUT_BUDGET_BYTES)

    def test_progress_and_final_views_share_a_budget_below_the_harness_cap(self):
        from mizu.config import Limits
        self.assertEqual(CHECK.GATE_STDOUT_BUDGET_BYTES,
                         CHECK.PROGRESS_OUTPUT_BUDGET_BYTES
                         + CHECK.RECEIPT_OUTPUT_BUDGET_BYTES + 1
                         + CHECK.SUMMARY_OUTPUT_BUDGET_BYTES
                         + CHECK.FINAL_NOTICE_BUDGET_BYTES)
        self.assertLess(CHECK.GATE_STDOUT_BUDGET_BYTES, Limits().output_bytes)
        stream = io.StringIO()
        progress = CHECK.BoundedTextOutput(stream)
        for index in range(10000):
            progress.write(f'== synthetic-check-{index} ==\n')
            progress.write(f'[+{index}.0s] child progress from check {index}\n')
        progress.flush()
        output = stream.getvalue()
        if progress.truncated:
            output += 'note: progress output was shortened at the shared byte budget.\n'
        receipt = {'suite': 'offline', 'ok': False,
                   'checks': self.failing_checks(3000, detail='failure🧪' * 500)}
        receipt_view, shortened = CHECK.receipt_text(receipt)
        output += receipt_view + '\n'
        if shortened:
            output += 'note: printed receipt was shortened. Pass --report for the full receipt.\n'
        lines = CHECK.failure_summary_lines(receipt['checks'])
        output += CHECK.FAILURE_SUMMARY_HEADING + '\n' + '\n'.join(lines) + '\n'
        self.assertTrue(progress.truncated)
        self.assertTrue(shortened)
        self.assertLessEqual(len(output.encode('utf-8')),
                             CHECK.GATE_STDOUT_BUDGET_BYTES)
        self.assertLess(len(output.encode('utf-8')), Limits().output_bytes)

    def test_main_writes_full_report_before_bounding_the_printed_receipt(self):
        with tempfile.TemporaryDirectory() as temporary:
            report = Path(temporary) / 'full.json'
            stdout = io.StringIO()
            sources = [ROOT / 'adapters' / 'pi' / f'synthetic-{index}.mjs'
                       for index in range(240)]

            class FakeProcess:
                def __init__(self, command, **kwargs):
                    self.stdout = io.StringIO('synthetic failure\n')
                    self.command = command

                def wait(self, timeout):
                    return 1

                def kill(self):
                    pass

            bounded_output = CHECK.BoundedTextOutput
            with mock.patch.object(CHECK.sys, 'argv', [
                        'check.py', '--report', str(report), '--no-provision',
                        '--allow-not-run', ','.join(CHECK.SDK_GATE_NAMES)]), \
                    mock.patch.object(CHECK.sys, 'stdout', stdout), \
                    mock.patch.object(CHECK, 'BoundedTextOutput',
                                      side_effect=lambda stream: bounded_output(stream, budget=1024)), \
                    mock.patch.object(CHECK, 'spawn', FakeProcess), \
                    mock.patch.object(CHECK, 'popen_kwargs', return_value={}), \
                    mock.patch.object(CHECK, 'terminate_process', return_value=None), \
                    mock.patch.object(CHECK, 'javascript_sources', return_value=sources), \
                    mock.patch.object(CHECK, 'shell_sources', return_value=[]), \
                    mock.patch.object(CHECK, 'node_version', return_value='v0.test'), \
                    mock.patch.object(CHECK, 'pi_sdk_deps_status', return_value=('absent', 'not installed')), \
                    mock.patch.object(CHECK.shutil, 'which',
                                      side_effect=lambda name: '/usr/bin/node' if name == 'node' else None), \
                    mock.patch.object(CHECK, 'bash_available', return_value=False):
                status = CHECK.main()
            full = json.loads(report.read_text(encoding='utf-8'))
            printed = stdout.getvalue()
            self.assertEqual(status, 1)
            # One receipt row per SDK gate, including the namespace gate.
            self.assertEqual(len(full['checks']),
                             240 + 1 + 1 + len(CHECK.SDK_GATE_NAMES) + 1 + 2)
            self.assertTrue(any(entry.get('name') ==
                                'javascript-syntax:adapters/pi/synthetic-239.mjs'
                                for entry in full['checks']))
            self.assertLess(len(printed.encode('utf-8')),
                            CHECK.GATE_STDOUT_BUDGET_BYTES)
            self.assertIn('progress output was shortened', printed)
            self.assertIn('checks_omitted', printed)
            self.assertIn('omits metadata, rows or details', printed)


class UnittestTimingEvidenceTests(unittest.TestCase):
    """Per-test runtime evidence only; never a timeout policy or gate."""

    def test_log_summary_is_bounded_and_names_the_slowest_tests(self):
        tests = [{'test': f'sample.Suite.test_{index:04}', 'duration_seconds': index / 10,
                  'completed': True, 'status': 'passed'} for index in range(40)]
        tests.append({'test': 'sample.Suite.test_unfinished', 'duration_seconds': 2.5,
                      'completed': False, 'status': 'unfinished'})
        phases = [{'name': 'python-unit-and-contract-tests', 'status': 'pass',
                   'tests': {'run': 41}}]
        with tempfile.TemporaryDirectory() as temporary:
            artifact = Path(temporary) / 'test-timings.json'
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                CHECK.write_timings_artifact(artifact, tests=tests, status='pass',
                                             exit_code=0, elapsed_seconds=7.5, phases=phases)
            payload = json.loads(artifact.read_text(encoding='utf-8'))
        self.assertEqual(payload['collection_state'], 'complete')
        lines = stderr.getvalue().splitlines()
        self.assertEqual(len(lines), 1)
        line = lines[0]
        self.assertIn('test timings (complete): 40/41 tests completed; 41/41 tests recorded in 7.500s', line)
        self.assertIn('in 7.500s; p50=1.900s p95=3.700s', line)
        self.assertIn('sample.Suite.test_0039 3.900s', line)
        self.assertIn('sample.Suite.test_0035 3.500s', line)
        self.assertNotIn('sample.Suite.test_0034', line)
        self.assertLessEqual(len(line), CHECK.TIMING_LOG_MAX_CHARS)

    def test_missing_timing_records_are_reported_as_partial(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifact = Path(temporary) / 'test-timings.json'
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                CHECK.write_timings_artifact(
                    artifact,
                    tests=[{'test': 'sample.Suite.test_one',
                            'duration_seconds': 0.5, 'completed': True, 'status': 'passed'}],
                    status='pass', exit_code=0, elapsed_seconds=1.0,
                    phases=[{'name': 'python-unit-and-contract-tests',
                             'status': 'pass',
                             'tests': {'run': 2, 'failed': 0, 'skipped': 0}}])
            payload = json.loads(artifact.read_text(encoding='utf-8'))
        self.assertEqual(payload['collection_state'], 'partial')
        self.assertIn('test timings (partial): 1/2 tests completed; 1/2 tests recorded',
                      stderr.getvalue())

    def test_interrupted_child_without_run_count_is_partial_with_unambiguous_log(self):
        # Bounded synthetic interrupted child: one completed test and one
        # start without a stop, with no `Ran N tests` run-count report.
        # Recorded rows never establish the expected suite size.
        with tempfile.TemporaryDirectory() as temporary:
            sidecar = Path(temporary) / 'timings.jsonl'
            sidecar.write_text(
                json.dumps({'test': 'sample.Suite.test_done', 't': 0.0}) + '\n'
                + json.dumps({'t': 0.5, 'status': 'passed'}) + '\n'
                + json.dumps({'test': 'sample.Suite.test_hung', 't': 0.6}) + '\n',
                encoding='utf-8')
            parsed = CHECK.parse_unittest_timings(sidecar, elapsed_seconds=8.0)
        self.assertEqual(len(parsed), 2)
        by_test = {entry['test']: entry for entry in parsed}
        self.assertEqual(by_test['sample.Suite.test_done']['completed'], True)
        self.assertEqual(by_test['sample.Suite.test_done']['duration_seconds'], 0.5)
        self.assertEqual(by_test['sample.Suite.test_hung']['completed'], False)
        self.assertEqual(by_test['sample.Suite.test_hung']['duration_seconds'], 7.4)
        with tempfile.TemporaryDirectory() as temporary:
            artifact = Path(temporary) / 'test-timings.json'
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                # Default final collection state: no reported run count.
                CHECK.write_timings_artifact(artifact, tests=parsed, status='fail',
                                             exit_code=130, elapsed_seconds=8.0,
                                             phases=[], reason=None, stopped_early=True)
            payload = json.loads(artifact.read_text(encoding='utf-8'))
            self.assertEqual(payload['collection_state'], 'partial')
            self.assertEqual(payload['artifact_status'], 'complete')
            self.assertEqual(payload['unittest_status'], 'fail')
            self.assertEqual(payload['unittest_exit_code'], 130)
            self.assertIsNone(payload['unittest_reason'])
            self.assertEqual(self.detail_tests(artifact, payload), parsed)
            line = stderr.getvalue().splitlines()[0]
        self.assertIn('test timings (partial): ', line)
        self.assertIn('1 test completed; 2 tests recorded; run count unavailable in 8.000s', line)
        self.assertNotIn('1/2 tests completed', line)
        self.assertIn('run count unavailable', line)

    def test_log_summary_marks_a_fail_fast_stop(self):
        tests = [{'test': 'sample.Suite.test_fail', 'duration_seconds': 1.5,
                  'completed': True, 'status': 'passed'}]

        phases = [{'name': 'python-unit-and-contract-tests', 'status': 'fail',
                   'tests': {'run': 1, 'failed': 1}}]

        def line_for(stopped_early):
            with tempfile.TemporaryDirectory() as temporary:
                artifact = Path(temporary) / 'test-timings.json'
                stderr = io.StringIO()
                with redirect_stderr(stderr):
                    CHECK.write_timings_artifact(
                        artifact, tests=tests, status='fail', exit_code=1,
                        elapsed_seconds=2.0, phases=phases, stopped_early=stopped_early)
            return stderr.getvalue().splitlines()[0]

        marked = line_for(True)
        self.assertTrue(marked.startswith(
            'test timings (stopped after failure): 1/1 tests completed; 1/1 tests recorded in 2.000s'))
        self.assertLessEqual(len(marked), CHECK.TIMING_LOG_MAX_CHARS)
        self.assertTrue(line_for(False).startswith(
            'test timings (complete): 1/1 tests completed; 1/1 tests recorded in 2.000s'))

    def test_log_summary_truncates_at_the_character_bound(self):
        tests = [{'test': 'sample.Suite.test_slow_' + 'x' * 470 + str(index),
                  'duration_seconds': 10.0 - index, 'completed': True, 'status': 'passed'} for index in range(6)]
        with tempfile.TemporaryDirectory() as temporary:
            artifact = Path(temporary) / 'test-timings.json'
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                CHECK.write_timings_artifact(artifact, tests=tests, status='pass',
                                             exit_code=0, elapsed_seconds=10.0, phases=[])
        line = stderr.getvalue().strip()
        self.assertLessEqual(len(line), CHECK.TIMING_LOG_MAX_CHARS)
        self.assertTrue(line.endswith('... (truncated)'))

    def test_log_summary_ignores_malformed_payloads(self):
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            CHECK._log_timing_summary({'summary': {'tests_recorded': 'x'}})
            CHECK._log_timing_summary({})
            CHECK._log_timing_summary({'summary': {'tests_recorded': True,
                                                   'tests_completed': 1}})
        self.assertEqual(stderr.getvalue(), '')

    def detail_tests(self, artifact, payload):
        self.assertEqual(payload['schema_version'], 3)
        self.assertEqual(payload['artifact_status'], 'complete')
        self.assertEqual(payload['test_fields'], list(CHECK.TIMING_TEST_FIELDS))
        tests = []
        completed = 0
        for manifest in payload['pages']:
            data = (artifact.parent / manifest['file']).read_bytes()
            self.assertEqual(len(data), manifest['bytes'])
            self.assertLessEqual(len(data), CHECK.TIMING_ARTIFACT_MAX_BYTES)
            self.assertEqual(hashlib.sha256(data).hexdigest(), manifest['sha256'])
            page = json.loads(data)
            self.assertEqual(page['schema_version'], 2)
            self.assertEqual(page['source_sha256'], payload['source_sha256'])
            self.assertEqual(len(page['tests']), manifest['tests_recorded'])
            self.assertEqual(sum(row[2] for row in page['tests']), manifest['tests_completed'])
            completed += manifest['tests_completed']
            tests.extend(dict(zip(payload['test_fields'], row)) for row in page['tests'])
        self.assertEqual(len(tests), payload['summary']['tests_recorded'])
        self.assertEqual(completed, payload['summary']['tests_completed'])
        return tests

    def test_versioned_pages_round_trip_and_detect_missing_or_changed_pages(self):
        tests = [{'test': f'sample.Suite.test_{index:04}_' + 'x' * 150,
                  'duration_seconds': index / 1000, 'completed': index % 7 != 0,
                  'status': 'passed' if index % 7 != 0 else 'unfinished'}
                 for index in range(3620)]
        phases = [{'name': 'python-tests', 'status': 'fail', 'reason': 'timeout',
                   'seconds': 12.345, 'tests': {'run': 3000, 'failed': 2, 'skipped': 1}}]
        with tempfile.TemporaryDirectory() as temporary:
            artifact = Path(temporary) / 'test-timings.json'
            expected_source = CHECK.source_manifest_sha(ROOT)
            # CI environment is not an authority for source or run identity.
            with mock.patch.dict(os.environ, {'GITHUB_SHA': 'f' * 40, 'GITHUB_RUN_ID': 'untrusted'}):
                CHECK.write_timings_artifact(artifact, tests=tests, status='fail', exit_code=None,
                                            reason='timeout', elapsed_seconds=12.345, phases=phases)
            payload = json.loads(artifact.read_bytes())
            self.assertGreater(len(payload['pages']), 1)
            self.assertEqual(self.detail_tests(artifact, payload), tests)
            self.assertEqual(payload['source_sha256'], expected_source)
            self.assertEqual(payload['mizu_version'], CHECK.__version__)
            self.assertEqual(payload['python'], sys.version.split()[0])
            self.assertEqual(payload['os'], sys.platform)
            self.assertEqual(payload['unittest_timeout_seconds'], CHECK._unittest_timeout_seconds())
            self.assertEqual(payload['unittest_elapsed_seconds'], 12.345)
            self.assertIsNone(payload['unittest_exit_code'])
            self.assertEqual(payload['unittest_reason'], 'timeout')
            self.assertEqual(payload['phases_expected'], 1)
            self.assertEqual(payload['phases'][0], {'name': 'python-tests', 'status': 'fail',
                'reason': 'timeout', 'duration_seconds': 12.345, 'tests': phases[0]['tests']})
            for path in [artifact] + list(artifact.with_name(artifact.name + '.d').glob('*.json')):
                data = path.read_bytes()
                self.assertLessEqual(len(data), CHECK.TIMING_ARTIFACT_MAX_BYTES)
                # Even double-escaping inside the adapter envelope fits the reader.
                envelope = json.dumps({'content': data.decode('utf-8')}).encode('utf-8')
                self.assertLess(len(envelope), 524288)
            page = artifact.parent / payload['pages'][0]['file']
            original = page.read_bytes()
            page.unlink()
            with self.assertRaises(FileNotFoundError):
                self.detail_tests(artifact, payload)
            page.write_bytes(original.replace(b'sample', b'tamper', 1))
            with self.assertRaises(AssertionError):
                self.detail_tests(artifact, payload)

    def test_interrupted_summary_rewrite_preserves_early_manifest(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'timings.json'
            tests = [{'test': 'sample.Suite.test_one', 'duration_seconds': 1.0, 'completed': True, 'status': 'passed'}]
            CHECK.write_timings_artifact(path, tests=tests, status='pass', exit_code=0,
                                        elapsed_seconds=1, collection_state='partial')
            early = path.read_bytes()
            write = CHECK._write_bounded_timing_json

            def interrupt_summary(target, data):
                if target == path:
                    raise OSError('fixture summary interruption')
                write(target, data)

            with mock.patch.object(CHECK, '_write_bounded_timing_json', side_effect=interrupt_summary):
                CHECK.write_timings_artifact(path, tests=tests + [
                    {'test': 'sample.Suite.test_two', 'duration_seconds': 2.0, 'completed': False, 'status': 'unfinished'}],
                    status='fail', exit_code=None, reason='timeout', elapsed_seconds=3)
            self.assertEqual(path.read_bytes(), early)
            self.assertEqual(json.loads(early)['collection_state'], 'partial')
            self.assertEqual(self.detail_tests(path, json.loads(early)), tests)

    def test_serialized_unicode_byte_bounds(self):
        # Stable IDs remain ASCII; exercise non-ASCII serialization/metadata
        # without broadening the value-free identifier grammar.
        text = '雪😀' * 20
        encoded = CHECK._timing_json({'os': text})
        self.assertEqual(json.loads(encoded)['os'], text)
        self.assertGreater(len(encoded), len(text.encode('utf-8')))
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'unicode.json'
            raw = json.dumps({'os': text}, ensure_ascii=False).encode('utf-8')
            with mock.patch.object(CHECK, 'TIMING_ARTIFACT_MAX_BYTES', len(raw) - 1):
                with self.assertRaises(OverflowError):
                    CHECK._write_bounded_timing_json(path, raw)
                self.assertFalse(path.exists())
            with mock.patch.object(CHECK, 'TIMING_ARTIFACT_MAX_BYTES', len(encoded)):
                CHECK._write_bounded_timing_json(path, encoded)
                self.assertEqual(path.read_bytes(), encoded)
            with mock.patch.object(CHECK.sys, 'platform', text):
                CHECK.write_timings_artifact(path, tests=[], status='pass', exit_code=0,
                                            elapsed_seconds=0)
            self.assertEqual(json.loads(path.read_bytes())['os'], text)

    def test_overflow_and_io_failure_are_explicit_not_completion(self):
        tests = [{'test': f'sample.Suite.test_{index:04}_' + 'x' * 450,
                  'duration_seconds': 1.25, 'completed': False, 'status': 'unfinished'} for index in range(1000)]
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'timings.json'
            write = CHECK._write_bounded_timing_json

            def failing_page_write(target, data):
                if target != path:
                    raise OSError('fixture')
                write(target, data)

            for error in ('overflow', 'write_error'):
                with self.subTest(error=error):
                    context = (mock.patch.object(CHECK, 'TIMING_ARTIFACT_MAX_PAGES', 1)
                               if error == 'overflow' else
                               mock.patch.object(CHECK, '_write_bounded_timing_json',
                                   side_effect=failing_page_write))
                    with context:
                        CHECK.write_timings_artifact(path, tests=tests, status='fail',
                            exit_code=None, reason='timeout', elapsed_seconds=10)
                    payload = json.loads(path.read_bytes())
                    self.assertEqual(payload['artifact_status'], error)
                    self.assertEqual(payload['summary']['tests_recorded'], 1000)
                    self.assertEqual(payload['summary']['tests_completed'], 0)
                    self.assertLess(sum(p['tests_recorded'] for p in payload['pages']), 1000)
                    self.assertIsNone(payload['unittest_exit_code'])
                    self.assertEqual(payload['unittest_reason'], 'timeout')
            phases = [{'name': 'phase_' + str(i) + 'x' * 480, 'status': 'pass'} for i in range(500)]
            CHECK.write_timings_artifact(path, tests=[], status='pass', exit_code=0,
                                        elapsed_seconds=0, phases=phases)
            payload = json.loads(path.read_bytes())
            self.assertLessEqual(path.stat().st_size, CHECK.TIMING_ARTIFACT_MAX_BYTES)
            self.assertEqual(payload['artifact_status'], 'overflow')
            self.assertEqual(payload['phases_expected'], 500)
            self.assertEqual(len(payload['phases']), 200)
            self.assertEqual(payload['unittest_status'], 'pass')
            self.assertEqual(payload['unittest_exit_code'], 0)
            # Summary byte overflow remains explicit independently of the
            # phase-count cap, and still reports every expected valid phase.
            with mock.patch.object(CHECK, 'TIMING_ARTIFACT_MAX_BYTES', 80 * 1024):
                CHECK.write_timings_artifact(path, tests=[], status='pass', exit_code=0,
                                            elapsed_seconds=0, phases=phases)
            payload = json.loads(path.read_bytes())
            self.assertLessEqual(path.stat().st_size, 80 * 1024)
            self.assertEqual(payload['artifact_status'], 'overflow')
            self.assertEqual(payload['phases_expected'], 500)
            self.assertEqual(payload['phases'], [])

    def run_timing_case(self, case):
        stream = io.StringIO()
        with tempfile.TemporaryDirectory() as temporary:
            failures = Path(temporary) / 'failures.jsonl'
            timings = Path(temporary) / 'timings.jsonl'
            with failures.open('w', encoding='utf-8') as sidecar, \
                    timings.open('w', encoding='utf-8', newline='\n') as timing:
                result = unittest.TextTestRunner(
                    stream=stream, verbosity=2,
                    resultclass=partial(CHILD.SafeTextTestResult, sidecar=sidecar, timing=timing),
                ).run(unittest.defaultTestLoader.loadTestsFromTestCase(case))
            parsed = CHECK.parse_unittest_timings(timings, elapsed_seconds=10.0)
            raw = timings.read_text(encoding='utf-8')
        return result, stream.getvalue(), raw, parsed

    def test_complete_timings_record_durations_and_completion(self):
        class TimingTest(unittest.TestCase):
            def test_fast(self):
                pass

            def test_slow(self):
                time.sleep(0.02)

        result, output, raw, parsed = self.run_timing_case(TimingTest)
        self.assertEqual(result.testsRun, 2)
        self.assertEqual(len(parsed), 2)
        by_test = {entry['test']: entry for entry in parsed}
        for method in ('test_fast', 'test_slow'):
            test_id = TimingTest(method).id()
            self.assertIn(test_id, by_test)
            entry = by_test[test_id]
            self.assertTrue(entry['completed'])
            self.assertIsInstance(entry['duration_seconds'], float)
            self.assertGreaterEqual(entry['duration_seconds'], 0.0)
            self.assertLessEqual(entry['duration_seconds'], 100000.0)
        self.assertLessEqual(by_test[TimingTest('test_fast').id()]['duration_seconds'],
                             by_test[TimingTest('test_slow').id()]['duration_seconds'] + 5.0)
        # Value-free: one stable ID per pair and monotonic start/stop offsets.
        records = [json.loads(line) for line in raw.splitlines()]
        self.assertEqual([set(record) for record in records],
                         [{'test', 't'}, {'t', 'status'},
                          {'test', 't'}, {'t', 'status'}])
        for method in ('test_fast', 'test_slow'):
            self.assertEqual(raw.count(TimingTest(method).id()), 1)
        self.assertNotIn(str(ROOT), raw)

    def test_timing_outcomes_cover_pass_failure_skip_and_expected_failure(self):
        class OutcomeTest(unittest.TestCase):
            def test_pass(self):
                pass

            def test_failure(self):
                self.fail('synthetic failure')

            def test_error(self):
                raise RuntimeError('synthetic error')

            @unittest.skip('not part of this run')
            def test_skip(self):
                pass

            @unittest.expectedFailure
            def test_expected_failure(self):
                self.fail('expected')

            @unittest.expectedFailure
            def test_unexpected_success(self):
                pass

        result, _, _, parsed = self.run_timing_case(OutcomeTest)
        self.assertFalse(result.wasSuccessful())
        statuses = {entry['test'].rsplit('.', 1)[-1]: entry['status'] for entry in parsed}
        self.assertEqual(statuses, {
            'test_error': 'failed',
            'test_expected_failure': 'expected_failure',
            'test_failure': 'failed',
            'test_pass': 'passed',
            'test_skip': 'skipped',
            'test_unexpected_success': 'failed',
        })

    def test_all_failure_identities_survive_a_saturated_full_suite(self):
        # This bounded 5,550-test reproduction exceeds the live relay and the
        # 1,500-character receipt summary. The uploaded detail pages still
        # retain every sanitized ID and per-test failure outcome.
        count = 5550
        expected = [f'tests.BroadRegression.test_{index:05d}' for index in range(count)]
        with tempfile.TemporaryDirectory() as temporary:
            failures = Path(temporary) / 'failures.jsonl'
            timings = Path(temporary) / 'timings.jsonl'
            artifact = Path(temporary) / 'test-timings.json'
            with failures.open('w', encoding='utf-8', newline='\n') as failure_stream, \
                    timings.open('w', encoding='utf-8', newline='\n') as timing_stream:
                for index, test in enumerate(expected):
                    failure_stream.write(json.dumps({
                        'kind': 'FAIL', 'test': test, 'type': 'AssertionError',
                        'path': 'tests/test_check_offline.py', 'line': 42,
                    }) + '\n')
                    start = index / 1000
                    timing_stream.write(json.dumps({'test': test, 't': start}) + '\n')
                    timing_stream.write(json.dumps({'t': start + 0.001, 'status': 'failed'}) + '\n')
            receipt_summary = CHECK.unittest_failure_summary(failures)
            self.assertEqual(len(receipt_summary), 1500)
            self.assertNotIn(expected[-1], receipt_summary)
            parsed = CHECK.parse_unittest_timings(timings, elapsed_seconds=10.0)
            self.assertEqual(len(parsed), count)
            self.assertTrue(all(entry['status'] == 'failed' for entry in parsed))
            with redirect_stderr(io.StringIO()):
                CHECK.write_timings_artifact(
                    artifact, tests=parsed, status='fail', exit_code=1,
                    elapsed_seconds=10.0,
                    phases=[{'name': 'python-unit-and-contract-tests', 'status': 'fail',
                             'tests': {'run': count, 'failed': count, 'skipped': 0}}])
            payload = json.loads(artifact.read_text(encoding='utf-8'))
            details = self.detail_tests(artifact, payload)
        self.assertEqual(payload['collection_state'], 'complete')
        self.assertEqual(payload['summary']['tests_failed'], count)
        self.assertEqual(payload['summary']['failed_tests_omitted'], count - 20)
        self.assertEqual({entry['test'] for entry in details if entry['status'] == 'failed'},
                         set(expected))

    def test_pair_reservation_rejects_start_if_worst_valid_stop_would_not_fit(self):
        class TimingTest(unittest.TestCase):
            def runTest(self):
                pass

        test = TimingTest()
        test_id = CHILD.stable_test_id(test)
        start = {'test': test_id, 't': 10000.001}
        reserved_stop_bound = {'t': CHILD.TIMING_MAX_SECONDS, 'status': 'expected_failure'}
        largest_stop = {'t': 99999.999, 'status': 'expected_failure'}

        def encoded_size(record):
            line = json.dumps(record, separators=(',', ':'), allow_nan=False) + '\n'
            return len(line.encode('utf-8'))

        reserved_byte_limit = encoded_size(start) + encoded_size(reserved_stop_bound)
        self.assertEqual(encoded_size(largest_stop), encoded_size(reserved_stop_bound) + 1)

        def write_pair(byte_limit, path):
            ticks = iter((10000.001, 99999.999))
            with path.open('w', encoding='utf-8', newline='\n') as timing, \
                    mock.patch.object(CHILD, 'TIMING_SIDECAR_MAX_BYTES', byte_limit), \
                    mock.patch.object(CHILD.time, 'monotonic', side_effect=lambda: next(ticks)):
                result = CHILD.SafeTextTestResult(
                    io.StringIO(), False, 0, sidecar=io.StringIO(), timing=timing,
                    timing_origin=0.0)
                result.startTest(test)
                result.stopTest(test)
            self.assertEqual(result.testsRun, 1)

        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'timings.jsonl'
            # One byte below the worst-case pair budget must refuse the start
            # instead of emitting a row that later looks unfinished.
            write_pair(reserved_byte_limit, path)
            self.assertEqual(path.read_bytes(), b'')
            self.assertEqual(CHECK.parse_unittest_timings(path, elapsed_seconds=100000.0), [])

            # One extra byte covers the reserved longest status and maximum
            # offset; the actual passed row is smaller than that reservation.
            write_pair(reserved_byte_limit + 1, path)
            self.assertLess(path.stat().st_size, reserved_byte_limit + 1)
            self.assertEqual(CHECK.parse_unittest_timings(path, elapsed_seconds=100000.0),
                             [{'test': test_id, 'duration_seconds': 89999.998,
                               'completed': True, 'status': 'passed'}])

    def test_partial_unfinished_entry_survives_kill(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'timings.jsonl'
            path.write_text(
                json.dumps({'test': 'tests.TimingTests.test_done', 't': 0.0}) + '\n'
                + json.dumps({'t': 0.02, 'status': 'passed'}) + '\n'
                + json.dumps({'test': 'tests.TimingTests.test_killed', 't': 0.03}) + '\n',
                encoding='utf-8')
            parsed = CHECK.parse_unittest_timings(path, elapsed_seconds=10.0)
        self.assertEqual(len(parsed), 2)
        done = next(e for e in parsed if e['test'] == 'tests.TimingTests.test_done')
        killed = next(e for e in parsed if e['test'] == 'tests.TimingTests.test_killed')
        self.assertEqual((done['completed'], done['duration_seconds']), (True, 0.02))
        self.assertEqual((killed['completed'], killed['duration_seconds']), (False, 9.97))

    def test_timing_parser_bounds_and_sanitizes(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'timings.jsonl'
            # Missing/empty/oversized yield no evidence, never a failure.
            self.assertEqual(CHECK.parse_unittest_timings(Path(temporary) / 'missing.jsonl', elapsed_seconds=10.0), [])
            path.write_bytes(b'')
            self.assertEqual(CHECK.parse_unittest_timings(path, elapsed_seconds=10.0), [])
            path.write_bytes(b'x' * (CHECK.TIMING_SIDECAR_MAX_BYTES + 1))
            self.assertEqual(CHECK.parse_unittest_timings(path, elapsed_seconds=10.0), [])
            path.write_text('\n' * (CHECK.TIMING_SIDECAR_MAX_LINES + 1), encoding='utf-8')
            self.assertEqual(CHECK.parse_unittest_timings(path, elapsed_seconds=10.0), [])
            # Malformed and unsafe lines are skipped; valid ones survive sanitized.
            good_start = json.dumps({'test': 'tests.RealTests.test_ok', 't': 1.0})
            good_stop = json.dumps({'t': 1.5, 'status': 'passed'})
            bad_lines = [
                '{malformed',
                json.dumps({'test': '/synthetic-private-host/test', 't': 0.0}),
                json.dumps({'test': 'tests.RealTests.test_ok (fixture_value)', 't': 0.0}),
                json.dumps({'test': 'tests.RealTests.test_ok', 't': 'raw_fixture_value'}),
                json.dumps({'t': 'fixture_value', 'status': 'passed'}),
                json.dumps({'t': True, 'status': 'passed'}),
                json.dumps({'t': float('inf'), 'status': 'passed'}),
                json.dumps({'test': 'tests.RealTests.test_ok', 't': -1.0,
                            'extra': 'fixture_value'}),
                json.dumps({'t': 200000.0, 'extra': 'fixture_value', 'status': 'passed'}),
                json.dumps({'test': '../tests/test_check_offline.py', 't': 0.0}),
                '[]',
            ]
            path.write_text('\n'.join([good_start] + bad_lines + [good_stop]) + '\n', encoding='utf-8')
            parsed = CHECK.parse_unittest_timings(path, elapsed_seconds=10.0)
            self.assertEqual(len(parsed), 1)
            self.assertEqual(parsed[0], {'test': 'tests.RealTests.test_ok',
                                         'duration_seconds': 0.5, 'completed': True, 'status': 'passed'})
            text = json.dumps(parsed)
            for value in ('fixture_value', 'synthetic-private-host', 'raw_fixture_value', str(ROOT)):
                self.assertNotIn(value, text)
            # Duplicate starts/stops do not duplicate or overwrite evidence.
            path.write_text(
                good_start + '\n' + good_start + '\n' + good_stop + '\n' + good_stop + '\n',
                encoding='utf-8')
            parsed = CHECK.parse_unittest_timings(path, elapsed_seconds=10.0)
            self.assertEqual(parsed, [{'test': 'tests.RealTests.test_ok',
                                       'duration_seconds': 0.5, 'completed': True, 'status': 'passed'}])
            # A stop without a matching start is malformed.
            path.write_text(good_stop + '\n', encoding='utf-8')
            self.assertEqual(CHECK.parse_unittest_timings(path, elapsed_seconds=10.0), [])

    def test_stops_require_bounded_matching_start(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'timings.jsonl'
            test_id = 'tests.RealTests.test_ok'
            start = {'test': test_id, 't': 1.0}
            for moment in (-0.5, 100001.0, float('nan')):
                with self.subTest(moment=moment):
                    stop = {'t': moment, 'status': 'passed'}
                    path.write_text(json.dumps(start) + '\n' + json.dumps(stop) + '\n',
                                    encoding='utf-8')
                    self.assertEqual(CHECK.parse_unittest_timings(path, elapsed_seconds=3.0),
                                     [{'test': test_id, 'completed': False, 'status': 'unfinished',
                                       'duration_seconds': 2.0}])
            valid_stop = {'t': 2.0, 'status': 'passed'}
            path.write_text(json.dumps(start) + '\n' + json.dumps(valid_stop) + '\n',
                            encoding='utf-8')
            self.assertEqual(CHECK.parse_unittest_timings(path, elapsed_seconds=3.0),
                             [{'test': test_id, 'completed': True, 'status': 'passed',
                               'duration_seconds': 1.0}])
            # An impossible child-exit/start delta is omitted, not exported.
            path.write_text(json.dumps(start) + '\n', encoding='utf-8')
            for elapsed in (0.5, 100002.0, float('nan')):
                self.assertEqual(CHECK.parse_unittest_timings(path, elapsed_seconds=elapsed), [])

    def test_sidecar_growth_preserves_a_bounded_parseable_prefix(self):
        for name in ('TIMING_SIDECAR_MAX_BYTES', 'TIMING_SIDECAR_MAX_LINES',
                     'TIMING_SIDECAR_MAX_TESTS', 'TIMING_MAX_SECONDS'):
            self.assertEqual(getattr(CHECK, name), getattr(CHILD, name))

        class GrowthTest(unittest.TestCase):
            def __init__(self, index):
                super().__init__()
                self.index = index

            def id(self):
                return f'tests.GrowthTests.test_{self.index}_' + 'x' * 470

            def runTest(self):
                pass

        # Exercise the byte bound at a compact test-only limit, then the
        # independent line/test caps without growing a large fixture.
        for limits in ({'TIMING_SIDECAR_MAX_BYTES': 1_000_000},
                       {'TIMING_SIDECAR_MAX_LINES': 5},
                       {'TIMING_SIDECAR_MAX_TESTS': 2}):
            with self.subTest(limits=limits), tempfile.TemporaryDirectory() as temporary:
                path = Path(temporary) / 'timings.jsonl'
                suite = unittest.TestSuite(GrowthTest(i) for i in range(2000))
                with path.open('w', encoding='utf-8', newline='\n') as timing, \
                        (mock.patch.multiple(CHILD, **limits) if limits else nullcontext()):
                    result = unittest.TextTestRunner(
                        stream=io.StringIO(), resultclass=partial(
                            CHILD.SafeTextTestResult, sidecar=io.StringIO(), timing=timing),
                    ).run(suite)
                self.assertTrue(result.wasSuccessful())
                self.assertEqual(result.testsRun, 2000)
                self.assertLessEqual(path.stat().st_size, CHECK.TIMING_SIDECAR_MAX_BYTES)
                lines = path.read_text(encoding='utf-8').splitlines()
                self.assertLessEqual(len(lines), limits.get('TIMING_SIDECAR_MAX_LINES',
                                                            CHECK.TIMING_SIDECAR_MAX_LINES))
                parsed = CHECK.parse_unittest_timings(path, elapsed_seconds=10.0)
                self.assertGreater(len(parsed), 0)
                self.assertLess(len(parsed), 2000)
                self.assertEqual(len(lines), 2 * len(parsed))
                self.assertTrue(all(entry['completed'] for entry in parsed))
                if limits.get('TIMING_SIDECAR_MAX_LINES') == 5 or limits.get('TIMING_SIDECAR_MAX_TESTS') == 2:
                    self.assertEqual(len(parsed), 2)

    def test_timing_io_failures_do_not_change_test_outcome(self):
        class PassingTest(unittest.TestCase):
            def runTest(self):
                pass

        timing = mock.Mock()
        timing.write.side_effect = OSError('synthetic timing write failure')
        result = unittest.TextTestRunner(
            stream=io.StringIO(), resultclass=partial(
                CHILD.SafeTextTestResult, sidecar=io.StringIO(), timing=timing),
        ).run(unittest.TestSuite([PassingTest()]))
        self.assertTrue(result.wasSuccessful())
        with tempfile.TemporaryDirectory() as temporary:
            blocked = Path(temporary) / 'not_a_directory'
            blocked.write_text('fixture', encoding='utf-8')
            CHECK.write_timings_artifact(blocked / 'timings.json', tests=[],
                                        status='pass', exit_code=0, elapsed_seconds=1.0)

    def test_local_acceptance_does_not_emit_artifact_without_opt_in(self):
        for options in ([], ['--report']):
            with self.subTest(options=options), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                argv = ['check.py'] + (options + [str(root / 'report.json')] if options else [])
                process = mock.Mock(stdout=io.StringIO('Ran 0 tests\nOK\n'))
                process.wait.return_value = 0
                with mock.patch.object(CHECK, 'ROOT', root), \
                        mock.patch.object(CHECK.sys, 'argv', argv), \
                        mock.patch.object(CHECK, 'spawn', return_value=process), \
                        mock.patch.object(CHECK, 'terminate_process'), \
                        mock.patch.object(CHECK.shutil, 'which', return_value=None), \
                        mock.patch.object(CHECK, 'bash_available', return_value=False), \
                        mock.patch.object(CHECK.sys, 'stdout', io.StringIO()), \
                        mock.patch.object(CHECK, 'write_timings_artifact') as writer:
                    self.assertEqual(CHECK.main(), 1)  # unprovisioned tools
                writer.assert_not_called()
                self.assertFalse((root / 'private-validation').exists())
                self.assertEqual(sorted(p.name for p in root.iterdir()),
                                 ['report.json'] if options else [])

    def test_real_child_termination_uses_shared_monotonic_origin(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'tests').mkdir()
            (root / 'tests' / 'test_hung.py').write_text(
                'import time, unittest\n'
                'class HungTest(unittest.TestCase):\n'
                '    def test_hung(self): time.sleep(60)\n', encoding='utf-8')
            failures, timings = root / 'failures.jsonl', root / 'timings.jsonl'
            # Deliberately predate the launch to catch a child-local origin.
            origin = time.monotonic() - 10.0
            child = subprocess.Popen(
                [sys.executable, '-u', str(ROOT / 'scripts/check_unittest.py'),
                 str(failures), str(timings), str(origin)], cwd=root,
                env={**os.environ, 'PYTHONDONTWRITEBYTECODE': '1'},
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                deadline = time.monotonic() + 15
                while time.monotonic() < deadline:
                    if timings.exists() and timings.read_bytes().endswith(b'\n'):
                        break
                    time.sleep(0.01)
                else:
                    self.fail('child did not flush its test start')
                start = json.loads(timings.read_text(encoding='utf-8'))['t']
                self.assertGreaterEqual(start, 10.0)
                time.sleep(0.05)
                ended_at = time.monotonic()
            finally:
                child.kill()
                child.wait(timeout=10)
            parsed = CHECK.parse_unittest_timings(timings, elapsed_seconds=ended_at - origin)
            self.assertEqual(parsed, [{'test': 'test_hung.HungTest.test_hung',
                                      'completed': False, 'status': 'unfinished',
                                      'duration_seconds': round(ended_at - origin - start, 3)}])
            self.assertGreaterEqual(parsed[0]['duration_seconds'], 0.04)
            self.assertLess(parsed[0]['duration_seconds'], ended_at - origin - 9.0)

    def test_timings_never_govern_failures(self):
        with tempfile.TemporaryDirectory() as temporary:
            failures = Path(temporary) / 'failures.jsonl'
            timings = Path(temporary) / 'timings.jsonl'
            failures.write_text(json.dumps({
                'kind': 'FAIL', 'test': 'tests.RealTests.test_real',
                'type': 'AssertionError', 'path': 'tests/test_check_offline.py', 'line': 10,
            }) + '\n', encoding='utf-8')
            timings.write_bytes(b'{malformed\n')
            # Failure evidence still decides; broken timings yield empty evidence.
            self.assertIn('FAIL tests.RealTests.test_real',
                          CHECK.unittest_failure_summary(failures))
            self.assertEqual(CHECK.parse_unittest_timings(timings, elapsed_seconds=10.0), [])
            # Artifact writing is best-effort and holds no diagnostics.
            artifact = Path(temporary) / 'test-timings.json'
            CHECK.write_timings_artifact(artifact, tests=[], status='fail', exit_code=1,
                                          elapsed_seconds=2.5, phases=[])
            payload = json.loads(artifact.read_text(encoding='utf-8'))
            self.assertEqual(payload['suite'], 'test-timings')
            self.assertEqual(self.detail_tests(artifact, payload), [])
            self.assertEqual(payload['unittest_elapsed_seconds'], 2.5)
            self.assertNotIn('details', json.dumps(payload))
            self.assertNotIn('diagnostic', json.dumps(payload).lower())

    def test_timing_artifact_has_bounded_hotspot_summary(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifact = Path(temporary) / 'test-timings.json'
            tests = [
                {'test': 'sample.Suite.test_fast', 'duration_seconds': 1.0, 'completed': True, 'status': 'passed'},
                {'test': 'sample.Suite.test_medium', 'duration_seconds': 2.0, 'completed': True, 'status': 'passed'},
                {'test': 'sample.Suite.test_slow', 'duration_seconds': 4.0, 'completed': True, 'status': 'passed'},
                {'test': 'sample.Suite.test_unfinished', 'duration_seconds': 9.5, 'completed': False, 'status': 'unfinished'},
            ]
            CHECK.write_timings_artifact(artifact, tests=tests, status='fail', exit_code=1,
                                          elapsed_seconds=10.0)
            payload = json.loads(artifact.read_text(encoding='utf-8'))
            summary = payload['summary']
            self.assertEqual(summary['tests_recorded'], 4)
            self.assertEqual(summary['tests_completed'], 3)
            self.assertEqual(summary['completed_duration_seconds'], 7.0)
            self.assertEqual(summary['completed_duration_percentiles_seconds'],
                             {'p50': 2.0, 'p90': 4.0, 'p95': 4.0, 'p99': 4.0})
            self.assertEqual([item['test'] for item in summary['slowest_tests']],
                             ['sample.Suite.test_unfinished', 'sample.Suite.test_slow',
                              'sample.Suite.test_medium', 'sample.Suite.test_fast'])
            self.assertFalse(summary['slowest_tests'][0]['completed'])
            self.assertEqual(self.detail_tests(artifact, payload), tests)

            many_artifact = Path(temporary) / 'many-timings.json'
            many_tests = [
                {'test': f'sample.Suite.test_{index:02}',
                 'duration_seconds': float(index), 'completed': True, 'status': 'passed'}
                for index in range(25)
            ]
            CHECK.write_timings_artifact(many_artifact, tests=many_tests, status='pass',
                                          exit_code=0, elapsed_seconds=300.0)
            many_summary = json.loads(many_artifact.read_text(encoding='utf-8'))['summary']
            self.assertEqual(len(many_summary['slowest_tests']), 20)
            self.assertEqual(many_summary['slowest_tests'][0]['test'],
                             'sample.Suite.test_24')

    def test_timing_summary_names_unfinished_tests_bounded_and_sanitized(self):
        # The summary must name the test a kill cut off, so a timeout
        # review reads the summary instead of scanning the per-test array.
        summary = CHECK._timing_artifact_summary([
            {'test': 'sample.Suite.test_fast', 'duration_seconds': 1.0, 'completed': True, 'status': 'passed'},
            {'test': 'sample.Suite.test_hung', 'duration_seconds': 9.5, 'completed': False, 'status': 'unfinished'},
            {'test': 'sample.Suite.test_slow', 'duration_seconds': 4.0, 'completed': True, 'status': 'passed'},
        ])
        self.assertEqual(summary['unfinished_tests'], ['sample.Suite.test_hung'])
        self.assertEqual(summary['tests_recorded'], 3)
        self.assertEqual(summary['tests_completed'], 2)
        self.assertEqual(summary['tests_failed'], 0)
        self.assertEqual(summary['failed_tests'], [])
        self.assertEqual(list(summary), ['tests_recorded', 'tests_completed',
                                         'tests_failed', 'failed_tests', 'failed_tests_omitted',
                                         'completed_duration_seconds',
                                         'completed_duration_percentiles_seconds',
                                         'slowest_tests', 'unfinished_tests'])
        # No unfinished tests: empty, never missing.
        clean = CHECK._timing_artifact_summary([
            {'test': 'sample.Suite.test_ok', 'duration_seconds': 0.5, 'completed': True, 'status': 'passed'},
        ])
        self.assertEqual(clean['unfinished_tests'], [])
        # Unsafe IDs never reach the summary; only sanitized IDs are named.
        dirty = CHECK._timing_artifact_summary([
            {'test': '/private-host/evil', 'duration_seconds': 9.0, 'completed': False, 'status': 'unfinished'},
            {'test': 'sample.Suite.test_hung', 'duration_seconds': 8.0, 'completed': False, 'status': 'unfinished'},
        ])
        self.assertEqual(dirty['unfinished_tests'], ['sample.Suite.test_hung'])
        self.assertNotIn('/private-host/evil', json.dumps(dirty))
        # Bounded: slowest unfinished first, capped like the hotspot list.
        many = CHECK._timing_artifact_summary([
            {'test': f'sample.Suite.test_{index:02}',
             'duration_seconds': float(index), 'completed': False, 'status': 'unfinished'}
            for index in range(25)
        ])
        self.assertEqual(len(many['unfinished_tests']), 20)
        self.assertEqual(many['unfinished_tests'][0], 'sample.Suite.test_24')
        self.assertEqual(many['unfinished_tests'],
                         sorted(many['unfinished_tests'],
                                key=lambda name: (-float(name.rsplit('_', 1)[1]), name)))

    def test_killed_child_summary_names_interrupted_test(self):
        # A killed child leaves a start without a stop; the written
        # artifact's summary must name that unfinished test without
        # scanning the full per-test array, carrying IDs only.
        with tempfile.TemporaryDirectory() as temporary:
            sidecar = Path(temporary) / 'timings.jsonl'
            artifact = Path(temporary) / 'test-timings.json'
            sidecar.write_text(
                json.dumps({'test': 'tests.RealTests.test_done', 't': 0.0})
                + '\n'
                + json.dumps({'t': 0.5, 'status': 'passed'}) + '\n'
                + json.dumps({'test': 'tests.RealTests.test_hung', 't': 0.6}) + '\n',
                encoding='utf-8')
            parsed = CHECK.parse_unittest_timings(sidecar, elapsed_seconds=8.0)
            CHECK.write_timings_artifact(artifact, tests=parsed, status='fail', exit_code=1,
                                         elapsed_seconds=8.0)
            payload = json.loads(artifact.read_text(encoding='utf-8'))
            self.assertEqual(payload['summary']['unfinished_tests'],
                             ['tests.RealTests.test_hung'])
            by_test = {entry['test']: entry for entry in self.detail_tests(artifact, payload)}
            self.assertFalse(by_test['tests.RealTests.test_hung']['completed'])
            blob = json.dumps(payload['summary'])
            self.assertIn('tests.RealTests.test_hung', blob)
            self.assertNotIn('details', blob)
            self.assertNotIn('output tail', blob)

    def test_child_cli_writes_both_sidecars_privately(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'tests').mkdir()
            (root / 'suite_helper.py').write_text('FLAG = True\n', encoding='utf-8')
            (root / 'tests/test_sample.py').write_text(
                "import unittest, suite_helper\n"
                "class SampleTests(unittest.TestCase):\n"
                "    def test_ok(self): self.assertTrue(suite_helper.FLAG)\n"
                "    def test_slow(self):\n"
                "        import time; time.sleep(0.01)\n",
                encoding='utf-8')
            failures = root / 'failures.jsonl'
            timings = root / 'timings.jsonl'
            env = {**os.environ, 'PYTHONDONTWRITEBYTECODE': '1'}
            child = subprocess.run([sys.executable, '-u', str(ROOT / 'scripts/check_unittest.py'),
                                    str(failures), str(timings)],
                                   cwd=root, env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(child.returncode, 0)
            self.assertEqual(failures.read_text(encoding='utf-8'), '')
            parsed = CHECK.parse_unittest_timings(timings, elapsed_seconds=10.0)
            self.assertEqual(len(parsed), 2)
            self.assertTrue(all(entry['completed'] for entry in parsed))
            self.assertTrue(all(entry['duration_seconds'] is not None for entry in parsed))
            ids = {entry['test'] for entry in parsed}
            self.assertEqual(ids, {'test_sample.SampleTests.test_ok',
                                   'test_sample.SampleTests.test_slow'})
            self.assertNotIn(b'\r\n', timings.read_bytes())
            combined = failures.read_text(encoding='utf-8') + timings.read_text(encoding='utf-8')
            self.assertNotIn(str(root), child.stderr + combined)
            if os.name == 'posix':
                self.assertEqual(failures.stat().st_mode & 0o777, 0o600)
                self.assertEqual(timings.stat().st_mode & 0o777, 0o600)

    def test_workflow_uploads_only_dedicated_timings(self):
        workflow = (ROOT / '.github' / 'workflows' / 'ci.yml').read_text(encoding='utf-8')
        # Every artifact action remains immutably pinned without freezing a release.
        upload_uses = [line.strip() for line in workflow.splitlines()
                       if line.strip().startswith('uses: actions/upload-artifact@')]
        self.assertTrue(upload_uses)
        for use in upload_uses:
            with self.subTest(use=use):
                self.assertRegex(use, UPLOAD_ARTIFACT_USE)
        self.assertIn('name: Upload per-test timings', workflow)
        self.assertIn('--test-timings private-validation/test-timings.json', workflow)
        # One matrix definition runs in each validated core cell; the durable
        # contract has its own command. Matrix membership is asserted below.
        self.assertEqual(workflow.count('--test-timings private-validation/test-timings.json'), 2)
        # One artifact per cell, each named for its own cell.
        self.assertIn('name: test-timings-${{ matrix.os }}-${{ matrix.python }}', workflow)
        self.assertIn('name: test-timings-durable', workflow)
        upload = workflow.split('name: Upload per-test timings', 1)[1].split('      - name:', 1)[0]
        self.assertEqual([line.strip() for line in upload.splitlines() if line.strip().startswith('path:')],
                         ['path: |'])
        self.assertIn('private-validation/test-timings.json.d/*.json', upload)
        self.assertIn('retention-days: 7', workflow)
        self.assertIn('if-no-files-found: warn', workflow)
        self.assertIn('if: always()', workflow)
        # Do not upload offline reports, which may contain diagnostics.
        self.assertNotIn('path: private-validation/offline.json', workflow)
        self.assertNotIn('path: private-validation/durable.json', workflow)

    def test_offline_steps_run_exactly_once_per_matrix_cell(self):
        workflow = (ROOT / '.github' / 'workflows' / 'ci.yml').read_text(encoding='utf-8')
        gate = workflow.split('name: Offline core and transport contracts', 1)[1].split(
            '      - name: Upload per-test timings', 1)[0]

        def condition(section):
            for line in section.splitlines():
                stripped = line.strip()
                if stripped.startswith('if: '):
                    return stripped[len('if: '):].strip()
            return None

        # One gate step for every cell, so no cell runs the gate twice.
        # Two runs on one cell would exceed that cell's job budget and
        # lose the timing evidence it exists for.
        self.assertIsNone(condition(gate))
        # One matrix-step declaration runs once in every cell, including both
        # stable-ID Windows shards.
        self.assertEqual(workflow.count('name: Offline core and transport contracts'), 1)
        self.assertIn('--test-timings private-validation/test-timings.json', gate)

    def test_timings_artifact_survives_timeout_with_only_evidence(self):
        raw = ('test_sample.SampleTests.test_slow ... ok\nRan 2 tests in 0.1s\nOK\n')
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            report = root / 'report.json'
            artifact = root / 'private-validation' / 'test-timings.json'

            class FakeProcess:
                def __init__(self, command, **kwargs):
                    self.stdout = io.StringIO(raw)
                    self.command = command
                    self.calls = 0
                    self.failure_path = Path(command[3])
                    self.timing_path = Path(command[4])
                    self.timing_path.write_text(
                        json.dumps({'test': 'tests.RealTests.test_done', 't': 0.0})
                        + '\n'
                        + json.dumps({'t': 0.5, 'status': 'passed'}) + '\n'
                        + json.dumps({'test': 'tests.RealTests.test_hung', 't': 0.6}) + '\n',
                        encoding='utf-8')

                def wait(self, timeout):
                    self.calls += 1
                    if self.calls == 1:
                        # End snapshot is 8 s after the shared origin; cleanup
                        # must not be included in the hung-test duration.
                        clock.return_value = float(self.command[5]) + 8.0
                        raise subprocess.TimeoutExpired(self.command, timeout)
                    return 0

                def kill(self):
                    clock.return_value += 30.0

            output = io.StringIO()
            with mock.patch.object(CHECK, 'ROOT', root), \
                    mock.patch.object(CHECK.sys, 'argv', ['check.py', '--report', str(report),
                                                          '--test-timings', str(artifact)]), \
                    mock.patch.object(CHECK, 'spawn', FakeProcess), \
                    mock.patch.object(CHECK.time, 'monotonic', return_value=1234.0) as clock, \
                    mock.patch.object(CHECK, 'popen_kwargs', return_value={}), \
                    mock.patch.object(CHECK, 'terminate_process', side_effect=lambda p: p.kill()), \
                    mock.patch.object(CHECK.shutil, 'which', return_value=None), \
                    mock.patch.object(CHECK, 'bash_available', return_value=False), \
                    mock.patch.object(CHECK.sys, 'stdout', output):
                self.assertEqual(CHECK.main(), 1)
            payload = json.loads(artifact.read_text(encoding='utf-8'))
            self.assertEqual(payload['suite'], 'test-timings')
            self.assertEqual(payload['unittest_status'], 'fail')
            self.assertEqual(payload['unittest_elapsed_seconds'], 8.0)
            self.assertIsNone(payload['unittest_exit_code'])
            self.assertEqual(payload['unittest_reason'], 'timeout')
            self.assertEqual(payload['collection_state'], 'complete')
            self.assertEqual(payload['source_sha256'], json.loads(report.read_text())['source_sha256'])
            self.assertIn('timed out after', json.loads(report.read_text(encoding='utf-8'))['checks'][1]['details'])
            by_test = {entry['test']: entry for entry in self.detail_tests(artifact, payload)}
            self.assertEqual(by_test['tests.RealTests.test_done'],
                             {'test': 'tests.RealTests.test_done',
                              'duration_seconds': 0.5, 'completed': True, 'status': 'passed'})
            self.assertEqual(by_test['tests.RealTests.test_hung'],
                             {'test': 'tests.RealTests.test_hung',
                              'duration_seconds': 7.4, 'completed': False, 'status': 'unfinished'})
            # Only sanitized IDs, durations, completion, a bounded summary,
            # bounded phases, and minimal metadata; artifact is written after
            # all checks so phases are complete despite the unittest timeout.
            self.assertEqual(set(payload), {'suite', 'mizu_version', 'python', 'os',
                                            'unittest_timeout_seconds', 'unittest_elapsed_seconds',
                                            'unittest_status',
                                            'unittest_exit_code', 'summary', 'phases',
                                            'schema_version', 'source_sha256', 'unittest_reason',
                                            'collection_state', 'test_fields', 'artifact_status',
                                            'pages', 'phases_expected'})
            for entry in self.detail_tests(artifact, payload):
                self.assertEqual(set(entry), {'test', 'duration_seconds', 'completed', 'status'})
            by_phase = {phase['name']: phase for phase in payload['phases']}
            # The timed-out unittest phase is present with fail status; later
            # phases (syntax, manifest) are also recorded because the write
            # happens after checks finish.
            self.assertIn('python-unit-and-contract-tests', by_phase)
            self.assertEqual(by_phase['python-unit-and-contract-tests']['status'], 'fail')
            self.assertEqual(by_phase['python-unit-and-contract-tests']['reason'], 'timeout')
            self.assertIn('python-syntax', by_phase)
            self.assertIn('source-manifest-stable', by_phase)
            for phase in payload['phases']:
                self.assertEqual(set(phase) - {'duration_seconds', 'tests', 'reason'}, {'name', 'status'})
                self.assertNotIn('details', phase)
                self.assertNotIn('exit_code', phase)
            blob = json.dumps(payload)
            self.assertNotIn('timed out after', blob)
            self.assertNotIn('output tail', blob)
            self.assertNotIn('details', blob)

    def test_early_timings_artifact_survives_later_interruption(self):
        # A later hang/job timeout must not lose per-test evidence: the
        # artifact is written immediately after unittest parsing with partial
        # phases, then rewritten with complete phases. Simulate an
        # interruption after unittest returns and assert the early sanitized
        # artifact remains with only partial phase summaries.
        raw = 'Ran 1 test in 0.1s\nOK\n'
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifact = root / 'private-validation' / 'test-timings.json'

            class FakeProcess:
                def __init__(self, command, **kwargs):
                    self.stdout = io.StringIO(raw)
                    if len(command) > 4:
                        Path(command[4]).write_text(
                            json.dumps({'test': 'tests.RealTests.test_done', 't': 0.0}) + '\n'
                            + json.dumps({'t': 0.5, 'status': 'passed'}) + '\n',
                            encoding='utf-8')

                def wait(self, timeout=None):
                    return 0

            def _boom(name):
                raise RuntimeError('simulated later interruption')

            output = io.StringIO()
            with mock.patch.object(CHECK, 'ROOT', root), \
                    mock.patch.object(CHECK.sys, 'argv',
                                      ['check.py', '--test-timings', str(artifact)]), \
                    mock.patch.object(CHECK, 'node_version', return_value=None), \
                    mock.patch.object(CHECK, 'spawn', FakeProcess), \
                    mock.patch.object(CHECK, 'popen_kwargs', return_value={}), \
                    mock.patch.object(CHECK, 'terminate_process',
                                      side_effect=lambda process: None), \
                    mock.patch.object(CHECK.shutil, 'which', side_effect=_boom), \
                    mock.patch.object(CHECK.sys, 'stdout', output):
                with self.assertRaises(RuntimeError):
                    CHECK.main()
            payload = json.loads(artifact.read_text(encoding='utf-8'))
            self.assertEqual(payload['suite'], 'test-timings')
            self.assertEqual(payload['unittest_status'], 'pass')
            self.assertEqual(payload['unittest_exit_code'], 0)
            self.assertEqual(payload['collection_state'], 'partial')
            by_test = {entry['test']: entry for entry in self.detail_tests(artifact, payload)}
            self.assertEqual(by_test['tests.RealTests.test_done'],
                             {'test': 'tests.RealTests.test_done',
                              'duration_seconds': 0.5, 'completed': True, 'status': 'passed'})
            # Only sanitized IDs, durations, completion, a bounded summary,
            # partial phases, and minimal metadata; the final rewrite with
            # complete phases never ran because the later check was
            # interrupted.
            self.assertEqual(set(payload), {'suite', 'mizu_version', 'python', 'os',
                                            'unittest_timeout_seconds', 'unittest_elapsed_seconds',
                                            'unittest_status',
                                            'unittest_exit_code', 'summary', 'phases',
                                            'schema_version', 'source_sha256', 'unittest_reason',
                                            'collection_state', 'test_fields', 'artifact_status',
                                            'pages', 'phases_expected'})
            for entry in self.detail_tests(artifact, payload):
                self.assertEqual(set(entry), {'test', 'duration_seconds', 'completed', 'status'})
            by_phase = {phase['name']: phase for phase in payload['phases']}
            self.assertIn('python-syntax', by_phase)
            self.assertIn('python-unit-and-contract-tests', by_phase)
            self.assertEqual(by_phase['python-unit-and-contract-tests']['status'], 'pass')
            self.assertNotIn('source-manifest-stable', by_phase)
            self.assertNotIn('node-available', by_phase)
            for phase in payload['phases']:
                self.assertEqual(set(phase) - {'duration_seconds', 'tests', 'reason'}, {'name', 'status'})
                self.assertNotIn('details', phase)
                self.assertNotIn('exit_code', phase)
            blob = json.dumps(payload)
            self.assertNotIn('simulated later interruption', blob)
            self.assertNotIn('details', blob)

    def test_timing_phases_are_sanitized_and_bounded(self):
        # Only stable name/status/duration/counts survive; details, exit
        # codes, output, and diagnostics are dropped. Malformed names,
        # statuses, durations, and counts are skipped; entries are bounded.
        checks = [
            {'name': 'python-syntax', 'status': 'pass', 'reason': 'untrusted reason'},
            {'name': 'python-unit-and-contract-tests', 'status': 'fail',
             'seconds': 12.5, 'exit_code': 1,
             'tests': {'run': 10, 'failed': 2, 'skipped': 1},
             'details': 'timed out after 1800 s; secret output tail'},
            {'name': 'javascript-syntax:adapters/pi/launcher.mjs', 'status': 'pass',
             'seconds': 0.4},
            {'name': 'node-transport-and-extension-tests', 'status': 'pass',
             'seconds': 1.0, 'tests': {'run': 5, 'failed': 0, 'skipped': 0}},
            {'name': '/synthetic-private-host/evil', 'status': 'pass', 'seconds': 1.0,
             'details': 'raw_fixture_value'},
            {'name': 'tests.RealTests.test_ok (fixture_value)', 'status': 'pass'},
            {'name': 'good-name', 'status': 'bogus', 'seconds': 1.0},
            {'name': 'good-name-2', 'status': 'pass', 'seconds': float('inf')},
            {'name': 'good-name-3', 'status': 'pass', 'seconds': 1.0,
             'tests': {'run': 'many', 'failed': 0}},
            {'name': 'good-name-4', 'status': 'pass', 'seconds': 1.0,
             'tests': {'run': 1, 'extra': 2}},
            {'name': 'x' * 501, 'status': 'pass'},
            'not-a-dict',
        ]
        phases = CHECK.sanitize_timing_phases(checks)
        self.assertEqual([phase['name'] for phase in phases],
                         ['python-syntax', 'python-unit-and-contract-tests',
                          'javascript-syntax:adapters/pi/launcher.mjs',
                          'node-transport-and-extension-tests'])
        unit = next(phase for phase in phases if phase['name'] == 'python-unit-and-contract-tests')
        self.assertEqual(unit, {'name': 'python-unit-and-contract-tests', 'status': 'fail',
                               'duration_seconds': 12.5,
                               'tests': {'run': 10, 'failed': 2, 'skipped': 1}})
        blob = json.dumps(phases)
        for leaked in ('raw_fixture_value', 'synthetic-private-host', 'fixture_value',
                       'secret', 'output tail', 'details', 'exit_code'):
            self.assertNotIn(leaked, blob)
        # Phase output stays capped; the artifact reports the full valid count.
        many = [{'name': f'phase-{index:04}', 'status': 'pass', 'seconds': 0.1}
                for index in range(500)]
        self.assertEqual(CHECK.TIMING_PHASE_MAX_ENTRIES, 200)
        self.assertEqual(len(CHECK.sanitize_timing_phases(many)), 200)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'timings.json'
            for count in (200, 201, 500):
                with self.subTest(valid_phases=count):
                    # Invalid entries do not consume the cap or expected count,
                    # even when valid phases occur beyond the old input bound.
                    entries = [None] * 450 + many[:count]
                    CHECK.write_timings_artifact(path, tests=[], status='pass', exit_code=0,
                                                elapsed_seconds=0, phases=entries)
                    payload = json.loads(path.read_bytes())
                    self.assertEqual(payload['phases_expected'], count)
                    self.assertEqual(payload['phases'], CHECK.sanitize_timing_phases(many))
                    self.assertEqual(payload['artifact_status'],
                                     'complete' if count == 200 else 'overflow')
                    self.assertEqual(payload['unittest_status'], 'pass')
                    self.assertEqual(payload['unittest_exit_code'], 0)
        self.assertEqual(CHECK.sanitize_timing_phases([
            {'name': 'node-tests', 'status': 'fail', 'reason': 'later-phase-budget-exhausted'}]),
            [{'name': 'node-tests', 'status': 'fail', 'reason': 'later-phase-budget-exhausted'}])
        # Counts must be ints in range; bools and negatives are rejected.
        self.assertIsNone(CHECK._valid_timing_counts({'run': True}))
        self.assertIsNone(CHECK._valid_timing_counts({'run': -1}))
        self.assertIsNone(CHECK._valid_timing_counts({'run': 1000001}))
        self.assertEqual(CHECK._valid_timing_counts({'run': 3}), {'run': 3})

    def test_timing_artifact_pass_records_phases_without_diagnostics(self):
        with tempfile.TemporaryDirectory() as temporary:
            artifact = Path(temporary) / 'test-timings.json'
            tests = [{'test': 'sample.Suite.test_ok', 'duration_seconds': 0.5,
                      'completed': True, 'status': 'passed'}]
            phases = [{'name': 'python-syntax', 'status': 'pass'},
                      {'name': 'python-unit-and-contract-tests', 'status': 'pass',
                       'seconds': 3.0, 'tests': {'run': 1, 'failed': 0, 'skipped': 0},
                       'details': 'must not leak', 'exit_code': 0}]
            CHECK.write_timings_artifact(artifact, tests=tests, status='pass',
                                         exit_code=0, elapsed_seconds=3.0, phases=phases)
            payload = json.loads(artifact.read_text(encoding='utf-8'))
            self.assertEqual(payload['suite'], 'test-timings')
            self.assertEqual(payload['unittest_status'], 'pass')
            self.assertEqual(payload['unittest_exit_code'], 0)
            self.assertEqual(self.detail_tests(artifact, payload), tests)
            self.assertEqual(payload['phases'],
                             [{'name': 'python-syntax', 'status': 'pass'},
                              {'name': 'python-unit-and-contract-tests', 'status': 'pass',
                               'duration_seconds': 3.0,
                               'tests': {'run': 1, 'failed': 0, 'skipped': 0}}])
            blob = json.dumps(payload)
            self.assertNotIn('must not leak', blob)
            self.assertNotIn('details', blob)

    def test_matrix_scope_timeouts_gates_and_jobs_preserved(self):
        workflow = (ROOT / '.github' / 'workflows' / 'ci.yml').read_text(encoding='utf-8')
        core = workflow.split('  core:\n', 1)[1].split('  platform-compatibility:\n', 1)[0]
        self.assertIn('os: [ubuntu-24.04]', core)
        self.assertNotIn('--fail-fast', core)
        # Exact OS/version/shard coverage lives in test_check_sharding.
        compatibility = workflow.split('  platform-compatibility:\n', 1)[1].split(
            '  durable-contract:\n', 1)[0]
        compat_matrix = compatibility.split('      matrix:\n', 1)[1].split('    steps:\n', 1)[0]
        self.assertEqual(re.findall(r'- os: macos-latest\n            python: "([\d.]+)"', compat_matrix),
                         ['3.11'])
        self.assertEqual(re.findall(r'- os: windows-latest\n            python: "([\d.]+)"\n'
                                    r'            shard: "(\d)"\n', compat_matrix),
                         [('3.11', '0'), ('3.11', '1')])
        self.assertEqual(compatibility.count('--test-id '), 8)
        self.assertIn('test_platform.PortablePrimitiveTests.test_lock_contention_portable', compatibility)
        self.assertIn(CORE_SCOPE_EXPRESSION, workflow)
        shard_command = (
            "run: python scripts/check.py ${{ matrix.shard && "
            "format('--test-shard {0} ', matrix.shard) || '' }}${{ "
            "matrix.os == 'windows-latest' && matrix.shard && '--test-shard-count 6 ' || '' }}--report "
            "private-validation/offline.json")
        self.assertIn(shard_command, workflow)
        self.assertIn("format('--test-shard {0}', matrix.shard)", compatibility)
        self.assertIn('--allow-not-run node-durable-contract-tests,node-pi-sdk-contract-tests,node-pi-reasoning-replay-tests,node-pi-namespace-tests', workflow)
        durable = workflow.split('  durable-contract:\n', 1)[1].split('  delegation-recovery-smoke:', 1)[0]
        self.assertNotIn('--fail-fast', durable)
        self.assertIn('- name: Core installer and CLI lifecycle\n', durable)
        self.assertNotIn("matrix.python == '3.13'", durable.split('- name: Core installer and CLI lifecycle', 1)[1].split('- name: Upload per-test timings', 1)[0])
        installer = durable.split('- name: Core installer and CLI lifecycle', 1)[1].split('- name:', 1)[0]
        self.assertNotIn('if: ', installer)
        self.assertIn('run: ./scripts/test-install.sh\n', durable)
        unwaived_at = durable.index('- name: Unwaived offline and durable contracts')
        installer_at = durable.index('- name: Core installer and CLI lifecycle')
        oci_at = durable.index('- name: Rootless OCI persistent exec integration')
        sdist_at = durable.index('- name: Source distribution build')
        self.assertLess(unwaived_at, installer_at)
        self.assertLess(installer_at, oci_at)
        self.assertLess(oci_at, sdist_at)
        oci = durable.split('- name: Rootless OCI persistent exec integration', 1)[1].split('- name:', 1)[0]
        self.assertNotIn('if: ', oci)
        self.assertIn('timeout-minutes: 10', oci)
        self.assertIn('run: python scripts/package.py --output dist\n', durable)
        sdist = durable.split('- name: Source distribution build', 1)[1].split('- name:', 1)[0]
        self.assertNotIn('if: ', sdist)
        core = workflow.split('  core:\n', 1)[1].split('  platform-compatibility:\n', 1)[0]
        self.assertNotIn('- name: Core installer and CLI lifecycle', core)
        self.assertNotIn('- name: Rootless OCI persistent exec integration', core)
        self.assertNotIn('- name: Source distribution build', core)
        self.assertIn('  durable-contract:', workflow)
        self.assertIn('run: python scripts/check.py --report private-validation/durable.json', workflow)
        self.assertIn('  delegation-recovery-smoke:', workflow)


class PinnedDependencyProvisionTests(unittest.TestCase):
    """The gate installs the pinned SDK from the offline npm cache."""

    def setUp(self):
        self.calls = []

    def fake_npm(self, *, returncode=0, stderr='', installed=None, timeout=False):
        def run(argv, **kwargs):
            self.calls.append({'argv': list(argv), 'env': dict(kwargs.get('env') or {}),
                               'cwd': kwargs.get('cwd')})
            if timeout:
                raise subprocess.TimeoutExpired(argv, kwargs.get('timeout', 0))
            if returncode == 0 and installed:
                target = Path(kwargs['cwd']) / 'node_modules'
                for name, version in installed.items():
                    package = target / name
                    package.mkdir(parents=True, exist_ok=True)
                    (package / 'package.json').write_text(json.dumps({'version': version}),
                                                         encoding='utf-8')
            return subprocess.CompletedProcess(argv, returncode, '', stderr)
        return run

    def adapter(self, base: Path, *, installed=None, lockfile=True):
        adapter = write_adapter(base, {"left-pad": "1.3.0"}, installed or {})
        if lockfile:
            (adapter / 'package-lock.json').write_text(json.dumps({"lockfileVersion": 3}),
                                                        encoding='utf-8')
        return adapter

    def test_absent_dependencies_are_installed_offline_and_become_ready(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td))
            with mock.patch.object(CHECK.subprocess, 'run',
                                   self.fake_npm(installed={'left-pad': '1.3.0'})):
                state, details = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual(state, 'ready')
            self.assertIn('offline npm cache', details)
            self.assertEqual(len(self.calls), 1)
            call = self.calls[0]
            self.assertIn('--offline', call['argv'])
            self.assertIn('--ignore-scripts', call['argv'])
            self.assertEqual(call['env'].get('npm_config_offline'), 'true')
            self.assertEqual(call['cwd'], str(adapter))

    def test_installed_dependencies_are_never_reinstalled(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td), installed={'left-pad': '1.3.0'})
            with mock.patch.object(CHECK.subprocess, 'run', self.fake_npm()):
                state, details = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual((state, details), ('ready', ''))
            self.assertEqual(self.calls, [])

    def test_version_mismatch_is_a_contract_violation_and_is_never_reinstalled(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td), installed={'left-pad': '9.9.9'})
            with mock.patch.object(CHECK.subprocess, 'run', self.fake_npm()):
                state, _ = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual(state, 'mismatch')
            self.assertEqual(self.calls, [])

    def test_absent_npm_keeps_the_absent_verdict(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td))
            with mock.patch.object(CHECK.shutil, 'which', lambda name: None):
                state, details = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual(state, 'absent')
            self.assertIn('npm is not available', details)
            self.assertEqual(self.calls, [])

    def test_failed_install_keeps_the_absent_verdict_with_npm_output(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td))
            failure = 'npm error code ENOTCACHED\nnpm error A complete log of this run can be found in: /tmp/log\n'
            with mock.patch.object(CHECK.subprocess, 'run',
                                   self.fake_npm(returncode=1, stderr=failure)):
                state, details = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual(state, 'absent')
            self.assertIn('the offline install failed', details)
            self.assertIn('ENOTCACHED', details)
            self.assertNotIn('adapter source directory must be writable', details)
            self.assertNotIn('A complete log', details)

    def test_permission_failure_names_writable_source_precondition(self):
        for code in ('EACCES', 'EPERM'):
            with self.subTest(code=code), tempfile.TemporaryDirectory() as td:
                self.calls.clear()
                adapter = self.adapter(Path(td))
                failure = f'npm error code {code}\nnpm error syscall mkdir\n'
                with mock.patch.object(CHECK.subprocess, 'run',
                                       self.fake_npm(returncode=1, stderr=failure)):
                    state, details = CHECK.provision_pinned_dependencies(adapter)
                self.assertEqual(state, 'absent')
                self.assertIn(code, details)
                self.assertIn('adapter source directory must be writable', details)
                self.assertEqual(len(self.calls), 1)

    def test_failed_install_names_the_cause_behind_npm_log_pointer(self):
        # npm's pointer to its own log file is not a reason: the gate must
        # name the cause (here a tar/disk error) instead of the log path.
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td))
            failure = ('npm warn tar TAR_ENTRY_ERROR ENOSPC: no space left on device\n'
                       'npm error A complete log of this run can be found in: /tmp/log\n')
            with mock.patch.object(CHECK.subprocess, 'run',
                                   self.fake_npm(returncode=1, stderr=failure)):
                state, details = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual(state, 'absent')
            self.assertIn('the offline install failed', details)
            self.assertIn('ENOSPC', details)
            self.assertNotIn('A complete log', details)

    def test_missing_lockfile_keeps_the_absent_verdict(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td), lockfile=False)
            with mock.patch.object(CHECK.subprocess, 'run', self.fake_npm()):
                state, details = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual(state, 'absent')
            self.assertIn('no package-lock.json', details)
            self.assertEqual(self.calls, [])

    def test_elapsed_install_bound_keeps_the_absent_verdict(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td))
            with mock.patch.object(CHECK.subprocess, 'run', self.fake_npm(timeout=True)):
                state, details = CHECK.provision_pinned_dependencies(adapter, timeout=7)
            self.assertEqual(state, 'absent')
            self.assertIn('exceeded its 7 s bound', details)

    def test_a_partially_installed_adapter_is_never_reinstalled(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td))
            # The operator's tree holds one of the pinned packages: the
            # clean install would delete it, so the gate must not run at all.
            present = adapter / 'node_modules' / 'left-pad'
            present.mkdir(parents=True)
            (present / 'package.json').write_text(json.dumps({'version': '1.3.0'}),
                                                   encoding='utf-8')
            other = adapter / 'node_modules' / 'other'
            other.mkdir(parents=True)
            (other / 'package.json').write_text(json.dumps({'version': '1.0.0'}),
                                                encoding='utf-8')
            with mock.patch.object(CHECK.subprocess, 'run', self.fake_npm()):
                state, details = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual(state, 'ready')
            self.assertEqual(self.calls, [])

    def test_a_dangling_node_modules_symlink_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td))
            node_modules = adapter / 'node_modules'
            try:
                node_modules.symlink_to(adapter / 'missing-target', target_is_directory=True)
            except (NotImplementedError, OSError):
                self.skipTest('symlink creation unavailable')
            self.assertFalse(node_modules.exists())
            self.assertTrue(os.path.lexists(node_modules))
            with mock.patch.object(CHECK.subprocess, 'run', self.fake_npm()):
                state, details = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual(state, 'absent')
            self.assertIn('dependency tree is present', details)
            self.assertEqual(self.calls, [])
            self.assertTrue(node_modules.is_symlink())

    def test_an_adapter_that_holds_none_of_the_pinned_packages_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td))
            # The tree holds nothing of the pinned set, so the verdict is
            # absent, but the clean install would replace the tree the
            # operator has, so it does not run.
            present = adapter / 'node_modules' / 'other'
            present.mkdir(parents=True)
            (present / 'package.json').write_text(json.dumps({'version': '1.0.0'}),
                                                   encoding='utf-8')
            with mock.patch.object(CHECK.subprocess, 'run', self.fake_npm()):
                state, details = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual(state, 'absent')
            self.assertIn('dependency tree is present', details)
            self.assertEqual(self.calls, [])
            # The operator's tree is exactly as it was.
            self.assertTrue((present / 'package.json').exists())

    def test_the_failed_install_names_the_cache_it_resolves_from(self):
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td))
            failure = 'npm error code ENOTCACHED\n'
            with mock.patch.object(CHECK.subprocess, 'run',
                                   self.fake_npm(returncode=1, stderr=failure)):
                state, details = CHECK.provision_pinned_dependencies(adapter)
            self.assertEqual(state, 'absent')
            # The input the mechanism consumes is named, not just npm's error.
            self.assertIn('npm_config_cache', details)

    def test_provision_targets_follow_the_gates_that_will_run(self):
        # A waived gate needs no dependencies, but another running gate may
        # still need the same adapter: the replay gate uses both.
        self.assertEqual(CHECK.provision_targets(frozenset()), {'pi', 'pi-durable'})
        self.assertEqual(CHECK.provision_targets(frozenset({'node-durable-contract-tests'})),
                         {'pi', 'pi-durable'})
        self.assertEqual(CHECK.provision_targets(frozenset({'node-pi-sdk-contract-tests'})),
                         {'pi', 'pi-durable'})
        self.assertEqual(CHECK.provision_targets(frozenset({'node-pi-reasoning-replay-tests'})),
                         {'pi', 'pi-durable'})
        self.assertEqual(CHECK.provision_targets(frozenset({'node-durable-contract-tests',
                                                            'node-pi-reasoning-replay-tests'})),
                         {'pi'})
        self.assertEqual(CHECK.provision_targets(frozenset({'node-pi-namespace-tests'})),
                         {'pi', 'pi-durable'})
        self.assertEqual(CHECK.provision_targets(frozenset({'node-pi-sdk-contract-tests',
                                                            'node-pi-reasoning-replay-tests'})),
                         {'pi', 'pi-durable'})
        self.assertEqual(CHECK.provision_targets(frozenset({'node-durable-contract-tests',
                                                            'node-pi-sdk-contract-tests',
                                                            'node-pi-reasoning-replay-tests'})),
                         {'pi'})
        self.assertEqual(CHECK.provision_targets(frozenset(CHECK.SDK_GATE_NAMES)), set())

    def test_real_offline_cache_provisions_the_pinned_adapter(self):
        # Environment-coupled by nature: where the operator mounted an
        # offline npm cache the install must succeed without the network;
        # elsewhere it skips instead of failing the suite for provisioning.
        cache = os.environ.get('npm_config_cache')
        if not cache or not Path(cache).is_dir() or not shutil.which('npm'):
            self.skipTest('no offline npm cache here')
        with tempfile.TemporaryDirectory() as td:
            adapter = self.adapter(Path(td))
            shutil.copy(ROOT / 'adapters/pi/package.json', adapter / 'package.json')
            shutil.copy(ROOT / 'adapters/pi/package-lock.json', adapter / 'package-lock.json')
            state, details = CHECK.provision_pinned_dependencies(adapter, timeout=900)
            if state == 'absent':
                self.skipTest(f"offline cache could not provision the pinned SDK: {details}")
            self.assertEqual(state, 'ready')


class SdkGateEntryTests(unittest.TestCase):
    NAME = 'node-durable-contract-tests'

    def test_each_pi_gate_requires_its_own_explicit_waiver(self):
        for name in ('node-pi-sdk-contract-tests', 'node-pi-namespace-tests',
                     'node-pi-reasoning-replay-tests'):
            with self.subTest(name=name):
                self.assertIsNone(CHECK.sdk_gate_entry('ready', '', frozenset(), name=name))
                entry = CHECK.sdk_gate_entry('absent', 'missing SDK', frozenset({self.NAME}), name=name)
                self.assertEqual((entry['name'], entry['status']), (name, 'fail'))
                entry = CHECK.sdk_gate_entry('absent', 'missing SDK', frozenset({name}), name=name)
                self.assertEqual(entry['status'], 'not_run')
                entry = CHECK.sdk_gate_entry('mismatch', 'wrong SDK', frozenset({name}), name=name)
                self.assertEqual(entry['status'], 'fail')

    def test_ready_runs_the_suite(self):
        self.assertIsNone(CHECK.sdk_gate_entry("ready", "", frozenset()))

    def test_absent_fails_closed_by_default(self):
        entry = CHECK.sdk_gate_entry("absent", "left-pad@1.3.0 is not installed", frozenset())
        self.assertEqual(entry["status"], "fail")
        self.assertIn("not installed", entry["details"])

    def test_absent_waived_records_not_run(self):
        entry = CHECK.sdk_gate_entry("absent", "left-pad@1.3.0 is not installed", frozenset({self.NAME}))
        self.assertEqual(entry["status"], "not_run")
        self.assertIn("waived", entry["details"])

    def test_a_partial_tree_fails_closed_and_waives_like_an_absent_one(self):
        entry = CHECK.sdk_gate_entry("partial", "left-pad@1.3.0 is missing", frozenset())
        self.assertEqual(entry["status"], "fail")
        self.assertIn("missing", entry["details"])
        entry = CHECK.sdk_gate_entry("partial", "left-pad@1.3.0 is missing", frozenset({self.NAME}))
        self.assertEqual(entry["status"], "not_run")

    def test_mismatch_fails_even_when_waived(self):
        entry = CHECK.sdk_gate_entry("mismatch", "left-pad installed at 9.9.9", frozenset({self.NAME}))
        self.assertEqual(entry["status"], "fail")

    def test_unknown_waiver_name_does_not_waive(self):
        entry = CHECK.sdk_gate_entry("absent", "not installed", frozenset({"other-suite"}))
        self.assertEqual(entry["status"], "fail")

    def test_allow_list_parsing(self):
        self.assertEqual(CHECK._allow_list(""), frozenset())
        self.assertEqual(CHECK._allow_list("a, b ,,a"), frozenset({"a", "b"}))

    def test_namespace_gate_runs_the_namespace_script_with_the_pi_adapter(self):
        # The new gate is a child of the later phase, uses the installed pi
        # SDK, and runs its own namespace/factory script rather than the
        # SDK-contract script.
        self.assertEqual(CHECK.SDK_GATE_ADAPTERS['node-pi-namespace-tests'], ('pi',))
        with tempfile.TemporaryDirectory() as temporary:
            report = Path(temporary) / 'report.json'
            commands = []

            class FakeProcess:
                def __init__(self, command, **kwargs):
                    commands.append(command)
                    self.stdout = io.StringIO('')

                def wait(self, timeout):
                    return 0

                def kill(self):
                    pass

            with mock.patch.object(CHECK.sys, 'argv',
                                   ['check.py', '--report', str(report), '--no-provision']), \
                    mock.patch.object(CHECK, 'spawn', FakeProcess), \
                    mock.patch.object(CHECK, 'popen_kwargs', return_value={}), \
                    mock.patch.object(CHECK, 'terminate_process', return_value=None), \
                    mock.patch.object(CHECK, 'node_version', return_value='v22.0.0'), \
                    mock.patch.object(CHECK, 'pi_sdk_deps_status', return_value=('ready', '')), \
                    mock.patch.object(CHECK.shutil, 'which',
                                      side_effect=lambda name: '/usr/bin/node' if name == 'node' else None), \
                    mock.patch.object(CHECK, 'bash_available', return_value=False), \
                    mock.patch.object(CHECK.sys, 'stdout', io.StringIO()):
                self.assertEqual(CHECK.main(), 0)
            self.assertIn(['node', 'scripts/check-pi-namespace.mjs'], commands)
            self.assertIn(['node', 'scripts/check-pi-sdk.mjs'], commands)


class SourceManifestStabilityTests(unittest.TestCase):
    """check.py owns the source-manifest-stability gate."""

    def test_source_manifest_stability_and_canonical_waivers(self):
        # Fake passing subprocesses isolate the real manifest/check/report path.
        for change in ("stable", "mutate", "unreadable"):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                source = root / "README.md"
                source.write_text("before", encoding="utf-8")
                # Both adapters have launcher.mjs: syntax names must be unique.
                for directory in ("adapters/pi", "adapters/pi-durable"):
                    (root / directory).mkdir(parents=True)
                    (root / directory / "launcher.mjs").write_text("", encoding="utf-8")
                report_path = root / "report.json"
                initial_sha = CHECK.source_manifest_sha(root)
                real_manifest_sha = CHECK.source_manifest_sha
                calls = []

                def manifest_sha(path):
                    calls.append(path)
                    if change == "unreadable" and len(calls) == 2:
                        raise OSError("unreadable fixture")
                    return real_manifest_sha(path)

                def spawn(command, **kwargs):
                    if change == "mutate":
                        source.write_text("after", encoding="utf-8")
                    return mock.Mock(stdout=io.StringIO(""), wait=mock.Mock(return_value=0))

                waivers = sorted(("node-durable-contract-tests",
                                  "node-pi-sdk-contract-tests",
                                  "node-pi-namespace-tests",
                                  "node-pi-reasoning-replay-tests"))
                with mock.patch.object(CHECK, "ROOT", root), \
                                mock.patch.object(CHECK.sys, "argv", ["check.py", "--report", str(report_path),
                            "--allow-not-run", ", ".join(reversed(waivers)) + "," + waivers[0]]), \
                        mock.patch.object(CHECK, "source_manifest_sha", side_effect=manifest_sha), \
                        mock.patch.object(CHECK, "node_version", return_value="v22.0.0"), \
                        mock.patch.object(CHECK, "spawn", side_effect=spawn), \
                        mock.patch.object(CHECK, "terminate_process"), \
                        mock.patch.object(CHECK.shutil, "which", return_value="node"), \
                        mock.patch.object(CHECK, "pi_sdk_deps_status", return_value=("absent", "fixture")), \
                        mock.patch.object(CHECK, "bash_available", return_value=False), \
                        mock.patch.object(CHECK.sys, "stdout", io.StringIO()):
                    self.assertEqual(CHECK.main(), 0 if change == "stable" else 1)
                    report = json.loads(report_path.read_text(encoding="utf-8"))
                    self.assertEqual(calls, [root, root])
                    self.assertEqual(report["source_sha256"], initial_sha)
                    self.assertEqual(report["allowed_not_run"], waivers)
                    stable = next(e for e in report["checks"] if e["name"] == "source-manifest-stable")
                    self.assertEqual(stable["status"], "pass" if change == "stable" else "fail")
                    self.assertEqual(report["ok"], change == "stable")


class InstallerStagingTests(unittest.TestCase):
    """Staging verifies installation-owned state only."""

    def test_reinstall_of_an_existing_release_restages_nothing(self):
        import argparse
        manifest = {"a.py": {"sha256": "0" * 64, "executable": False}}
        args = argparse.Namespace(core_only=True,
                                  prefix=Path(tempfile.mkdtemp()),
                                  bin_dir=Path(tempfile.mkdtemp()),
                                  config=Path(tempfile.mkdtemp()) / "config.toml",
                                  allow_install_scripts=False, stage_only=True,
                                  activate=False, allow_mode_change=False)
        for directory in (args.prefix, args.bin_dir, args.config.parent):
            self.addCleanup(shutil.rmtree, directory)
        with mock.patch.object(INSTALLER._platform, "is_root", return_value=False), \
                mock.patch.object(INSTALLER, "source_manifest", return_value=manifest), \
                mock.patch.object(INSTALLER, "source_files", return_value=[]), \
                mock.patch.object(INSTALLER, "command", side_effect=AssertionError("no command")) as command:
            first = INSTALLER.stage(args)
            second = INSTALLER.stage(args)
        self.assertEqual(first["release"], second["release"])
        command.assert_not_called()
        receipt = json.loads((Path(first["release"]) / "installation.json").read_text())
        self.assertNotIn("checks", receipt)
        self.assertNotIn("checks_provenance", receipt)
        self.assertNotIn("validation", receipt)

    def _valid_staged_release(self, root):
        """Build a minimal release that passes verify_release's integrity checks."""
        release = root / "release"
        (release / "src").mkdir(parents=True)
        (release / "src/probe.py").write_bytes(b"PROBE = 1\n")
        manifest = INSTALLER.source_manifest(release)
        INSTALLER.write_json(release / "source-manifest.json", manifest)
        INSTALLER.write_json(release / "installation.json",
                             {"source_sha256": INSTALLER.digest(INSTALLER.canonical(manifest)),
                              "mode": "core-only"})
        return release

    def test_verify_release_rejects_tampered_source_file(self):
        # mode-agnostic replacement for a deleted test_install_ci.py guard:
        # actual_manifest != manifest is the last gate before promote() swaps
        # the current link; a regression dropping it must fail this test.
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            release = self._valid_staged_release(Path(tmp))
            INSTALLER.verify_release(release)
            (release / "src/probe.py").write_bytes(b"TAMPERED = 1\n")
            with self.assertRaisesRegex(INSTALLER.Denied, "source files do not match"):
                INSTALLER.verify_release(release)

    def test_verify_release_rechecks_lock_safely_after_inventory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            release = self._valid_staged_release(root)
            lock = release / "adapters/pi/package-lock.json"
            lock.parent.mkdir(parents=True)
            lock_bytes = b'{"name":"pi"}\n'
            lock.write_bytes(lock_bytes)
            manifest = INSTALLER.source_manifest(release)
            INSTALLER.write_json(release / "source-manifest.json", manifest)
            INSTALLER.write_json(release / "installation.json",
                                 {"source_sha256": INSTALLER.digest(INSTALLER.canonical(manifest)),
                                  "pi_lock_sha256": INSTALLER.digest(lock_bytes), "mode": "pi"})
            external = root / "replacement-lock.json"
            external.write_bytes(lock_bytes)

            def replace_after_inventory(_release):
                lock.unlink()
                os.link(external, lock)
                return manifest

            with mock.patch.object(INSTALLER, "source_manifest", side_effect=replace_after_inventory):
                with self.assertRaisesRegex(INSTALLER.Denied, "Installed Pi dependency lock is unsafe"):
                    INSTALLER.verify_release(release)

    @unittest.skipUnless(os.name == "posix", "requires POSIX symlink support")
    def test_verify_release_accepts_symlinked_prefix_ancestor(self):
        # mode-agnostic replacement for a deleted test_install_ci.py guard:
        # macOS /var -> /private/var style prefix ancestors must not break
        # verification of an otherwise valid staged release.
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            release = self._valid_staged_release(root)
            alias = root / "prefix-alias"
            alias.symlink_to(release.parent, target_is_directory=True)
            INSTALLER.verify_release(alias / release.name)

    def test_staging_signal_removes_the_temporary_directory(self):
        # A terminating signal during staging must remove the .stage-* dir
        # instead of leaving hundreds of megabytes behind on abrupt exit.
        import signal as signal_module
        with tempfile.TemporaryDirectory() as tmp:
            staging = Path(tmp) / ".stage-live"
            staging.mkdir()
            (staging / "payload.bin").write_bytes(b"x" * 4096)
            with INSTALLER.stage_signal_cleanup(staging) as handler:
                self.assertIs(INSTALLER.signal.getsignal(signal_module.SIGTERM), handler)
                with self.assertRaises(INSTALLER.StagingInterrupted) as caught:
                    handler(signal_module.SIGTERM, None)
                self.assertEqual(caught.exception.signum, signal_module.SIGTERM)
            self.assertFalse(staging.exists())
            # Handlers are restored when the context exits normally.
            self.assertIsNot(INSTALLER.signal.getsignal(signal_module.SIGTERM), handler)

    def test_clean_staging_dir_ignores_symlinks_and_unrelated_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            real = root / ".stage-real"
            real.mkdir()
            unrelated = root / "keep-me"
            unrelated.mkdir()
            outside = root / "outside"
            outside.mkdir()
            (outside / "payload").write_text("keep", encoding="utf-8")
            link = root / ".stage-link"
            link.symlink_to(outside, target_is_directory=True)
            INSTALLER._clean_staging_dir(real)
            INSTALLER._clean_staging_dir(unrelated)
            INSTALLER._clean_staging_dir(link)
            self.assertFalse(real.exists())
            self.assertTrue(unrelated.exists())
            self.assertTrue(link.is_symlink())
            self.assertEqual((outside / "payload").read_text(encoding="utf-8"), "keep")

    def test_reuse_reaps_abandoned_staging_without_restaging(self):
        # Reaping belongs on the reuse path too: main holds .install.lock
        # around stage(), so cleanup cannot race another stager in the prefix.
        import argparse
        manifest = {"a.py": {"sha256": "0" * 64, "executable": False}}
        args = argparse.Namespace(core_only=True,
                                  prefix=Path(tempfile.mkdtemp()),
                                  bin_dir=Path(tempfile.mkdtemp()),
                                  config=Path(tempfile.mkdtemp()) / "config.toml",
                                  allow_install_scripts=False, stage_only=True,
                                  activate=False, allow_mode_change=False)
        for directory in (args.prefix, args.bin_dir, args.config.parent):
            self.addCleanup(shutil.rmtree, directory)
        with mock.patch.object(INSTALLER._platform, "is_root", return_value=False), \
                mock.patch.object(INSTALLER, "source_manifest", return_value=manifest), \
                mock.patch.object(INSTALLER, "source_files", return_value=[]) as source_files, \
                mock.patch.object(INSTALLER, "command", side_effect=AssertionError("no command")):
            first = INSTALLER.stage(args)
            release = Path(first["release"])
            before = {str(path.relative_to(release)): path.read_bytes()
                      for path in release.rglob("*") if path.is_file()}
            releases = release.parent
            abandoned = releases / ".stage-abandoned"
            owned = releases / ".stage-owned"
            for directory in (abandoned, owned):
                directory.mkdir()
                (directory / "payload").write_text("x", encoding="utf-8")
            source_files.reset_mock()
            with INSTALLER.stage_ownership(owned):
                second = INSTALLER.stage(args)
        after = {str(path.relative_to(release)): path.read_bytes()
                 for path in release.rglob("*") if path.is_file()}
        self.assertEqual(second["status"], "staged")
        self.assertEqual(second["release"], str(release))
        source_files.assert_not_called()
        self.assertFalse(abandoned.exists())
        self.assertTrue(owned.exists())
        self.assertEqual((owned / "payload").read_text(encoding="utf-8"), "x")
        self.assertEqual(after, before)

    def test_reap_removes_abandoned_but_not_owned_staging_dirs(self):
        # An abandoned .stage-* dir is reaped; one with a live owner lock
        # (held by this process) survives, so reaping cannot race a stager.
        with tempfile.TemporaryDirectory() as tmp:
            releases = Path(tmp) / "releases"
            releases.mkdir()
            abandoned = releases / ".stage-abandoned"
            owned = releases / ".stage-owned"
            for directory in (abandoned, owned):
                directory.mkdir()
                (directory / "payload").write_text("x", encoding="utf-8")
            with INSTALLER.stage_ownership(owned):
                reaped = INSTALLER.reap_abandoned_staging(releases)
            self.assertEqual(reaped, [".stage-abandoned"])
            self.assertFalse(abandoned.exists())
            self.assertTrue(owned.exists())
            self.assertEqual((owned / "payload").read_text(encoding="utf-8"), "x")
            # Reaping the now-abandoned owned dir on a later run succeeds.
            self.assertEqual(INSTALLER.reap_abandoned_staging(releases), [".stage-owned"])
            self.assertFalse(owned.exists())
            # The locks directory is never itself treated as a staging dir.
            self.assertTrue((releases / ".owner-locks").exists())

    def test_ci_installer_lifecycle_has_no_source_gate_wiring(self):
        workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
        self.assertIn("run: ./scripts/test-install.sh\n", workflow)
        self.assertNotIn("test-install.sh private-validation/offline.json", workflow)
        script = (ROOT / "scripts" / "test-install.sh").read_text(encoding="utf-8")
        self.assertIn("usage: test-install.sh", script)
        self.assertNotIn("--reuse-source-checks", script)
        self.assertNotIn("--reuse-ci-checks", script)
        self.assertNotIn("EXPECTED_PROVENANCE", script)


if __name__ == "__main__":
    unittest.main()

class FailFastChildTests(unittest.TestCase):
    def test_first_failure_stops_later_tests_and_retains_private_evidence(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary);(root/'tests').mkdir()
            (root/'tests/test_sample.py').write_text(
                'import unittest\nfrom pathlib import Path\n'
                'class Sample(unittest.TestCase):\n'
                '    def test_a_fail(self): self.fail("fixture_secret")\n'
                '    def test_b_later(self): Path("later").touch()\n',encoding='utf-8')
            sidecar=root/'failures.jsonl'
            child=subprocess.run([sys.executable,str(ROOT/'scripts/check_unittest.py'),str(sidecar),'--fail-fast'],cwd=root,capture_output=True,text=True,timeout=30)
            self.assertEqual(child.returncode,1)
            self.assertFalse((root/'later').exists())
            self.assertIn('Ran 1 test',child.stderr)
            self.assertNotIn('fixture_secret',child.stderr+sidecar.read_text())
            self.assertIn('test_a_fail',sidecar.read_text())
