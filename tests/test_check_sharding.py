"""Windows shard contracts; never execute the full suite here."""
from contextlib import redirect_stderr
import hashlib
import io
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from test_check_offline import CHECK, CHILD, ROOT


RUNNER = ROOT / 'scripts/check_unittest.py'
SHARDS = [(shard, count) for count in (2, 3, 4, 6) for shard in range(count)]


def expected_ids(ids, shard, count):
    if shard is None:
        return ids

    def bucket(identifier):
        digest = hashlib.sha256(identifier.encode('utf-8'))
        if count == 2:
            return digest.digest()[-1] % 2  # Exact legacy membership.
        return int(digest.hexdigest()[-8:], 16) % count

    return [identifier for identifier in ids if bucket(identifier) == shard]


def shard_flags(shard, count):
    if shard is None:
        return []
    flags = ['--test-shard', str(shard)]
    return flags if count == 2 else [*flags, '--test-shard-count', str(count)]


def write_fixture(root):
    # Twenty sequential cases cover every shard of every validated count
    # (2, 3, 4, 6), including each shard of an all-but-first subset.
    names = sorted(f'test_{i}' for i in range(20))
    tests = root / 'tests'
    tests.mkdir()
    (tests / 'test_sample.py').write_text(
        'import unittest\n'
        'class Sample(unittest.TestCase):\n'
        '    @classmethod\n'
        '    def setUpClass(cls): cls.ready = True\n'
        '    @classmethod\n'
        '    def tearDownClass(cls): assert cls.ready\n' + ''.join(
            f'    def {name}(self): self.assertTrue(self.ready)\n' for name in names),
        encoding='utf-8')
    return [f'test_sample.Sample.{name}' for name in names]


class TestIdShardTests(unittest.TestCase):
    def test_all_discovered_ids_partition_exactly_once_in_discovery_order(self):
        # Discovery only: running these thousands of cases would be a full gate.
        loader = CHILD.ShardLoader()
        suite = loader.discover(str(ROOT / 'tests'))
        self.assertEqual(loader.errors, [], '\n'.join(loader.errors))
        cases = list(CHILD.test_cases(suite))
        ids = [CHILD.stable_test_id(test) for test in cases]
        canons = [CHILD.canonical_case_identity(test) for test in cases]
        # Exercise the real timing writer and parser against every discovered
        # required-gate ID without executing any test method. This is a
        # deterministic byte-budget regression for the maintained examples.
        with tempfile.TemporaryDirectory() as temporary:
            timing_path = Path(temporary) / 'timings.jsonl'
            ticks = [0]

            def monotonic():
                ticks[0] += 1
                return ticks[0] / 1000

            with timing_path.open('w', encoding='utf-8', newline='\n') as timing, \
                    mock.patch.object(CHILD.time, 'monotonic', side_effect=monotonic):
                result = CHILD.SafeTextTestResult(
                    io.StringIO(), False, 0, sidecar=io.StringIO(), timing=timing,
                    timing_origin=0.0)
                for test in cases:
                    result.startTest(test)
                    result.stopTest(test)
            self.assertEqual(result.testsRun, len(ids))
            self.assertLessEqual(timing_path.stat().st_size,
                                 CHILD.TIMING_SIDECAR_MAX_BYTES)
            timing_records = CHECK.parse_unittest_timings(
                timing_path, elapsed_seconds=100.0)
            self.assertEqual([record['test'] for record in timing_records], ids)
            self.assertTrue(all(record['completed'] for record in timing_records))
            self.assertEqual(len(timing_path.read_text(encoding='utf-8').splitlines()),
                             2 * len(ids))
        change_view_ids = [identifier for identifier in ids
                           if identifier.startswith('test_work_view_changes.')]
        expected_change_view_ids = [
            CHILD.stable_test_id(test) for test in CHILD.test_cases(
                unittest.TestLoader().discover(
                    str(ROOT / 'examples' / 'development' / 'tests'),
                    pattern='test_work_view_changes.py'))]
        self.assertGreater(len(expected_change_view_ids), 0)
        self.assertEqual(change_view_ids, expected_change_view_ids)
        # Independently enumerate the maintained files and require every
        # source-file/class/method case in the gate exactly once.
        example_dir = ROOT / 'examples' / 'development' / 'tests'
        example_loader = unittest.TestLoader()
        expected_examples = unittest.TestSuite()
        example_modules = sorted(example_dir.glob('test*.py'))
        for path in example_modules:
            expected_examples.addTests(example_loader.loadTestsFromName(
                f'examples.development.tests.{path.stem}'))
        self.assertEqual(example_loader.errors, [])
        example_cases = list(CHILD.test_cases(expected_examples))
        self.assertTrue(example_cases)
        example_canons = [CHILD.canonical_case_identity(test) for test in example_cases]
        self.assertEqual(len(example_canons), len(set(example_canons)))
        self.assertFalse(set(example_canons) - set(canons))
        # Packaged change-view copies collapse onto the preserved top-level IDs.
        self.assertEqual(
            [identifier for identifier in ids
             if identifier.startswith('examples.development.tests.test_work_view_changes.')],
            [])
        self.assertGreater(len(ids), 3800)
        self.assertNotIn('unknown_test', ids)
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(len(canons), len(set(canons)))
        reversed_suite = unittest.TestSuite(reversed(cases))
        for count in (2, 3, 4, 6):
            seen = set()
            for shard in range(count):
                with self.subTest(count=count, shard=shard):
                    actual = [test.id() for test in CHILD.select_shard(suite, shard, count)]
                    self.assertTrue(actual)
                    self.assertEqual(actual, expected_ids(ids, shard, count))
                    self.assertTrue(seen.isdisjoint(actual))
                    seen.update(actual)
                    # Reversed discovery changes order, not membership.
                    self.assertEqual([test.id() for test in
                                      CHILD.select_shard(reversed_suite, shard, count)], actual[::-1])
            self.assertEqual(seen, set(ids))

    def test_duplicate_ids_and_canons_fail_closed(self):
        # Same canonical case under two IDs merges; the same stable ID for
        # distinct canonical cases fails closed instead of dropping one.
        first = mock.Mock(spec=unittest.TestCase)
        first.id.return_value = 'pkg.Case.test_same'
        first._testMethodName = 'test_same'
        second = mock.Mock(spec=unittest.TestCase)
        second.id.return_value = 'other.Case.test_same'
        second._testMethodName = 'test_same'
        with mock.patch.object(CHILD, 'canonical_case_identity',
                               side_effect=[('f.py', 'Case', 'test_same'),
                                            ('f.py', 'Case', 'test_same')]):
            merged = CHILD.deduplicate_exact_once(
                unittest.TestSuite([first, second]))
        self.assertEqual(list(CHILD.test_cases(merged)), [first])
        other = mock.Mock(spec=unittest.TestCase)
        other.id.return_value = 'pkg.Case.test_same'
        other._testMethodName = 'test_same'
        with mock.patch.object(CHILD, 'canonical_case_identity',
                               side_effect=[('a.py', 'Case', 'test_x'),
                                            ('b.py', 'Case', 'test_x')]):
            with self.assertRaises(ValueError):
                CHILD.deduplicate_exact_once(
                    unittest.TestSuite([first, other]))
        alias = mock.Mock(spec=unittest.TestCase)
        alias.id.return_value = 'other.Case.test_same'
        alias._testMethodName = 'test_same'
        collision = mock.Mock(spec=unittest.TestCase)
        collision.id.return_value = 'other.Case.test_same'
        collision._testMethodName = 'test_same'
        with mock.patch.object(CHILD, 'canonical_case_identity',
                               side_effect=[('a.py', 'Case', 'test_x'),
                                            ('a.py', 'Case', 'test_x'),
                                            ('b.py', 'Case', 'test_x')]):
            with self.assertRaises(ValueError):
                CHILD.deduplicate_exact_once(
                    unittest.TestSuite([first, alias, collision]))

    def test_duplicate_unknown_ids_and_invalid_shard_fail_closed(self):
        case = unittest.FunctionTestCase(lambda: None)
        for suite in (unittest.TestSuite([case, case]), unittest.TestSuite([case])):
            with self.assertRaises(ValueError):
                CHILD.select_shard(suite, 0)
        valid = mock.Mock(spec=unittest.TestCase)
        valid.id.return_value = 'sample.Case.test_ok'
        with self.assertRaises(ValueError):
            CHILD.select_shard(unittest.TestSuite([valid, valid]), 1)
        for shard, count in ((-1, 3), (2, 2), (3, 3), (0, 0), (0, -1), (0, 2.5), (0.0, 2)):
            with self.subTest(shard=shard, count=count), self.assertRaises(ValueError):
                CHILD.select_shard(unittest.TestSuite(), shard, count)
        self.assertEqual(list(CHILD.select_shard(unittest.TestSuite([valid]), 0, 1)), [valid])

        self.assert_clis_reject_invalid_shards_before_running_checks()

    def assert_clis_reject_invalid_shards_before_running_checks(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / 'must-not-create'
            for script, prefix in ((CHILD, ['check_unittest.py', str(output)]),
                                   (CHECK, ['check.py', '--report', str(output)])):
                for flags, message in (
                    (['--test-shard-count', '3'], 'requires --test-shard'),
                    (['--test-shard', '2'], 'less than the shard count'),
                    (['--test-shard', '-1', '--test-shard-count', '3'], 'zero-based index'),
                    (['--test-shard', '3', '--test-shard-count', '3'], 'less than the shard count'),
                    (['--test-shard', '0', '--test-shard-count', '0'], 'positive integer'),
                    (['--test-shard', '0', '--test-shard-count', '-1'], 'positive integer'),
                    (['--test-shard', '0', '--test-shard-count', '2.5'], 'invalid int value'),
                    (['--test-shard', 'x'], 'invalid int value'),
                ):
                    with self.subTest(script=prefix[0], flags=flags), \
                            mock.patch.object(sys, 'argv', [*prefix, *flags]), \
                            mock.patch.object(sys, 'path', sys.path.copy()), \
                            mock.patch.object(CHECK, 'node_version', side_effect=AssertionError), \
                            redirect_stderr(io.StringIO()) as stderr:
                        with self.assertRaises(SystemExit) as raised:
                            script.main()
                        self.assertEqual(raised.exception.code, 2)
                        self.assertIn(message, stderr.getvalue())
                        self.assertFalse(output.exists())

    def assert_child_timings(self, root, ids, shard, count, *, explicit=False):
        failure, timing = root / f'fail-{shard}-{count}', root / f'time-{shard}-{count}'
        command = [sys.executable, str(RUNNER), str(failure)]
        if explicit:
            command += ['--test-timings', str(timing)]
            for identifier in ids:
                command += ['--test-id', identifier]
        else:
            command += [str(timing), '--fail-fast']
        command += shard_flags(shard, count)
        child = subprocess.run(command, cwd=root, capture_output=True, text=True, timeout=15)
        self.assertEqual(child.returncode, 0, child.stderr)
        self.assertEqual(failure.read_text(), '')
        records = [json.loads(line) for line in timing.read_text().splitlines()]
        expected = expected_ids(ids, shard, count)
        self.assertTrue(expected)
        self.assertEqual([set(row) for row in records],
                         [{'test', 't'}, {'t'}] * len(expected))
        self.assertEqual([row['test'] for row in records if 'test' in row], expected)
        parsed = CHECK.parse_unittest_timings(timing, elapsed_seconds=100.0)
        self.assertEqual([record['test'] for record in parsed], expected)
        self.assertTrue(all(record['completed'] for record in parsed))
        offsets = [row['t'] for row in records]
        self.assertEqual(offsets, sorted(offsets))
        self.assertTrue(all(0 <= t <= CHILD.TIMING_MAX_SECONDS for t in offsets))

    def test_child_default_and_both_shards_keep_tests_fixtures_and_timings(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            ids = write_fixture(root)
            for shard, count in [(None, 2), *SHARDS]:
                with self.subTest(shard=shard, count=count):
                    self.assert_child_timings(root, ids, shard, count)

    def test_selected_test_ids_shard_exactly_and_record_bounded_timings(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            ids = write_fixture(root)[:0:-1]  # A strict subset in a different order.
            for shard, count in SHARDS:
                with self.subTest(shard=shard, count=count):
                    self.assert_child_timings(root, ids, shard, count, explicit=True)

    def test_gate_default_is_full_and_shards_are_separate_suites(self):
        # Run the real unittest child against a tiny suite; fake the other checks.
        def launch(command, **kwargs):
            if len(command) > 2 and Path(command[2]).name == RUNNER.name:
                result = subprocess.run([*command[:2], str(RUNNER), *command[3:]],
                                        timeout=15, **kwargs)
                return mock.Mock(stdout=io.StringIO(result.stdout),
                                 wait=mock.Mock(return_value=result.returncode))
            return mock.Mock(stdout=io.StringIO(''), wait=mock.Mock(return_value=0))

        for shard, count in ((None, 2), (0, 2), (1, 2), (2, 3)):
            with self.subTest(shard=shard, count=count), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                ids = write_fixture(root)
                report_path, timings_path = root / 'report.json', root / 'timings.json'
                argv = ['check.py', '--no-provision', '--report', str(report_path),
                        '--test-timings', str(timings_path),
                        '--allow-not-run', 'node-durable-contract-tests,'
                        'node-pi-sdk-contract-tests,node-pi-reasoning-replay-tests,'
                        'node-pi-namespace-tests', *shard_flags(shard, count)]
                with mock.patch.object(CHECK, 'ROOT', root), \
                        mock.patch.object(CHECK.sys, 'argv', argv), \
                        mock.patch.object(CHECK, 'node_version', return_value='v22.0.0'), \
                        mock.patch.object(CHECK, 'spawn', side_effect=launch) as spawn, \
                        mock.patch.object(CHECK, 'terminate_process'), \
                        mock.patch.object(CHECK.shutil, 'which', return_value='node'), \
                        mock.patch.object(CHECK, 'pi_sdk_deps_status', return_value=('absent', 'fixture')), \
                        mock.patch.object(CHECK, 'bash_available', return_value=False), \
                        mock.patch.object(CHECK, 'check_python_syntax'), \
                        mock.patch.object(CHECK.sys, 'stdout', io.StringIO()) as stdout, \
                        redirect_stderr(io.StringIO()):
                    self.assertEqual(CHECK.main(), 0, stdout.getvalue())
                commands = [call.args[0] for call in spawn.call_args_list]
                child = next(cmd for cmd in commands if len(cmd) > 2 and Path(cmd[2]).name == RUNNER.name)
                report = json.loads(report_path.read_text())
                self.assertTrue(report['ok'])
                if shard is None:
                    self.assertEqual(child[6:], [])
                    self.assertEqual(report['suite'], 'offline')
                    self.assertNotIn('test_shard', report)
                    self.assertNotIn('test_shard_count', report)
                else:
                    self.assertEqual(child[6:], ['--test-shard', str(shard),
                                                 '--test-shard-count', str(count)])
                    self.assertEqual(report['suite'], 'offline-shard')
                    self.assertEqual(report['test_shard'], shard)
                    self.assertEqual(report['test_shard_count'], count)
                timing = json.loads(timings_path.read_text())
                self.assertEqual(timing['artifact_status'], 'complete')
                rows = [row for page in timing['pages'] for row in
                        json.loads((root / page['file']).read_text())['tests']]
                self.assertEqual([row[0] for row in rows], expected_ids(ids, shard, count))
                self.assertTrue(all(done and 0 <= seconds <= CHILD.TIMING_MAX_SECONDS
                                    for _, seconds, done in rows))


class WindowsShardWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.workflow = (ROOT / '.github/workflows/ci.yml').read_text(encoding='utf-8')
        self.jobs = dict(re.findall(r'^  ([\w-]+):\n(.*?)(?=^  [\w-]+:\n|\Z)',
                                   self.workflow, re.M | re.S))

    def test_full_and_oldest_platform_cells_use_only_evidence_based_tests(self):
        core = self.jobs['core']
        compatibility = self.jobs['platform-compatibility']
        self.assertTrue(self.workflow.startswith('name: Offline checks\n'))
        self.assertIn('    runs-on: ${{ matrix.os }}\n', core)
        self.assertNotRegex(core, r'(?m)^    name:')
        core_matrix = core.split('      matrix:\n', 1)[1].split('    steps:\n', 1)[0]
        self.assertIn('python: ["3.11", "3.12"]', core_matrix)
        self.assertNotIn('exclude:', core_matrix)
        for os_name, count in (('ubuntu-24.04', 2), ('windows-latest', 6)):
            shards = re.findall(r'- os: ' + re.escape(os_name) + r'\n            python: "([\d.]+)"\n'
                                r'            shard: "(\d)"\n', core_matrix)
            self.assertEqual(shards, [('3.14', str(i)) for i in range(count)])
            self.assertEqual(core_matrix.count('- os: ' + os_name), count)
        self.assertEqual(core_matrix.count('shard:'), 8)
        self.assertEqual(re.findall(r'- os: macos-latest\n            python: "([\d.]+)"', core_matrix),
                         ['3.14'])
        self.assertNotIn('--suite-child-timeout', core)
        self.assertIn('name: test-timings-${{ matrix.os }}-${{ matrix.python }}'
                      "${{ matrix.shard && format('-shard-{0}', matrix.shard) || '' }}", core)
        self.assertIn('name: project-import-diagnostic-${{ matrix.os }}-${{ matrix.python }}'
                      "${{ matrix.shard && format('-shard-{0}', matrix.shard) || '' }}", core)
        self.assertNotIn('continue-on-error', core)

        compat_matrix = compatibility.split('      matrix:\n', 1)[1].split('    steps:\n', 1)[0]
        self.assertEqual(re.findall(r'- os: macos-latest\n            python: "([\d.]+)"', compat_matrix),
                         ['3.11'])
        oldest_windows = re.findall(r'- os: windows-latest\n            python: "([\d.]+)"\n'
                                    r'            shard: "(\d)"\n', compat_matrix)
        self.assertEqual(oldest_windows, [('3.11', '0'), ('3.11', '1')])
        self.assertIn("format('--test-shard {0}', matrix.shard)", compatibility)
        self.assertEqual(compat_matrix.count('windows-latest'), 2)
        self.assertNotIn('--test-shard-count', compatibility)
        test_ids = re.findall(r'--test-id (\S+)', compatibility)
        self.assertEqual(test_ids, [
            'test_platform.PlatformContractTests.test_single_source_of_truth',
            'test_platform.PortablePrimitiveTests.test_lock_contention_portable',
            'test_platform.PortablePrimitiveTests.test_safe_read_refuses_symlink_portable',
            'test_platform.PortablePrimitiveTests.test_safe_read_managed_survives_portable_replacement',
            'test_platform.PortablePrimitiveTests.test_process_run_portable',
            'test_primitives.FileTests.test_atomic_replace_and_private_mode',
            'test_primitives.FileTests.test_exclusive_publication_is_safe_before_cleanup',
            'test_snapshot_concurrency.SnapshotConcurrencyTests.test_capture_skips_hardlinks_in_both_traversal_backends'])
        shard_counts = [sum(hashlib.sha256(test_id.encode()).digest()[-1] % 2 == shard
                            for test_id in test_ids) for shard in (0, 1)]
        self.assertTrue(all(shard_counts))
        self.assertIn('platform-compatibility-timings.jsonl', compatibility)
        self.assertEqual(self.workflow.count('matrix.shard && format('), 5)
