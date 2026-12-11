#!/usr/bin/env python3
"""Verbose offline unittest discovery with value-free failure metadata.

The parent supplies new sidecar paths inside its private temporary directory.
We exclusively create them (mode 0600) and flush one JSON line per event.
The failure sidecar holds one line per failure/error or unexpected success.
Records contain only kind, stable test ID, exception class name, and the
innermost real repository-relative frame (path/line, or null/null).
Only the exact missing-wrapper-trace test may also supply its validated, closed
fixture diagnostic schema. Other notes, exception values, chains, source lines
and locals are never formatted.
The timing sidecar (optional second argv) holds a start line with the stable
test ID and monotonic offset, then a compact stop line with offset only.
Unittest runs one test at a time, so the parent pairs these records in order
and derives duration; a killed child leaves its last start unfinished.
The optional third argv supplies the parent monotonic origin (the clock is
system-wide on supported Python/platforms). Only relative timing values leave here.
No test output, arguments, or exception values are recorded there either.
Both sidecars are local to this run, not artifacts or retry protocols; the
parent bounds/validates them and fails generically when failures cannot be
read. Timings are evidence only and never change the gate outcome. A killed
child leaves its last start without a stop, which the parent reports as an
unfinished entry with elapsed duration at child exit/timeout. Unittest's own
progress/error display is sanitized too; arbitrary output from tests still
streams normally. The gate discovers `tests/` plus every maintained `test*.py` module under
`examples/development/tests` as `examples.development.tests.*` (one explicit
policy), plus the legacy top-level `test_work_view_changes.*` suite whose
stable IDs are preserved. The same canonical case (source file, class,
method) runs exactly once: wrapper re-exports duplicate the complete
example suite by canonical identity and keep a single copy, while a shared
stable ID covering distinct cases fails closed. Verbosity matches
`unittest discover -s tests -v`.
Repeated `--test-id` runs an explicit
stable-ID set instead of discovery; `--test-shard INDEX [--test-shard-count COUNT]`
partitions either set by SHA-256, preserving order and fixtures.
`--test-timings PATH` records bounded timing evidence with a local monotonic origin.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from functools import partial
import hashlib
import inspect
import json
import os
from pathlib import Path
import re
import sys
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SHARD_COUNT = 2

# One explicit policy for the maintained development example suite: every
# `test*.py` module under this directory is part of the required gate.
EXAMPLE_TESTS_DIR = ROOT / 'examples' / 'development' / 'tests'
EXAMPLE_TEST_PACKAGE = 'examples.development.tests'
EXAMPLE_TEST_PATTERN = 'test*.py'
# Legacy top-level suite whose stable IDs predate the packaged example
# discovery and must remain unchanged.
LEGACY_CHANGE_VIEW_PATTERN = 'test_work_view_changes.py'

# Kept in sync with the parent parser by a contract test. Stop admitting tests
# before these limits, preserving a parseable prefix even as the suite grows.
TIMING_SIDECAR_MAX_BYTES = 1_000_000
TIMING_SIDECAR_MAX_LINES = 20000
TIMING_SIDECAR_MAX_TESTS = 20000
TIMING_MAX_SECONDS = 100000.0


def stable_test_id(test) -> str:
    # _SubTest.id()/str() include message and parameter reprs. Use only the
    # owning TestCase, including for nested subtests and skip/error display.
    while isinstance(test, unittest.case._SubTest):
        test = test.test_case
    identifier = test.id()
    if (isinstance(identifier, str) and len(identifier) <= 500
            and re.fullmatch(r'[A-Za-z_]\w*(?:\.(?:[A-Za-z_]\w*|<locals>))*', identifier, re.ASCII)):
        return identifier
    return 'unknown_test'


def test_cases(suite):
    for test in suite:
        if isinstance(test, unittest.TestSuite):
            yield from test_cases(test)
        else:
            yield test


def _validate_shard(shard, count):
    if type(count) is not int or count < 1:
        raise ValueError('--test-shard-count must be a positive integer')
    if type(shard) is not int or not 0 <= shard < count:
        raise ValueError('--test-shard must be a zero-based index less than the shard count')


class ShardArgumentParser(argparse.ArgumentParser):
    """Share the shard CLI and its cross-option validation with the parent."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.add_argument('--test-shard', type=int, metavar='INDEX',
                          help='Run one zero-based SHA-256 test-ID shard, not the full suite')
        self.add_argument('--test-shard-count', type=int, metavar='COUNT',
                          help=f'Positive shard count (default: {DEFAULT_SHARD_COUNT}); '
                               'requires --test-shard')

    def parse_args(self, args=None, namespace=None):
        options = super().parse_args(args, namespace)
        if options.test_shard_count is None:
            options.test_shard_count = DEFAULT_SHARD_COUNT
        elif options.test_shard is None:
            self.error('--test-shard-count requires --test-shard')
        if options.test_shard is not None:
            try:
                _validate_shard(options.test_shard, options.test_shard_count)
            except ValueError as error:
                self.error(str(error))
        return options


def select_shard(suite, shard, shard_count=DEFAULT_SHARD_COUNT):
    """Keep discovery order and fixtures; assign each unique stable ID once."""
    _validate_shard(shard, shard_count)
    selected, seen = [], set()
    for test in test_cases(suite):
        identifier = stable_test_id(test)
        if identifier == 'unknown_test' or identifier in seen:
            raise ValueError('sharding requires unique stable test IDs')
        seen.add(identifier)
        digest = hashlib.sha256(identifier.encode('utf-8')).digest()
        if int.from_bytes(digest[-4:], 'big') % shard_count == shard:
            selected.append(test)
    return unittest.TestSuite(selected)


def _add_example_import_paths() -> None:
    """Keep maintained example helpers importable during their test methods."""
    for path in (EXAMPLE_TESTS_DIR.parent, EXAMPLE_TESTS_DIR):
        value = str(path)
        if value not in sys.path:
            sys.path.insert(0, value)


def canonical_case_identity(test) -> tuple:
    """Canonical source-file/class/method identity for exact-once merging."""
    while isinstance(test, unittest.case._SubTest):
        test = test.test_case
    cls = test.__class__
    try:
        path = Path(inspect.getfile(cls)).resolve()
    except (OSError, TypeError, ValueError, RuntimeError):
        raise ValueError('cannot establish canonical test identity') from None
    try:
        source = path.relative_to(ROOT).as_posix()
    except ValueError:
        source = path.as_posix()
    method = getattr(test, '_testMethodName', None)
    name = getattr(cls, '__qualname__', None)
    if not isinstance(method, str) or not isinstance(name, str):
        raise ValueError('cannot establish canonical test identity')
    identity = (source, name, method)
    # Import failures use one stdlib TestCase class; retain each failed module
    # as its own case rather than merging its generic runTest method.
    if cls.__module__ == 'unittest.loader':
        return (*identity, stable_test_id(test))
    return identity


def discover_example_prefixed_suite():
    """Load every maintained example ``test*.py`` module under its package name."""
    if not EXAMPLE_TESTS_DIR.is_dir():
        raise RuntimeError('maintained example test directory is unavailable')
    try:
        paths = sorted(EXAMPLE_TESTS_DIR.glob(EXAMPLE_TEST_PATTERN))
    except OSError:
        raise RuntimeError('maintained example test inventory is unavailable') from None
    if not paths or any(not path.is_file()
                        or re.fullmatch(r'[A-Za-z_]\w*', path.stem, re.ASCII) is None
                        for path in paths):
        raise RuntimeError('maintained example test inventory is invalid')

    _add_example_import_paths()
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    for path in paths:
        suite.addTests(loader.loadTestsFromName(
            f'{EXAMPLE_TEST_PACKAGE}.{path.stem}'))
    return suite, loader.errors


def deduplicate_exact_once(suite):
    """Merge wrapper re-exports with the complete example suite exactly once.

    Keeps the first occurrence of each canonical
    source-file/class/method identity and drops later copies of the same
    case (wrapper-prefixed duplicates and the packaged copy of the legacy
    top-level change-view suite). A shared stable ID covering distinct
    canonical cases raises `ValueError` instead of silently dropping one.
    Preserves discovery order for sharding.
    """
    seen_id_to_canon: dict = {}
    seen_canon: set = set()
    ordered = []
    for test in test_cases(suite):
        identifier = stable_test_id(test)
        if identifier == 'unknown_test':
            raise ValueError('discovery requires stable test IDs')
        canon = canonical_case_identity(test)
        known = seen_id_to_canon.get(identifier)
        if known is not None:
            if known != canon:
                raise ValueError(
                    f'duplicate stable test ID with distinct cases: {identifier}')
            continue
        seen_id_to_canon[identifier] = canon
        if canon in seen_canon:
            continue
        seen_canon.add(canon)
        ordered.append(test)
    return unittest.TestSuite(ordered)


class ShardLoader(unittest.TestLoader):
    def __init__(self, shard=None, shard_count=DEFAULT_SHARD_COUNT):
        super().__init__()
        self._select = (None if shard is None else
                        partial(select_shard, shard=shard, shard_count=shard_count))

    def discover(self, *args, **kwargs):
        suite = super().discover(*args, **kwargs)
        start_dir = kwargs.get('start_dir', args[0] if args else None)
        pattern = kwargs.get('pattern', args[1] if len(args) > 1 else None)
        if (start_dir is not None and pattern in (None, 'test*.py')
                and Path(start_dir).resolve() == (ROOT / 'tests').resolve()):
            # Preserve the legacy top-level change-view IDs, then add the
            # complete maintained example suite as packaged modules and
            # merge wrapper re-exports exactly once by canonical identity.
            extra_loader = unittest.TestLoader()
            extra = extra_loader.discover(
                str(EXAMPLE_TESTS_DIR),
                pattern=LEGACY_CHANGE_VIEW_PATTERN)
            suite.addTests(extra)
            self.errors.extend(extra_loader.errors)
            example_suite, example_errors = discover_example_prefixed_suite()
            suite.addTests(example_suite)
            self.errors.extend(example_errors)
            suite = deduplicate_exact_once(suite)
        return suite if self._select is None else self._select(suite)

    def loadTestsFromNames(self, names, module=None):
        names = [names] if isinstance(names, str) else list(names)
        if any(name.startswith(EXAMPLE_TEST_PACKAGE + '.')
               or name.partition('.')[0] == 'test_work_view_changes'
               for name in names):
            _add_example_import_paths()
        suite = super().loadTestsFromNames(names, module)
        return suite if self._select is None else self._select(suite)


WRAPPER_TRACE_TEST = ('test_install_ci.InstallWrapperCITests.'
                      'test_all_modes_reach_same_bounded_smoke_flow_with_mock_setup_and_cli')


def valid_wrapper_trace_diagnostic(test, error_type, value) -> bool:
    """Only the missing-trace fixture's closed schema may cross this boundary."""
    if (test != WRAPPER_TRACE_TEST
            or error_type != 'FileNotFoundError' or not isinstance(value, dict)
            or set(value) != {'mode_index', 'wrapper_returncode', 'root_exists',
                'trace_exists', 'setup_invoked', 'cli_invoked', 'fixture_paths',
                'stage_paths', 'errno', 'wrapper_stdout_empty',
                'wrapper_stderr_empty', 'wrapper_bytes', 'wrapper_sha256',
                'wrapper_stderr_bytes', 'wrapper_stderr_sha256',
                'bash_control_ok', 'bash_control_stderr_empty'}):
        return False
    return (type(value['mode_index']) is int and 0 <= value['mode_index'] <= 2
            and type(value['wrapper_returncode']) is int and value['wrapper_returncode'] == 0
            and all(type(value[key]) is bool for key in
                    ('root_exists', 'trace_exists', 'setup_invoked', 'cli_invoked'))
            and value['trace_exists'] is False
            and value['fixture_paths'] == {'root': '.', 'trace': 'trace.jsonl',
                'wrapper': 'scripts/test-install.sh', 'setup': 'scripts/fake-setup.py',
                'cli': 'scripts/fake-cli.py'}
            and (value['stage_paths'] is None or value['stage_paths'] == {
                'prefix': 'prefix with spaces', 'bin': 'bin with spaces',
                'config': 'private configuration/config.toml'})
            and (value['errno'] is None or
                 (type(value['errno']) is int and 0 < value['errno'] <= 2147483647))
            and all(type(value[key]) is bool for key in
                    ('wrapper_stdout_empty', 'wrapper_stderr_empty',
                     'bash_control_ok', 'bash_control_stderr_empty'))
            and (value['wrapper_bytes'] is None or
                 (type(value['wrapper_bytes']) is int
                  and 0 <= value['wrapper_bytes'] <= 2147483647))
            and (value['wrapper_sha256'] is None or
                 (type(value['wrapper_sha256']) is str
                  and re.fullmatch(r'[0-9a-f]{64}', value['wrapper_sha256'], re.ASCII) is not None))
            and type(value['wrapper_stderr_bytes']) is int and 0 <= value['wrapper_stderr_bytes'] <= 2147483647
            and type(value['wrapper_stderr_sha256']) is str
            and re.fullmatch(r'[0-9a-f]{64}', value['wrapper_stderr_sha256'], re.ASCII) is not None)


def failure_record(kind, test, err=None) -> dict:
    record = {'kind': kind, 'test': stable_test_id(test), 'type': None, 'path': None, 'line': None}
    if err is None:
        return record
    exception_type, error, tb = err
    name = exception_type.__name__
    record['type'] = name if re.fullmatch(r'[A-Za-z_]\w{0,199}', name, re.ASCII) else 'Exception'
    if kind == 'ERROR' and record['test'] == WRAPPER_TRACE_TEST and exception_type is FileNotFoundError:
        notes = getattr(error, '__notes__', ())
        if isinstance(notes, (list, tuple)) and len(notes) <= 16:
            candidates = [note for note in notes
                          if isinstance(note, str)
                          and note.startswith('wrapper trace diagnostic: ')]
            if len(candidates) == 1 and len(candidates[0]) <= 2048:
                try:
                    diagnostic = json.loads(candidates[0].removeprefix(
                        'wrapper trace diagnostic: '))
                    if valid_wrapper_trace_diagnostic(record['test'], name, diagnostic):
                        record['wrapper_trace_diagnostic'] = diagnostic
                except (ValueError, RecursionError):
                    pass
    # Walk ONLY the supplied outer traceback, never __cause__/__context__.
    # Substring matching would mistake an unrelated host's tests/ for ours.
    while tb is not None:
        try:
            path = Path(tb.tb_frame.f_code.co_filename).resolve(strict=True)
            relative = path.relative_to(ROOT).as_posix()
            if path.is_file() and tb.tb_lineno > 0:
                record['path'], record['line'] = relative, tb.tb_lineno
        except (OSError, ValueError, RuntimeError):
            pass
        tb = tb.tb_next
    return record


class SafeTextTestResult(unittest.TextTestResult):
    def __init__(self, *args, sidecar, timing=None, timing_origin=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.sidecar = sidecar
        self.timing = timing
        self._timing_base = (timing_origin if timing_origin is not None else
                             time.monotonic() if timing is not None else 0.0)
        self._timing_bytes = self._timing_lines = self._timing_tests = 0

    def getDescription(self, test):
        # Neither str(test) nor shortDescription(): both may contain values.
        return stable_test_id(test)

    def _exc_info_to_string(self, err, test):
        record = failure_record('ERROR', test, err)
        location = f"{record['path']}:{record['line']} " if record['path'] else ''
        return f"{location}[{record['type']}]"

    def _record(self, kind, test, err=None):
        self.sidecar.write(json.dumps(failure_record(kind, test, err)) + '\n')
        self.sidecar.flush()

    def _timing_write(self, record: dict):
        if self.timing is None:
            return
        try:
            line = json.dumps(record, separators=(',', ':'), allow_nan=False) + '\n'
            size = len(line.encode('utf-8'))
            if (self._timing_bytes + size > TIMING_SIDECAR_MAX_BYTES
                    or self._timing_lines >= TIMING_SIDECAR_MAX_LINES):
                self.timing = None
                return
            self.timing.write(line)
            self.timing.flush()
            self._timing_bytes += size
            self._timing_lines += 1
        except (OSError, ValueError):
            self.timing = None

    def startTest(self, test):
        super().startTest(test)
        if self.timing is not None:
            try:
                now = time.monotonic()
                moment = round(now - self._timing_base, 3)
                record = {'test': stable_test_id(test), 't': moment}
                # The ID is written once per pair. Reserve the compact stop
                # record with its widest valid offset before admitting a start.
                # The largest three-decimal offset below the bound is one
                # JSON byte longer than the bound itself (99999.999 vs 100000.0).
                stop = {'t': TIMING_MAX_SECONDS - 0.001}
                pair_bytes = sum(len((json.dumps(r, separators=(',', ':'),
                                                 allow_nan=False) + '\n').encode('utf-8'))
                                 for r in (record, stop))
                if (not 0 <= moment <= TIMING_MAX_SECONDS
                        or self._timing_tests >= TIMING_SIDECAR_MAX_TESTS
                        or self._timing_lines + 2 > TIMING_SIDECAR_MAX_LINES
                        or self._timing_bytes + pair_bytes > TIMING_SIDECAR_MAX_BYTES):
                    self.timing = None
                    return
                self._timing_tests += 1
                self._timing_write(record)
            except (OSError, ValueError):
                pass

    def stopTest(self, test):
        try:
            if self.timing is not None:
                moment = round(time.monotonic() - self._timing_base, 3)
                if 0.0 <= moment <= TIMING_MAX_SECONDS:
                    self._timing_write({'t': moment})
        except (OSError, ValueError):
            self.timing = None
        super().stopTest(test)

    def addError(self, test, err):
        self._record('ERROR', test, err)
        super().addError(test, err)

    def addFailure(self, test, err):
        self._record('FAIL', test, err)
        super().addFailure(test, err)

    def addSubTest(self, test, subtest, err):
        if err is not None:
            kind = 'FAIL' if issubclass(err[0], test.failureException) else 'ERROR'
            self._record(kind, subtest, err)
        super().addSubTest(test, subtest, err)

    def addUnexpectedSuccess(self, test):
        self._record('UNEXPECTED SUCCESS', test)
        super().addUnexpectedSuccess(test)

    def addSkip(self, test, reason):
        # Skip reasons can also be derived from exception values/host paths.
        super().addSkip(test, 'reason omitted')


def main():
    # A script normally starts with scripts/ on sys.path; -m unittest starts
    # with the working directory. Preserve root-level test-helper imports.
    sys.path[0] = os.getcwd()
    sys.path.insert(0, str(ROOT / 'src'))
    parser = ShardArgumentParser(description=__doc__)
    parser.add_argument('sidecar')
    parser.add_argument('timing_path', nargs='?')
    parser.add_argument('timing_origin', nargs='?', type=float)
    parser.add_argument('--fail-fast', action='store_true')
    parser.add_argument('--test-id', action='append', default=[],
                        help='Run this exact stable unittest ID; may be repeated')
    parser.add_argument('--test-timings',
                        help='Write bounded timing evidence and start its monotonic clock here')
    args = parser.parse_args()
    timing_path, timing_origin = args.timing_path, args.timing_origin
    if args.test_timings is not None:
        if timing_path is not None or timing_origin is not None:
            parser.error('--test-timings cannot be combined with positional timing arguments')
        timing_path, timing_origin = args.test_timings, time.monotonic()
    Path(args.sidecar).parent.mkdir(parents=True, exist_ok=True)
    if timing_path is not None:
        Path(timing_path).parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(args.sidecar, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as sidecar, ExitStack() as stack:
        timing = None
        if timing_path is not None:
            try:
                timing_fd = os.open(timing_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                # Literal LF keeps the byte accounting identical on Windows.
                timing = os.fdopen(timing_fd, 'w', encoding='utf-8', newline='\n')
                def close_timing():
                    try:
                        timing.close()
                    except (OSError, ValueError):
                        pass
                stack.callback(close_timing)
            except OSError:
                pass

        class Runner(unittest.TextTestRunner):
            def __init__(self, **kwargs):
                super().__init__(resultclass=partial(
                    SafeTextTestResult, sidecar=sidecar, timing=timing,
                    timing_origin=timing_origin), **kwargs)

        if args.test_id:
            sys.path.insert(0, str(Path.cwd() / 'tests'))
            unittest_args = [sys.argv[0], *args.test_id, '-v']
        else:
            unittest_args = [sys.argv[0], 'discover', '-s', 'tests', '-v']
        if args.fail_fast:
            unittest_args.append('-f')
        unittest.main(module=None, argv=unittest_args, testRunner=Runner,
                      testLoader=ShardLoader(args.test_shard, args.test_shard_count))


if __name__ == '__main__':
    try:
        main()
    except Exception:
        # Startup/runner errors have no structured metadata. Do not print an
        # unsanitized traceback; the parent reports missing details generically.
        print('unittest runner failed', file=sys.stderr, flush=True)
        raise SystemExit(1)
    except KeyboardInterrupt:
        print('unittest runner interrupted', file=sys.stderr, flush=True)
        raise SystemExit(130)
