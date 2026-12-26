"""Focused checks for the local daemon-CPU harness's steady-state gate."""
import importlib.util
from datetime import datetime, timezone
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts' / 'daemon-cpu.py'


def _harness():
    spec = importlib.util.spec_from_file_location('daemon_cpu_harness', SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class SteadyStateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.harness = _harness()

    @staticmethod
    def _readings(values):
        """Feed per-PID readings in order; the fake clock advances on sleep."""
        readings = iter(values)
        clock = [0.0]

        def pid_cpu(_pid):
            return next(readings)

        def sleep(seconds):
            clock[0] += seconds

        return pid_cpu, sleep, lambda: clock[0]

    def _probe(self, values, procs, **kwargs):
        original = self.harness._pid_cpu
        self.harness._pid_cpu, sleep, clock = self._readings(values)
        try:
            return self.harness._steady_state(procs, sleep=sleep, clock=clock, **kwargs)
        finally:
            self.harness._pid_cpu = original

    def test_waits_for_two_quiet_probes_before_the_window(self):
        procs = [type('Proc', (), {'pid': pid})() for pid in (101, 102)]
        observed, info = self._probe([
            0.0, 0.0,                   # initial availability sample
            0.10, 0.10, 0.30, 0.30,     # busy probe: 0.2 CPU-seconds per child
            0.31, 0.31, 0.315, 0.315,   # quiet probe: 0.005
            0.316, 0.316, 0.318, 0.318,  # quiet probe: 0.002
        ], procs, min_warmup=3.0)
        self.assertTrue(observed)
        self.assertEqual(info['method'], 'proc-per-pid')
        self.assertEqual(info['probes'], [0.2, 0.005, 0.002])
        self.assertEqual(info['observed_warmup_seconds'], 3.75)

    def test_never_quiet_is_bounded_and_not_observed(self):
        procs = [type('Proc', (), {'pid': 101})()]
        observed, info = self._probe(
            [float(n) for n in range(20)], procs,
            min_warmup=3.0, max_settle=1.0)
        self.assertFalse(observed)
        self.assertEqual(info['observed_warmup_seconds'], 4.0)
        self.assertEqual(len(info['probes']), 4)

    def test_no_per_pid_cpu_falls_back_without_a_steady_claim(self):
        procs = [type('Proc', (), {'pid': 101})()]
        observed, info = self._probe([None], procs, min_warmup=3.0)
        self.assertFalse(observed)
        self.assertEqual(info['method'], 'reaped-children-getrusage')
        self.assertEqual(info['observed_warmup_seconds'], 3.0)

    def test_provenance_binds_receipt_to_measured_source(self):
        h = self.harness
        with tempfile.TemporaryDirectory(prefix='cpu-provenance-') as td:
            tree = Path(td)
            src = tree / 'src'
            (src / 'mizu').mkdir(parents=True)
            (src / 'mizu' / 'daemon_runtime.py').write_text('DEFINE = 1\n')
            digest = h._source_digest(src)
            stamp = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
            cmd = [sys.executable, '-m', 'mizu', 'daemon', 'p0']
            with (patch.object(h, 'SOURCE_ROOT', tree),
                  patch.object(h, 'SOURCE_REVISION', 'abc123')):
                provenance = h._provenance(cmd, launched_at=stamp)
            self.assertEqual(provenance['source_revision'], 'abc123')
            self.assertFalse(provenance['source_revision_resolved_from_git'])
            self.assertEqual(provenance['source_root'], str(tree))
            self.assertEqual(provenance['daemon_src_sha256'], digest)
            # The harness digest names the measurement code, not any loaded
            # src/mizu tree, so cross-revision pairs show the same method.
            import hashlib
            script_digest = hashlib.sha256(SCRIPT.read_bytes()).hexdigest()
            self.assertEqual(provenance['harness_script_sha256'], script_digest)
            self.assertNotIn('harness_src_sha256', provenance)
            self.assertEqual(provenance['daemon_command'], cmd)
            self.assertEqual(provenance['launched_at_utc'], stamp.isoformat())
            # Development policy runs in the daemon too.
            policy = src / 'mizu_development' / 'vcs_poll.py'
            policy.parent.mkdir()
            policy.write_text('POLL = True\n')
            self.assertNotEqual(h._source_digest(src), digest)
            digest = h._source_digest(src)
            (src / 'mizu' / 'daemon_runtime.py').write_text('DEFINE = 2\n')
            self.assertNotEqual(h._source_digest(src), digest)

    def test_git_head_ignores_an_enclosing_worktree(self):
        # A git-less source tree extracted beneath a checkout must not inherit
        # that parent's HEAD. A revision is trusted only when the measured tree
        # is its own worktree root; otherwise the explicit label stands.
        h = self.harness
        from subprocess import CompletedProcess

        def run(tree_root):
            def fake_run(cmd, **kwargs):
                if '--show-toplevel' in cmd:
                    return CompletedProcess(cmd, 0, tree_root + '\n', '')
                return CompletedProcess(cmd, 0, 'enclosing-head\n', '')
            return fake_run

        with tempfile.TemporaryDirectory(prefix='cpu-git-head-') as td:
            tree = Path(td)
            with patch.object(h.subprocess, 'run', side_effect=run(str(tree.parent))):
                self.assertIsNone(h._git_head(tree))
            with patch.object(h.subprocess, 'run', side_effect=run(str(tree))):
                self.assertEqual(h._git_head(tree), 'enclosing-head')
            # A git-less tree (no .git, no repository above) has no HEAD.
            with patch.object(h.subprocess, 'run',
                              side_effect=subprocess.CalledProcessError(128, 'git')):
                self.assertIsNone(h._git_head(tree))

    def test_startup_sized_warmup_is_outside_the_accepted_bound(self):
        result = subprocess.run(
            [sys.executable, str(SCRIPT), '--warmup', '0.01'],
            cwd=ROOT, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 2)
        self.assertIn('--warmup must be 0.1..60', result.stderr)


if __name__ == '__main__':
    unittest.main()
