"""Config `include` of shared TOML fragments (M3). Offline, stdlib-only."""
import unittest
from unittest.mock import patch

from support import Fixture
from mizu.config import load
from mizu.errors import ConfigError


def _strip_line(text: str, needle: str) -> str:
    lines = [ln for ln in text.splitlines(keepends=True) if needle not in ln]
    return "".join(lines)


class IncludeTests(Fixture):
    def test_execution_admission_wait_is_independent_of_provider_recovery(self):
        self.assertEqual(self.config.limits.admission_wait_seconds, 0)
        text = self.file.read_text()
        self.assertIn('admission_wait_seconds = 0', text)
        self.file.write_text(_strip_line(text, 'admission_wait_seconds'))
        self.assertEqual(load(self.file).limits.admission_wait_seconds, 0)
        for value in (0, 17, 86400):
            self.file.write_text(text.replace('admission_wait_seconds = 0', f'admission_wait_seconds = {value}'))
            config = load(self.file)
            self.assertEqual(config.limits.admission_wait_seconds, value)
            self.assertEqual(config.limits.busy_retry_seconds, 300)
        for value in ('-1', '86401', 'true', '0.5'):
            self.file.write_text(text.replace('admission_wait_seconds = 0', f'admission_wait_seconds = {value}'))
            with self.assertRaises(ConfigError):
                load(self.file)

    def test_admission_queue_capacity_default_and_override_are_independent_of_slots(self):
        base = self.file.read_text()
        self.assertIn('admission_queue_capacity = 16', base)
        # Omission keeps the fixed default, regardless of the active slot cap.
        omitted = _strip_line(base, 'admission_queue_capacity')
        for slots in (1, 32):
            with self.subTest(slots=slots):
                self.file.write_text(omitted.replace('parallel_runs = 4', f'parallel_runs = {slots}'))
                config = load(self.file)
                self.assertEqual(config.limits.parallel_runs, slots)
                self.assertEqual(config.limits.admission_queue_capacity, 16)
        for value in (1, 17, 1073741824):
            with self.subTest(capacity=value):
                self.file.write_text(base.replace('admission_queue_capacity = 16',
                                                 f'admission_queue_capacity = {value}'))
                config = load(self.file)
                self.assertEqual(config.limits.admission_queue_capacity, value)
                self.assertEqual(config.limits.parallel_runs, 4)
        for value in ('0', '-1', '1073741825', 'true', '1.5', '"16"'):
            with self.subTest(invalid=value):
                self.file.write_text(base.replace('admission_queue_capacity = 16',
                                                 f'admission_queue_capacity = {value}'))
                with self.assertRaisesRegex(ConfigError, 'limits.admission_queue_capacity'):
                    load(self.file)

    def test_consult_fanout_bound_is_independent_of_caller_slots(self):
        base = self.file.read_text()
        self.assertIn("parallel_runs = 4", base)
        self.assertIn("parallel_consults = 2", base)
        self.file.write_text(base.replace("parallel_runs = 4", "parallel_runs = 1", 1))
        config = load(self.file)
        self.assertEqual(config.limits.parallel_runs, 1)
        self.assertEqual(config.limits.parallel_consults, 2)

    def _split_idle(self, frag_name="shared.toml"):
        """Move idle_seconds out of the main file into a fragment."""
        text = self.file.read_text()
        assert "idle_seconds = 15" in text
        text = _strip_line(text, "idle_seconds = 15")
        text = f'include = ["{frag_name}"]\n' + text
        self.file.write_text(text)
        frag = self.file.parent / frag_name
        frag.write_text("[limits]\nidle_seconds = 15\n")
        return frag

    def test_missing_finish_policy_defaults_and_bounds(self):
        config = load(self.file)
        self.assertEqual(config.limits.missing_finish_followups, 1)
        self.assertTrue(config.limits.missing_finish_counts_as_failure)

        base = self.file.read_text()
        disabled_text = base.replace("missing_finish_followups = 1", "missing_finish_followups = 0", 1)
        disabled_text = disabled_text.replace("missing_finish_counts_as_failure = true",
                                              "missing_finish_counts_as_failure = false", 1)
        self.file.write_text(disabled_text)
        disabled = load(self.file)
        self.assertEqual(disabled.limits.missing_finish_followups, 0)
        self.assertFalse(disabled.limits.missing_finish_counts_as_failure)

        self.file.write_text(base.replace("missing_finish_followups = 1",
                                          "missing_finish_followups = 3", 1))
        self.assertEqual(load(self.file).limits.missing_finish_followups, 3)

        for key, value in (("missing_finish_followups", "4"),
                           ("missing_finish_followups", "-1"),
                           ("missing_finish_counts_as_failure", '"false"')):
            with self.subTest(key=key, value=value):
                field = "missing_finish_followups = 1" if key == "missing_finish_followups" else \
                    "missing_finish_counts_as_failure = true"
                self.file.write_text(base.replace(field, f"{key} = {value}", 1))
                with self.assertRaises(ConfigError):
                    load(self.file)

    def test_safe_point_yield_quantum_defaults_disabled_and_is_bounded(self):
        self.assertEqual(load(self.file).limits.safe_point_yield_quantum, 0)
        base = self.file.read_text()
        for value in (0, 1, 1000):
            with self.subTest(value=value):
                self.file.write_text(base.replace("safe_point_yield_quantum = 0",
                                                  f"safe_point_yield_quantum = {value}", 1))
                self.assertEqual(load(self.file).limits.safe_point_yield_quantum, value)
        for value in ("-1", "1001", "true"):
            with self.subTest(value=value):
                self.file.write_text(base.replace("safe_point_yield_quantum = 0",
                                                  f"safe_point_yield_quantum = {value}", 1))
                with self.assertRaises(ConfigError):
                    load(self.file)

    def test_delegate_wrap_up_share_defaults_and_bounds(self):
        config = load(self.file)
        self.assertEqual(config.limits.delegate_wrap_up_requests, 2)
        self.assertEqual(config.limits.delegate_wrap_up_tools, 4)

        base = self.file.read_text()
        for requests, tools in ((0, 0), (1, 3), (2, 4)):
            with self.subTest(requests=requests, tools=tools):
                text = base.replace("delegate_wrap_up_requests = 2",
                                    f"delegate_wrap_up_requests = {requests}", 1)
                text = text.replace("delegate_wrap_up_tools = 4",
                                    f"delegate_wrap_up_tools = {tools}", 1)
                self.file.write_text(text)
                limits = load(self.file).limits
                self.assertEqual(limits.delegate_wrap_up_requests, requests)
                self.assertEqual(limits.delegate_wrap_up_tools, tools)
        for key, value in (("delegate_wrap_up_requests", "-1"),
                           ("delegate_wrap_up_requests", "3"),
                           ("delegate_wrap_up_tools", "-1"),
                           ("delegate_wrap_up_tools", "5"),
                           ("delegate_wrap_up_tools", "true")):
            with self.subTest(key=key, value=value):
                text = base.replace(f"{key} = {2 if key.endswith('requests') else 4}",
                                    f"{key} = {value}", 1)
                self.file.write_text(text)
                with self.assertRaises(ConfigError):
                    load(self.file)

    def test_include_merges_disjoint_fragment(self):
        self._split_idle()
        config = load(self.file)
        self.assertEqual(config.limits.idle_seconds, 15)

    def test_nested_include_resolves_relative_to_includer(self):
        subdir = self.file.parent / "nested"
        subdir.mkdir()
        text = _strip_line(self.file.read_text(), "idle_seconds = 15")
        text = 'include = ["nested/mid.toml"]\n' + text
        self.file.write_text(text)
        (subdir / "mid.toml").write_text('include = ["leaf.toml"]\n')
        (subdir / "leaf.toml").write_text("[limits]\nidle_seconds = 17\n")
        config = load(self.file)
        self.assertEqual(config.limits.idle_seconds, 17)

    def test_input_files_are_bounded_root_plus_transitive_includes(self):
        import mizu.config as config_mod

        subdir = self.file.parent / "nested"
        subdir.mkdir()
        text = _strip_line(self.file.read_text(), "idle_seconds = 15")
        self.file.write_text('include = ["nested/mid.toml"]\n' + text)
        (subdir / "mid.toml").write_text('include = ["leaf.toml"]\n')
        (subdir / "leaf.toml").write_text("[limits]\nidle_seconds = 17\n")
        config = load(self.file)
        expected = tuple(sorted((self.file.resolve(), (subdir / "mid.toml").resolve(),
                                 (subdir / "leaf.toml").resolve())))
        self.assertIsInstance(config.input_files, tuple)
        self.assertEqual(config.input_files, expected)
        self.assertEqual(config.limits.idle_seconds, 17)
        self.assertLessEqual(len(config.input_files), config_mod.MAX_INCLUDE_FILES)
        # A root with no fragments still reports its own resolved path.
        self.file.write_text(text)
        self.assertEqual(load(self.file).input_files, (self.file.resolve(),))

    def test_duplicate_leaf_names_both_files(self):
        frag = self._split_idle()
        text = self.file.read_text().replace("[limits]", "[limits]\nidle_seconds = 15", 1)
        self.file.write_text(text)
        with self.assertRaises(ConfigError) as ctx:
            load(self.file)
        message = str(ctx.exception)
        self.assertIn("limits.idle_seconds", message)
        self.assertIn(str(frag.resolve()), message)
        self.assertIn(str(self.file.resolve()), message)

    def test_absolute_include_refused(self):
        text = 'include = ["/etc/hosts.toml"]\n' + self.file.read_text()
        self.file.write_text(text)
        with self.assertRaises(ConfigError) as ctx:
            load(self.file)
        self.assertIn("relative", str(ctx.exception))

    def test_windows_anchored_include_refused(self):
        # Root-anchored without a drive ("/etc/...") is not is_absolute()
        # on Windows, and drive-anchored entries are relative on POSIX.
        # Both must fail closed as non-relative on every host.
        base = self.file.read_text()
        for entry in ("C:/hosts.toml", "C:hosts.toml", "//server/share/a.toml"):
            with self.subTest(entry=entry):
                self.file.write_text(f'include = ["{entry}"]\n' + base)
                with self.assertRaises(ConfigError) as ctx:
                    load(self.file)
                self.assertIn("relative", str(ctx.exception))

    def test_symlink_escape_refused(self):
        outside = self.root / "outside.toml"
        outside.write_text("[limits]\nidle_seconds = 15\n")
        link = self.file.parent / "link.toml"
        if link.exists() or link.is_symlink():
            link.unlink()
        try:
            link.symlink_to(outside)
        except OSError:
            self.skipTest("Symlinks require privileges on this platform")
        text = _strip_line(self.file.read_text(), "idle_seconds = 15")
        text = 'include = ["link.toml"]\n' + text
        self.file.write_text(text)
        with self.assertRaises(ConfigError) as ctx:
            load(self.file)
        self.assertIn("symlink", str(ctx.exception))

    def test_symlink_directory_refused(self):
        real = self.root / "realdir"
        real.mkdir()
        (real / "shared.toml").write_text("[limits]\nidle_seconds = 15\n")
        linkdir = self.file.parent / "linkdir"
        if linkdir.exists() or linkdir.is_symlink():
            import shutil
            if linkdir.is_symlink():
                linkdir.unlink()
            else:
                shutil.rmtree(linkdir)
        try:
            linkdir.symlink_to(real, target_is_directory=True)
        except OSError:
            self.skipTest("Symlinks require privileges on this platform")
        text = _strip_line(self.file.read_text(), "idle_seconds = 15")
        text = 'include = ["linkdir/shared.toml"]\n' + text
        self.file.write_text(text)
        with self.assertRaises(ConfigError) as ctx:
            load(self.file)
        self.assertIn("symlink", str(ctx.exception))

    def test_cycle_refused(self):
        a = self.file.parent / "a.toml"
        b = self.file.parent / "b.toml"
        a.write_text('include = ["b.toml"]\n[limits]\nidle_seconds = 15\n')
        b.write_text('include = ["a.toml"]\n')
        text = _strip_line(self.file.read_text(), "idle_seconds = 15")
        text = 'include = ["a.toml"]\n' + text
        self.file.write_text(text)
        # Break the idle duplicate so the cycle (not the duplicate) fires:
        # a.toml already carries idle_seconds; main no longer does.
        with self.assertRaises(ConfigError) as ctx:
            load(self.file)
        self.assertIn("cycle", str(ctx.exception).lower())

    def test_depth_bound_refused(self):
        import mizu.config as config_mod
        depth = config_mod.MAX_INCLUDE_DEPTH
        # Build a chain one deeper than allowed.
        prev = None
        for i in range(depth + 2):
            name = f"chain{i}.toml"
            path = self.file.parent / name
            if i == depth + 1:
                path.write_text("[limits]\nidle_seconds = 15\n")
            else:
                path.write_text(f'include = ["chain{i + 1}.toml"]\n')
        text = _strip_line(self.file.read_text(), "idle_seconds = 15")
        text = 'include = ["chain0.toml"]\n' + text
        self.file.write_text(text)
        with self.assertRaises(ConfigError) as ctx:
            load(self.file)
        self.assertIn("depth", str(ctx.exception).lower())

    def test_size_bound_refused(self):
        import mizu.config as config_mod
        big = self.file.parent / "big.toml"
        big.write_text("[limits]\nidle_seconds = 15\n# " + ("x" * 2048) + "\n")
        text = _strip_line(self.file.read_text(), "idle_seconds = 15")
        text = 'include = ["big.toml"]\n' + text
        self.file.write_text(text)
        with patch.object(config_mod, "MAX_INCLUDE_BYTES", 10):
            with self.assertRaises(ConfigError) as ctx:
                load(self.file)
        self.assertIn("bytes", str(ctx.exception).lower())

    def test_size_limit_stops_read_at_remaining_plus_one(self):
        import mizu.config as config_mod

        class Reader:
            requested = None

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def read(self, size=-1):
                self.requested = size
                payload = b"x" * 100
                return payload if size < 0 else payload[:size]

        reader = Reader()
        with patch.object(config_mod, "MAX_INCLUDE_BYTES", 10):
            with patch.object(type(self.file), "open", return_value=reader):
                with self.assertRaisesRegex(ConfigError, "exceeds 10 bytes"):
                    config_mod._read_toml_bounded(self.file, [4])
        self.assertEqual(reader.requested, 7)

    def test_env_substitution_unchanged(self):
        # ${VAR} in values stays fail-closed after includes land.
        # data_dir is expanded at load time (path_value -> expand).
        self._split_idle()
        import re
        text = self.file.read_text()
        text = re.sub(r'data_dir = ".*"', 'data_dir = "${MIZU_TEST_MISSING_VAR}/x"', text, count=1)
        self.file.write_text(text)
        with self.assertRaises(ConfigError) as ctx:
            load(self.file)
        self.assertIn("MIZU_TEST_MISSING_VAR", str(ctx.exception))
        # And include entries themselves are literal: no expansion.
        text2 = self.file.read_text().replace('include = ["shared.toml"]', 'include = ["${MIZU_TEST_MISSING_VAR}.toml"]')
        self.file.write_text(text2)
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_unknown_keys_still_fail(self):
        frag = self.file.parent / "bad.toml"
        frag.write_text("[limits]\nidle_seconds = 15\nnope = 1\n")
        text = _strip_line(self.file.read_text(), "idle_seconds = 15")
        text = 'include = ["bad.toml"]\n' + text
        self.file.write_text(text)
        with self.assertRaises(ConfigError) as ctx:
            load(self.file)
        self.assertIn("Unknown keys", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
