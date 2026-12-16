"""Compaction summary instructions: shared bounded option with generic default."""
from dataclasses import replace
import json
import unittest

from support import Fixture
from mizu import pi_durable
from mizu.config import load
from mizu.engine_config import (DEFAULT_COMPACTION_SUMMARY_INSTRUCTIONS,
                                MAX_COMPACTION_SUMMARY_INSTRUCTIONS_CHARS,
                                conversation_settings, durable_session_identity,
                                effective, validate_compaction_summary_instructions)
from mizu.errors import ConfigError


class CompactionSummaryInstructionsTests(Fixture):
    def _profile(self, engine, **options):
        settings = dict(self.config.profiles["primary"])
        settings["engine"] = engine
        merged = dict(settings.get("options", {}))
        merged.update(options)
        settings["options"] = merged
        name = f"csi-{engine}-{len(self.config.profiles)}"
        self.config.profiles[name] = settings
        return name

    def test_default_constant_is_generic(self):
        self.assertEqual(MAX_COMPACTION_SUMMARY_INSTRUCTIONS_CHARS, 4000)
        default = DEFAULT_COMPACTION_SUMMARY_INSTRUCTIONS
        self.assertIn("original sources", default)
        self.assertIn("role decisions", default)
        self.assertIn("ending conditions", default)

    def test_role_replaces_or_removes_profile_for_both_engines(self):
        key = "compaction_summary_instructions"
        original = self.file.read_text()
        for value in ("  Only facts.\n", "", "   ", 42, "x" * 4001):
            self.file.write_text(original.replace("[roles.worker]", f"[roles.worker]\n{key} = {json.dumps(value)}"))
            if value in ("   ", 42) or len(value) > 4000:
                with self.assertRaises(ConfigError):
                    load(self.file)
                continue
            role = load(self.file).roles["worker"]
            for engine in ("pi", "pi-durable"):
                profile = self._profile(engine, **{key: "Profile."})
                self.assertEqual(effective(self.config, role, profile)["options"][key], value)
                self.assertEqual(self.config.options(profile)[key], "Profile.")

    def test_validate_accepts_and_rejects(self):
        self.assertEqual(validate_compaction_summary_instructions(""), "")
        for bad in ("   ", None, 123, True, ["x"], "x" * 4001):
            with self.assertRaises(ConfigError, msg=f"{bad!r}"):
                validate_compaction_summary_instructions(bad)
        self.assertEqual(validate_compaction_summary_instructions("x" * 4000), "x" * 4000)
        self.assertEqual(validate_compaction_summary_instructions("🙂" * 4000), "🙂" * 4000)

    def test_pi_and_durable_accept_valid(self):
        for engine in ("pi", "pi-durable"):
            profile = self._profile(engine, compaction_summary_instructions="Summarize briefly.")
            settings = effective(self.config, self.config.roles["worker"], profile)
            self.assertEqual(settings["options"]["compaction_summary_instructions"], "Summarize briefly.")

    def test_pi_and_durable_reject_invalid(self):
        for engine in ("pi", "pi-durable"):
            for bad in ("   ", 123, None, True, "x" * 4001):
                profile = self._profile(engine, compaction_summary_instructions=bad)
                with self.assertRaises(ConfigError, msg=f"{engine}:{bad!r}"):
                    effective(self.config, self.config.roles["worker"], profile)

    def test_unset_resolves_default(self):
        for engine in ("pi", "pi-durable"):
            profile = self._profile(engine)
            settings = effective(self.config, self.config.roles["worker"], profile)
            self.assertEqual(settings["options"]["compaction_summary_instructions"], DEFAULT_COMPACTION_SUMMARY_INSTRUCTIONS)
        policy = pi_durable.durable_options({"options": {}})
        self.assertIsNone(policy["summary_instructions"])
        policy = pi_durable.durable_options({"options": {"compaction_summary_instructions": "Custom."}})
        self.assertEqual(policy["summary_instructions"], "Custom.")
        for bad in ("x" * 4001, 123, None):
            with self.assertRaises(ConfigError):
                pi_durable.durable_options({"options": {"compaction_summary_instructions": bad}})

    def test_pi_live_and_durable_identity_keep_store(self):
        from mizu.engine_config import session_record
        profile = self._profile("pi")
        role = self.config.roles["worker"]
        before = effective(self.config, role, profile)
        path_before, _ = session_record(self.context(), profile, before)
        key_before = path_before.parent.name
        self.config.profiles[profile]["options"] = {
            **before["options"], "compaction_summary_instructions": "Custom focus."}
        after = effective(self.config, role, profile)
        path_after, _ = session_record(self.context(), profile, after)
        self.assertEqual(path_after.parent.name, key_before)
        self.assertNotIn("compaction_summary_instructions", conversation_settings(after)["options"])
        base = {"engine": "pi-durable", "options": {}}
        changed = {"engine": "pi-durable", "options": {"compaction_summary_instructions": "Custom."}}
        self.assertEqual(durable_session_identity(base), durable_session_identity(changed))

    def test_grant_binds_instructions(self):
        role = self.config.roles["worker"]
        model = {"provider": "p", "model": "m"}
        base = pi_durable.grant_for({"options": {}}, role, model, self.project.goal)
        changed = pi_durable.grant_for(
            {"options": {"compaction_summary_instructions": "Custom."}}, role, model, self.project.goal)
        self.assertNotEqual(base, changed)

    def test_durable_effective_config_carries_instructions(self):
        import types
        from pathlib import Path
        from unittest import mock
        profile = self._profile("pi-durable")
        driver = pi_durable.PiDurableDriver(self.config)
        context = self.context()
        context.handle("_hello", {})
        context.handle("_budget", {"sequence": 1})
        context.handle("finish", {"outcome": "wait", "summary": "s", "state": "n", "next_step": "Continue the work"})
        reported = {"durable_result": True, "status": "done", "finish_called": True,
                    "requests": 1, "usage": {"input": 1, "output": 1}}
        fake = types.SimpleNamespace(reason="exited", exit_code=0,
                                     stdout=json.dumps(reported), stderr="")
        settings = effective(self.config, context.role, profile)
        model = self.config.model(profile)
        with mock.patch.object(pi_durable, "Bridge") as bridge_cls, \
                mock.patch.object(pi_durable, "run", return_value=fake):
            bridge_cls.return_value.__enter__.return_value.config_file = str(
                context.run_dir / "bridge.json")
            driver._run_once(context, settings, model, "hello", profile,
                             "run-key", Path("/tmp/store.sqlite"))
        written = json.loads((context.run_dir / "pi-durable-effective.json").read_text())
        self.assertEqual(written["compactionSummaryInstructions"], DEFAULT_COMPACTION_SUMMARY_INSTRUCTIONS)
        self.config.profiles[profile]["options"] = {"compaction_summary_instructions": "Custom focus."}
        role = replace(context.role, compaction_summary_instructions="")
        settings = effective(self.config, role, profile)
        context2 = self.context()
        context2.handle("_hello", {})
        context2.handle("_budget", {"sequence": 1})
        context2.handle("finish", {"outcome": "wait", "summary": "s", "state": "n", "next_step": "Continue the work"})
        with mock.patch.object(pi_durable, "Bridge") as bridge_cls, \
                mock.patch.object(pi_durable, "run", return_value=fake):
            bridge_cls.return_value.__enter__.return_value.config_file = str(
                context2.run_dir / "bridge.json")
            driver._run_once(context2, settings, model, "hello", profile,
                             "run-key", Path("/tmp/store.sqlite"))
        written2 = json.loads((context2.run_dir / "pi-durable-effective.json").read_text())
        self.assertEqual(written2["compactionSummaryInstructions"], "")


if __name__ == "__main__":
    unittest.main()
