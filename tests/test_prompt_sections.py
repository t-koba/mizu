"""A role receives the optional prompt sections its capabilities can use."""
import dataclasses
import json
from unittest.mock import patch

from support import Fixture
from mizu.errors import ConfigError
from mizu.unit_prompts import prompt_for, prompt_delta_for

WORK = ("work_items_read", "work_items_create", "work_items_transition",
        "work_items_reopen", "work_order")


class PromptSectionTests(Fixture):
    def judge(self, **extra):
        ctx = self.context("reviewer")
        caps = tuple(c for c in ctx.role.capabilities if c not in WORK + ("submit_insight", "decide")) + ("check_job",)
        ctx.role = dataclasses.replace(ctx.role, capabilities=caps, **extra)
        return ctx

    def keys(self, ctx, builder=prompt_for):
        return set(json.loads(builder(ctx)))

    def test_role_without_work_capability_gets_no_work_inventory(self):
        ctx = self.judge()
        keys = self.keys(ctx)
        self.assertNotIn("open_work_items", keys)
        self.assertNotIn("ready_work", keys)
        self.assertIn("check_jobs", keys)  # check_job is held
        self.assertNotIn("open_work_items", self.keys(ctx, prompt_delta_for))
        with_inventory = self.context("reviewer")
        full = len(prompt_for(with_inventory))
        self.assertLess(len(prompt_for(ctx)), full)

    def test_retired_grants_do_not_enable_work_projections(self):
        retired = ("work_items_legacy_read", "work_items_reconcile")
        ctx = self.judge()
        ctx.role = dataclasses.replace(ctx.role, capabilities=("finish", *retired))
        for builder in (prompt_for, prompt_delta_for):
            self.assertTrue({"open_work_items", "ready_work"}.isdisjoint(self.keys(ctx, builder)))

    def test_override_restores_inventory(self):
        restored = self.judge(context_include=("open_work_items", "ready_work"))
        self.assertLessEqual({"open_work_items", "ready_work"}, self.keys(restored))

    def test_hidden_sections_are_not_read_or_credited(self):
        from mizu import check_jobs, queue_facts
        from mizu_development.work_queue_store import QueueWorkStore
        ctx = self.judge(context_exclude=("check_jobs", "queues"))
        with patch.object(QueueWorkStore, "page_open", side_effect=AssertionError("hidden inventory")), \
                patch.object(check_jobs, "prompt_projection", wraps=check_jobs.prompt_projection) as checks, \
                patch.object(queue_facts, "operator_messages", wraps=queue_facts.operator_messages) as previews:
            for builder in (prompt_for, prompt_delta_for):
                keys = self.keys(ctx, builder)
                self.assertTrue(keys.isdisjoint({"check_jobs", "shared_checks", "check_continuation",
                                                 "check_discovery", "queues", "operator_messages"}))
                self.assertEqual(ctx.prompt_row_fingerprints,
                                 {"check_jobs": {}, "shared_checks": {}, "open_work_items": {}})
            self.assertEqual((checks.call_count, previews.call_count), (0, 0))

    def test_ci_is_opt_in_for_every_role_and_both_builders(self):
        for role in self.config.roles:
            for builder, args in ((prompt_for, ()), (prompt_delta_for, ())):
                with self.subTest(role=role, builder=builder.__name__):
                    ctx = self.context(role)
                    ctx.config = dataclasses.replace(
                        ctx.config, vcs={**ctx.config.vcs, "ci_branch": "main"})
                    default = json.loads(builder(ctx, *args))
                    expected_branch = "main" if "vcs_read" in ctx.role.capabilities else None
                    self.assertEqual(default["ci_branch"], expected_branch)
                    self.assertNotIn("ci_summary", default)
                    self.assertIn("external_check_wake", default)
                    ctx.role = dataclasses.replace(ctx.role, context_include=("ci",))
                    included = json.loads(builder(ctx, *args))
                    self.assertEqual(included["ci_branch"], expected_branch)
                    self.assertIn("ci_summary", included)
                    self.assertEqual(included["external_check_wake"], default["external_check_wake"])

    def test_load_reads_the_role_table(self):
        from mizu.config import load
        path = self.root / "config" / "sections.toml"
        text = self.file.read_text().replace(
            "[roles.reviewer]\n", '[roles.reviewer]\ncontext_sections = { include = ["ready_work"], exclude = ["check_jobs"] }\n', 1)
        path.write_text(text)
        role = load(path).roles["reviewer"]
        self.assertEqual((role.context_include, role.context_exclude), (("ready_work",), ("check_jobs",)))
        path.write_text(text.replace('"ready_work"', '"bogus"'))
        with self.assertRaises(ConfigError):
            load(path)
