"""Per-role work-item wait-kind narrowing: config, listing and invocation."""

import dataclasses

from support import Fixture
from mizu.config import load
from mizu.errors import ConfigError, Denied
from mizu.protocol import tool_definitions
from mizu_development.waits import KINDS


class AllowedWaitKindsConfigTests(Fixture):
    def test_absent_allows_every_supported_kind(self):
        self.assertIsNone(self.config.roles["worker"].allowed_wait_kinds)

    def test_validation(self):
        original = self.file.read_text()
        cases = (
            ('["code_change", "object_resolved"]', ("code_change", "object_resolved"), True),
            ('["code_change"]', ("code_change",), True),
            ('["ci", "publication_ci", "proposal_merged", "queue_reply"]',
             ("ci", "publication_ci", "proposal_merged", "queue_reply"), True),
            ('["bogus"]', None, False),
            ('["code_change", "code_change"]', None, False),
            ('["code_change", "bogus"]', None, False),
            ('[]', None, False),
            ('"code_change"', None, False),
            ('[1]', None, False),
        )
        for value, expected, ok in cases:
            with self.subTest(value=value):
                self.file.write_text(original.replace(
                    "[roles.worker]", f"[roles.worker]\nallowed_wait_kinds = {value}"))
                if ok:
                    self.assertEqual(load(self.file).roles["worker"].allowed_wait_kinds,
                                     expected)
                else:
                    with self.assertRaises(ConfigError):
                        load(self.file)


class AllowedWaitKindsListingTests(Fixture):
    def _kinds(self, role):
        tools = {t["operation"]: t for t in tool_definitions(
            role.capabilities, role=role, config=self.config)}
        return tools["work_items_transition"]["inputSchema"]["properties"]["wait"][
            "properties"]["kind"]["enum"]

    def test_default_listing_offers_every_supported_kind(self):
        self.assertEqual(self._kinds(self.config.roles["worker"]), list(KINDS))

    def test_narrowed_listing_reflects_subset_only(self):
        role = dataclasses.replace(self.config.roles["worker"],
                                   allowed_wait_kinds=("code_change", "object_resolved"))
        self.assertEqual(self._kinds(role), ["code_change", "object_resolved"])
        # A listing never lends out configuration state.
        listed = role.allowed_wait_kinds
        self._kinds(role).append("ci")
        self.assertEqual(role.allowed_wait_kinds, listed)

    def test_narrowing_never_widens_and_leaves_other_tools_alone(self):
        role = dataclasses.replace(
            self.config.roles["worker"],
            allowed_wait_kinds=("code_change", "bogus", "object_resolved"))
        self.assertEqual(self._kinds(role), ["code_change", "object_resolved"])
        default = self.config.roles["worker"]
        before = {t["operation"]: t for t in tool_definitions(
            default.capabilities, role=default, config=self.config)}
        after = {t["operation"]: t for t in tool_definitions(
            role.capabilities, role=role, config=self.config)}
        for operation in before:
            if operation != "work_items_transition":
                self.assertEqual(after[operation]["inputSchema"],
                                 before[operation]["inputSchema"])


class AllowedWaitKindsInvocationTests(Fixture):
    def _item(self):
        return self.project.work_items.create(
            idempotency_key="narrowed-wait", title="Narrowed wait",
            actor="worker")["record"]["work_item"]

    def _transition(self, ctx, item, wait):
        return ctx.handle("work_items_transition", {
            "id": item["id"], "expected_rev": item["rev"],
            "status": "blocked", "wait": wait})

    def test_disallowed_kind_refused_without_state_change(self):
        item = self._item()
        ctx = self.context("worker")
        ctx.role = dataclasses.replace(ctx.role, allowed_wait_kinds=("object_resolved",))
        narrowed = {t["operation"]: t for t in tool_definitions(
            ctx.role.capabilities, role=ctx.role, config=self.config)}
        wait_schema = narrowed["work_items_transition"]["inputSchema"]["properties"]["wait"]
        self.assertEqual(wait_schema["properties"]["kind"]["enum"], ["object_resolved"])
        for call in (ctx.handle, ctx.dispatch):
            with self.subTest(call=call.__name__):
                with self.assertRaisesRegex(Denied, "allowed_wait_kinds"):
                    call("work_items_transition", {
                        "id": item["id"], "expected_rev": item["rev"],
                        "status": "blocked", "wait": {"kind": "code_change"}})
                self.assertEqual(self.project.work_items.get(item["id"]), item)

    def test_allowed_kind_proceeds_unchanged(self):
        for allowed in (None, ("code_change",), ("code_change", "object_resolved")):
            with self.subTest(allowed=allowed):
                item = self.project.work_items.create(
                    idempotency_key=f"wait-{allowed}", title="Wait",
                    actor="worker")["record"]["work_item"]
                ctx = self.context("worker")
                if allowed is not None:
                    ctx.role = dataclasses.replace(ctx.role, allowed_wait_kinds=allowed)
                blocked = self._transition(ctx, item, {"kind": "code_change"})
                self.assertEqual(blocked["wait"]["kind"], "code_change")
                self.assertEqual(blocked["rev"], item["rev"] + 1)
