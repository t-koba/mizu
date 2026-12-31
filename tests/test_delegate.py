"""Delegation: one-shot implementation children in the caller's live workspace."""
import dataclasses
import json
import unittest
from unittest.mock import patch
from support import Fixture, ScriptDriver
from mizu import queue_facts
from mizu.errors import (AuthorityGrantMismatch, Cancelled, ConfigError, Denied,
                         DeadlineWrapUp, DrainYieldExceeded, InfraExceeded, LimitExceeded,
                         ModelFailure, RequestYieldExceeded, RunDeadlineExceeded,
                         ToolYieldExceeded)
from mizu.admission import role_exclusion
from mizu.drivers import admit_invocation
from mizu.kernel import parse_queues
from mizu.run_health import read_health
from mizu.fs import held, lock, read_json, write_json
from mizu.protocol import tool_definitions
from mizu.runtime import Engine


def _configured(fixture):
    roles = dict(fixture.config.roles)
    worker = roles["worker"]
    roles["worker"] = dataclasses.replace(
        worker, capabilities=tuple([*worker.capabilities, "delegate"]))
    searcher = roles["searcher"]
    roles["helper"] = dataclasses.replace(
        searcher, name="helper", child_modes=("delegate",), capabilities=("files", "read", "finish"))
    return dataclasses.replace(fixture.config, roles=roles)


def _queue_child_config(fixture):
    config = _configured(fixture)
    roles = dict(config.roles)

    def grant(role, *capabilities):
        return dataclasses.replace(
            role, capabilities=tuple(dict.fromkeys((*role.capabilities, *capabilities))))

    worker = roles["worker"]
    roles["worker"] = dataclasses.replace(
        grant(worker, "delegate", "consult"),
        child_modes=tuple(dict.fromkeys((*worker.child_modes, "delegate", "consult"))))
    for name in ("helper", "consult"):
        roles[name] = grant(roles[name], "queues")
        # Model a deployment that explicitly permits queue grants in
        # children without widening the shipped deployment policy.
        object.__setattr__(roles[name], "child_reads", roles[name].child_reads | {"queues"})
    queues = parse_queues({"notes": {
        "write": ["host"], "read": ["role:helper", "role:consult", "host"],
        "wake": ["role:helper", "role:consult"],
        "schema": {"title": {"type": "string", "max": 80, "required": True}},
    }})
    return dataclasses.replace(config, roles=roles, queues=queues)


class _AdmitDriver:
    """A driver shaped like the Claude and Codex adapters.

    Those adapters admit the invocation through the shared admission path
    and do not seal on their own, so the boundary under test is the one
    every engine crosses after a turn.
    """

    requires_sandbox = False

    def __init__(self, callback=None):
        self.callback = callback

    def execute(self, context, prompt, profile=None):
        admit_invocation(context, unit="query")
        if self.callback:
            self.callback(context, prompt, profile)
        # The adapters end their request when the turn ends; the double does
        # the same, so a turn does not leave a request deadline behind.
        context.clear_request_deadlines()
        return {"requests": context.request_count, "profile": profile or context.role.profile}


class _PollDriver:
    """A driver shaped like the Pi engine's transport poll.

    The Pi engine admits each provider request behind a bridge and then
    polls the transport between requests, so a child can meet the drain
    at that poll rather than at an admission.
    """

    requires_sandbox = False

    def __init__(self, callback=None):
        self.callback = callback
        self.admissions = {}

    def execute(self, context, prompt, profile=None):
        role = context.role.name
        self.admissions[role] = self.admissions.get(role, 0) + 1
        admit_invocation(context, unit="query")
        if self.callback:
            self.callback(context, prompt, profile)
        # The request finished, so the engine polls the transport again.
        context.clear_request_deadlines()
        context.check_deadlines(wrap_up=True)
        return {"requests": context.request_count, "profile": profile or context.role.profile}


class DelegateTests(Fixture):
    def test_delegated_child_cannot_leave_role_owned_check_jobs(self):
        from mizu import check_jobs

        config = _configured(self)
        roles = dict(config.roles)
        original = ("files", "read", "exec", "check_job", "consult", "finish")
        roles["helper"] = dataclasses.replace(roles["helper"], capabilities=original)
        config = dataclasses.replace(config, roles=roles)
        configured_capabilities = config.roles["helper"].capabilities
        seen = {}

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                result = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "Check delegated grants"})
                self.assertNotIn("check_jobs", result)
                ctx.handle("finish", {"outcome": "continue", "summary": "Root sealed",
                                      "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
                return
            seen["capabilities"] = ctx.role.capabilities
            seen["tools"] = ctx.driver_capabilities
            with self.assertRaises(Denied):
                ctx.handle("check_job", {"action": "start", "script": "true"})
            with self.assertRaises(Denied):
                check_jobs.submit(ctx, "true", kind="exec")
            ctx.handle("finish", {"summary": "Child sealed"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(config.roles["helper"].capabilities, configured_capabilities)
        self.assertIn("exec", seen["capabilities"])
        self.assertNotIn("check_job", seen["capabilities"])
        self.assertEqual(set(configured_capabilities) - set(seen["capabilities"]), {"check_job", "consult"})
        self.assertEqual(set(configured_capabilities) - set(seen["tools"]), {"check_job", "consult"})
        self.assertFalse(check_jobs.pending(self.project, "helper"))

    def test_ephemeral_children_read_queues_without_consuming_root_wakes(self):
        config = _queue_child_config(self)
        self.config = config
        self.replace_project(config)

        listed = self.project.kernel_queues.append("notes", {"title": "listed"}, "host")
        direct = self.project.kernel_queues.append("notes", {"title": "direct"}, "host")
        target = self.project.kernel_queues.append("notes", {"title": "target"}, "host")
        referrer = self.project.kernel_queues.append(
            "notes", {"title": "referrer"}, "host", refs=[target["id"]])
        child_health = {name: read_health(self.project, name) for name in ("helper", "consult")}
        seen = {}

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                root_health = read_health(self.project, "worker")
                ctx.handle("child", {"mode": "delegate", "roles": ["helper"],
                                      "request": "Read granted queue messages"})
                self.assertEqual(read_health(self.project, "worker"), root_health)
                ctx.handle("child", {"mode": "consult", "roles": ["consult"],
                                      "request": "Read granted queue messages"})
                self.assertEqual(read_health(self.project, "worker"), root_health)
                ctx.handle("finish", {"outcome": "wait", "summary": "Children read queues",
                                      "state": "Checked", "next_step": "Continue the work", "wait_seconds": 1})
                return
            self.assertTrue(ctx.ephemeral)
            if ctx.role.name == "helper":
                page = ctx.handle("queue_read", {"queue": "notes", "limit": 1})
                message = ctx.handle("message_read", {"id": direct["id"]})
                refs = ctx.handle("message_refs", {"id": target["id"], "direction": "to"})
                seen["helper"] = [page["messages"][0]["body"]["title"],
                                  message["body"]["title"], refs["messages"][0]["body"]["title"]]
            else:
                page = ctx.handle("queue_read", {"queue": "notes", "limit": 1})
                seen["consult"] = [page["messages"][0]["body"]["title"]]
            ctx.handle("finish", {"summary": "Child read queues"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(seen, {"helper": ["listed", "direct", "referrer"],
                                "consult": ["listed"]})
        self.assertEqual({name: read_health(self.project, name) for name in child_health}, child_health)
        for role, message in (("helper", listed), ("helper", direct),
                              ("helper", referrer), ("consult", listed)):
            self.assertFalse(self.project.kernel_queues.delivered(
                "notes", message["seq"], f"role:{role}"))
        self.assertTrue(queue_facts.due(self.project, "helper"))
        self.assertTrue(queue_facts.due(self.project, "consult"))

    def test_failed_child_queue_read_leaves_root_wake_pending(self):
        config = _queue_child_config(self)
        self.config = config
        self.replace_project(config)
        message = self.project.kernel_queues.append("notes", {"title": "recover me"}, "host")
        self.assertTrue(queue_facts.due(self.project, "helper"))
        child_health = read_health(self.project, "helper")
        root_health = {}

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                root_health.update(read_health(self.project, "worker"))
                result = ctx.handle("child", {"mode": "delegate", "roles": ["helper"],
                                               "request": "Read then fail"})
                self.assertEqual(result["status"], "interrupted")
                self.assertTrue(queue_facts.due(self.project, "helper"))
                self.assertFalse(self.project.kernel_queues.delivered(
                    "notes", message["seq"], "role:helper"))
                self.assertEqual(read_health(self.project, "worker"), root_health)
                ctx.handle("finish", {"outcome": "wait", "summary": "Root sealed",
                                      "state": "Checked", "next_step": "Continue the work", "wait_seconds": 1})
                return
            ctx.handle("queue_read", {"queue": "notes", "limit": 1})
            raise RuntimeError("child stopped after queue read")

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertTrue(queue_facts.due(self.project, "helper"))
        self.assertFalse(self.project.kernel_queues.delivered(
            "notes", message["seq"], "role:helper"))
        self.assertEqual(read_health(self.project, "helper"), child_health)

    def test_children_inherit_parent_charter_after_operator_goal_changes(self):
        from mizu.config import system_context_text
        from mizu.fs import digest
        config = _configured(self)
        pinned = self.project.goal
        observed = []
        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                (self.project.root / "PROJECT.md").write_text("New live operator charter")
                for operation, args in (
                    ("consult", {"roles": ["consult"], "request": "Check the charter"}),
                    ("delegate", {"roles": ["helper"], "request": "Check the charter"}),
                ):
                    ctx.handle("child", {"mode": operation, **args})
                ctx.handle("finish", {"outcome": "wait", "summary": "Children checked", "state": "Checked", "next_step": "Continue the work", "wait_seconds": 1})
            else:
                decoded = json.JSONDecoder().raw_decode(prompt)[0]
                self.assertEqual(decoded["unit_tool_surface"]["tools"],
                                 [tool["name"] for tool in tool_definitions(ctx.role.capabilities)])
                self.assertNotIn("mizu_child", decoded["unit_tool_surface"]["tools"])
                self.assertNotIn("mizu_exec", decoded["unit_tool_surface"]["tools"])
                # Child roles never inherit the caller's join capabilities;
                # consultation and delegation stay with the admitted caller.
                self.assertNotIn("consult", ctx.role.capabilities)
                self.assertNotIn("delegate", ctx.role.capabilities)
                self.assertEqual(ctx.goal, pinned)
                self.assertEqual(ctx.goal_digest, digest(pinned.encode()))
                self.assertTrue(system_context_text(ctx.role, ctx.goal).endswith(pinned))
                # A consultation prompt appends its Request after the opening
                # JSON; the first decoded value is still the pinned charter.
                self.assertNotIn("goal", decoded)
                self.assertEqual(decoded["goal_digest"], ctx.goal_digest)
                observed.append(ctx.role.name)
                ctx.handle("finish", {"outcome": "wait", "summary": "Pinned charter", "state": "Checked", "next_step": "Continue the work", "wait_seconds": 1})
        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(observed, ["consult", "helper"])

    def test_delegation_completes_in_live_workspace(self):
        config = _configured(self)
        marker = self.project.workspace / "delegate-marker.txt"
        marker.write_text("live")
        child_spend = {}

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                child_spend["parent"] = ctx
                response = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "List the workspace"})
                child_spend["requests"] = ctx.request_count
                child_spend["tools"] = ctx.tool_count
                ctx.handle("finish", {"outcome": "continue",
                                      "summary": "child said: " + response["answer"],
                                      "next_step": 'verify.', "state": "Now: delegated.\nNext: verify.\nTasks: none\nBlocking: none"})
            else:
                parent = child_spend["parent"]
                self.assertIs(ctx._spend, parent._spend)
                self.assertEqual(parent.request_count, ctx.request_count)
                listing = ctx.handle("files", {"limit": 100, "offset": 0})
                names = list(listing["files"])
                assert "delegate-marker.txt" in names, names
                child_spend["child_requests"] = ctx.request_count
                child_spend["child_tools"] = ctx.tool_count
                self.assertEqual(parent.tool_count, ctx.tool_count)
                ctx.handle("finish", {"summary": "child saw marker"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertIn("child saw marker", result["finish"]["summary"])
        # The child's spend counted against the caller's unit. The tool
        # total includes the child's finish seal, recorded after the
        # child's own count was read.
        self.assertEqual(child_spend["requests"], child_spend["child_requests"])
        self.assertEqual(child_spend["tools"], child_spend["child_tools"] + 1)
        self.assertGreater(child_spend["requests"], 1)
        runs = self.project.root / "runs"
        child_runs = [d for d in runs.iterdir()
                      if d.is_dir() and (d / "child.json").is_file()]
        self.assertEqual(len(child_runs), 1)
        started = read_json(child_runs[0] / "started.json")
        self.assertEqual(started["workspace"], str(self.project.workspace))
        self.assertFalse((child_runs[0] / "input").exists())
        dispatch = read_json(child_runs[0] / "dispatch-attempts.json")["attempts"][0]
        self.assertEqual(dispatch["parent_run"], result["run"])
        self.assertEqual(dispatch["class"], "delegate")
        self.assertEqual(dispatch["role"], "helper")
        self.assertEqual(dispatch["usage"]["status"], "unknown")
        self.assertIsNone(dispatch["usage"]["cache_read_tokens"])
        delegation = read_json(child_runs[0] / "child.json")
        self.assertEqual(delegation["answer"], "child saw marker")
        self.assertEqual(delegation["activity"]["schema"], 1)
        self.assertGreaterEqual(delegation["activity"]["elapsed_seconds"], 0.0)
        parent_records = list((runs / result["run"] / "children").glob("*.json"))
        self.assertEqual(len(parent_records), 1)

    def test_delegated_overspend_coerces_parent_seal(self):
        config = _configured(self)
        roles = dict(config.roles)
        roles["worker"] = dataclasses.replace(roles["worker"], requests_per_run=2)
        config = dataclasses.replace(config, roles=roles)
        seen = {}

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                if ctx.wrap_up_attempted:
                    seen["root_requests"] = ctx.wrap_up_requests
                    ctx.handle("finish", {"outcome": "continue", "summary": "parent seals",
                                          "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
                    return
                seen["response"] = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "spend"})
                seen["bound"] = ctx.bound_hit
                seen["child_requests"] = ctx.delegated_wrap_up_requests
                # Child used its full share; the root retains one request.
                ctx.handle("_budget", {"sequence": 2})
                seen["root_requests"] = ctx.wrap_up_requests
                ctx.handle("finish", {"outcome": "continue", "summary": "parent seals",
                                      "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
            else:
                # ScriptDriver's request reaches the normal cap; these two
                # admitted requests use the delegated-child share.
                ctx.handle("_budget", {"sequence": 2})
                seen["child_bound"] = ctx.bound_hit
                ctx.handle("finish", {"summary": "child seals"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(seen["response"]["status"], "bounded")
        self.assertEqual(seen["response"]["bound"], "requests")
        stored = read_json(self.project.root / "runs" / seen["response"]["run"] / "child.json")
        self.assertEqual(stored["status"], "bounded")
        self.assertEqual(stored["bound"], "requests")
        self.assertEqual(seen["child_bound"], "requests")
        self.assertEqual(seen["bound"], "requests")
        self.assertEqual(seen["child_requests"], config.limits.delegate_wrap_up_requests)
        self.assertEqual(seen["root_requests"], 1)
        self.assertEqual(result["finish"]["outcome"], "bounded")

    def test_child_deadline_aggregate_share_preserves_root_request(self):
        config = _configured(self)
        roles = dict(config.roles)
        roles["worker"] = dataclasses.replace(roles["worker"], requests_per_run=6)
        config = dataclasses.replace(config, roles=roles)
        seen = {"children": 0, "pool_exhausted": False}

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                if ctx.wrap_up_attempted:
                    seen["root_requests_after_seal_request"] = ctx.wrap_up_requests
                    ctx.handle("finish", {"outcome": "continue", "summary": "root sealed",
                                          "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
                    return
                responses = [ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": str(i)})
                             for i in range(3)]
                for response in responses:
                    self.assertEqual(response["status"], "bounded")
                    self.assertEqual(response["bound"], "deadline")
                seen["parent_bound"] = ctx.bound_hit
                seen["child_requests"] = ctx.delegated_wrap_up_requests
                seen["root_requests_before_seal"] = ctx.wrap_up_requests
                # The exhausted child share leaves the third child bounded;
                # it cannot consume the root's separate sealing allowance.
                seen["third_status"] = responses[2].get("status", "completed")
                seen["pool_exhausted"] = seen["third_status"] == "bounded"
                ctx.handle("_budget", {"sequence": 2})
                seen["root_requests_after_seal_request"] = ctx.wrap_up_requests
                ctx.handle("finish", {"outcome": "continue", "summary": "root sealed",
                                      "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
            else:
                if ctx.execution_attempt == 0:
                    seen["children"] += 1
                    ctx.bound_hit = "deadline"  # Child-local deadline only.
                    # The normal invocation yields; Engine's separate
                    # reduced-grant attempt spends the child's shared reserve.
                    ctx.handle("_budget", {"sequence": 2})
                ctx.handle("finish", {"summary": "child bounded"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(seen["children"], 3)
        self.assertTrue(seen["pool_exhausted"])
        self.assertEqual(seen["third_status"], "bounded")
        self.assertIsNone(seen["parent_bound"])
        self.assertEqual(seen["child_requests"], config.limits.delegate_wrap_up_requests)
        self.assertEqual(seen["root_requests_before_seal"], 0)
        self.assertEqual(seen["root_requests_after_seal_request"], 1)
        self.assertEqual(result["finish"]["outcome"], "bounded")

    def test_tool_bound_child_leaves_root_finish_tool(self):
        self._tool_bound_child_leaves_root_finish_tool(exhaust=False)

    def test_exhausted_tool_bound_child_leaves_root_finish_tool(self):
        self._tool_bound_child_leaves_root_finish_tool(exhaust=True)

    def _tool_bound_child_leaves_root_finish_tool(self, *, exhaust):
        config = _configured(self)
        roles = dict(config.roles)
        roles["worker"] = dataclasses.replace(roles["worker"], tools_per_run=2)
        roles["helper"] = dataclasses.replace(
            roles["helper"], capabilities=tuple([*roles["helper"].capabilities, "research"]))
        config = dataclasses.replace(config, roles=roles)
        seen = {}

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                seen["response"] = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "spend tools"})
                self.assertIsNone(ctx.tool_admission_exception)
                self.assertIsNone(ctx.admission_exception)
                self.assertIsNone(ctx.admission_error)
                self.assertFalse(ctx.admission_wait)
                seen["bound"] = ctx.bound_hit
                seen["child_tools"] = ctx.delegated_wrap_up_tools
                ctx.handle("finish", {"outcome": "continue", "summary": "root seals",
                                      "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
                seen["root_tools"] = ctx.wrap_up_tools
            else:
                if not ctx.wrap_up_attempted:
                    ctx.handle("files", {"limit": 1, "offset": 0})
                    with self.assertRaises(LimitExceeded):
                        ctx.handle("read", {})
                    # Model the adapter's initial tool-bound yield, so the
                    # reserve is spent only by Engine's reduced-grant turn.
                    if exhaust:
                        raise DeadlineWrapUp(ctx._bound_message())
                dispatch = ctx.dispatch
                ctx.dispatch = lambda operation, arguments: ({} if operation == "research"
                                                             else dispatch(operation, arguments))
                for _ in range(config.limits.delegate_wrap_up_tools - (0 if exhaust else 1)):
                    ctx.handle("research", {"state": "{}", "expected_generation": 0})
                ctx.handle("finish", {"summary": "child seals"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(seen["response"]["status"], "bounded")
        self.assertEqual(seen["response"]["bound"], "tools")
        self.assertEqual(seen["bound"], "tools")
        self.assertEqual(seen["child_tools"], config.limits.delegate_wrap_up_tools)
        self.assertEqual(seen["root_tools"], 1)
        self.assertEqual(result["finish"]["outcome"], "bounded")

    def test_root_fallback_notice_uses_residual_after_child_spend(self):
        config = _configured(self)
        roles = dict(config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], requests_per_run=2, tools_per_run=1)
        config = dataclasses.replace(config, roles=roles)
        seen = {}

        def callback(ctx, prompt, profile):
            if ctx.role.name != "worker":
                ctx.handle("_budget", {"sequence": 2})
                ctx.handle("finish", {"summary": "child sealed"})
                return
            if ctx.execution_attempt == 1:
                ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "use child allowance"})
                self.assertEqual(ctx.delegated_wrap_up_requests, 2)
                self.assertEqual(ctx.delegated_wrap_up_tools, 1)
                raise LimitExceeded("exercise ordinary root fallback")
            seen["notice"] = prompt
            ctx.handle("finish", {"outcome": "continue", "summary": "root sealed",
                                  "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["finish"]["outcome"], "bounded", (seen, result["finish"]))
        self.assertIn("1 requests and 4 wrap-up tools left", seen["notice"])
        self.assertNotIn("3 requests and 5 wrap-up tools left", seen["notice"])

    def test_child_authority_is_limited_by_mode_and_borrowed_workspace(self):
        from mizu.config import ISOLATED_CHILD, LIVE_CHILD
        config = _configured(self)
        helper = config.roles["helper"]
        reads = ("files", "read", "research_read", "vcs_read")
        for mode in (ISOLATED_CHILD, LIVE_CHILD):
            mode.check_authority(dataclasses.replace(helper, capabilities=reads))
            for grant in ("review_verdict", "work_items_create", "work_items_transition", "work_items_reopen",
                          "work_order", "queues", "vcs_publish", "vcs_dispose", "vcs_retire", "vcs_request",
                          "delegate", "delegate_join", "unclassified"):
                with self.assertRaises(ConfigError, msg=grant):
                    mode.check_authority(dataclasses.replace(helper, capabilities=(*reads, grant)))
        for grant in ("research", "driver_tools", "materialize", "sync", "edit", "verify", "exec", "check_job"):
            with self.assertRaises(ConfigError, msg=grant):
                ISOLATED_CHILD.check_authority(dataclasses.replace(helper, capabilities=(*reads, grant)))
        configured = dataclasses.replace(helper, workspace="write", capabilities=(
            *reads, "driver_tools", "sync", "edit", "verify", "check_job", "consult"))
        config = dataclasses.replace(config, roles={**config.roles, "helper": configured})
        for workspace in ("read", "none", "write"):
            caller = dataclasses.replace(config.roles["worker"], workspace=workspace)
            child = LIVE_CHILD.target(config, caller, "helper")
            expected = {*reads, "driver_tools", "finish"}
            if workspace == "write":
                expected.update(("sync", "edit", "verify"))
            self.assertEqual(set(child.capabilities), expected)

    def test_self_unknown_and_missing_role(self):
        config = _configured(self)

        def callback(ctx, prompt, profile):
            raise AssertionError("must not dispatch")

        ctx = self.context("worker")
        ctx.config = config
        ctx.role = config.roles["worker"]
        engine = Engine(config, driver=ScriptDriver(callback))
        with self.assertRaises(Denied):
            engine.request_child(ctx, "delegate", {"roles": ["worker"], "request": "t"})
        with self.assertRaises(ConfigError):
            engine.request_child(ctx, "delegate", {"roles": ["ghost"], "request": "t"})
        with self.assertRaises(Denied):
            engine.request_child(ctx, "delegate", {"request": "t"})
        with self.assertRaises(Denied):
            engine.request_child(ctx, "delegate", {"roles": ["helper"], "request": "  "})

    def test_configured_default_delegation_uses_admitted_caller(self):
        config = _configured(self)
        config.roles["reporter"] = dataclasses.replace(config.roles["reporter"], child_defaults={"delegate": "helper"})
        driver = ScriptDriver()
        record = self.admitted_call(Engine(config, driver=driver), "delegate", {"request": "t"})
        self.assertEqual(record["role"], "helper")
        self.assertIn("answer", record)
        self.assertEqual(len(driver.calls), 1)

    def test_nested_delegation_is_disabled(self):
        config = _configured(self)

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                response = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "t"})
                ctx.handle("finish", {"outcome": "continue", "summary": "child said: " + response["answer"],
                                      "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
            else:
                with self.assertRaises(Denied):
                    ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "nested"})
                ctx.handle("finish", {"summary": "nested refused"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertIn("nested refused", result["finish"]["summary"])

    def test_the_delegated_child_holds_its_role_exclusion(self):
        config = _configured(self)
        seen = {}
        exclusion = role_exclusion(self.project.root, "helper")

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                response = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "List the workspace"})
                seen["answer"] = response["answer"]
                ctx.handle("finish", {"outcome": "continue", "summary": "child ran",
                                      "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
            else:
                # The child is an invocation of its own role: it holds that
                # role's exclusion while it runs, so a sibling cleanup
                # cannot remove the containers it is using.
                seen["held"] = held(exclusion)
                ctx.handle("finish", {"summary": "child ran"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertTrue(seen["held"])
        # The exclusion is released with the child, so the role is free again.
        self.assertFalse(held(exclusion))

    def test_delegation_to_an_active_role_is_refused(self):
        config = _configured(self)
        engine = Engine(config, driver=ScriptDriver())
        with lock(role_exclusion(self.project.root, "helper"), blocking=False):
            with self.assertRaises(Denied):
                self.admitted_call(engine, "delegate", {"roles": ["helper"], "request": "t"})

    def test_a_delegated_child_stops_when_the_project_drains(self):
        config = _configured(self)
        seen = {"delegated": False}

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                if not seen["delegated"]:
                    seen["delegated"] = True
                    self.project.set_control(draining=True, reason="Operator requested project drain")
                    response = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "List the workspace"})
                    seen["response"] = response
                try:
                    ctx.handle("finish", {"outcome": "continue", "summary": "child stopped",
                                          "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
                except Denied as exc:
                    # The drain bound reached the caller too: the seal waits
                    # for the reduced-grant wrap-up the engine would drive.
                    seen["seal_refused"] = str(exc)
            else:
                ctx.handle("finish", {"summary": "child ran"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        # The child stops at its safe boundary and says so, so the draining
        # parent is not held by a child that cannot finish.
        self.assertEqual(seen["response"]["status"], "interrupted")
        self.assertIn("Drain bound refused", seen["response"]["error"])
        # The caller seals under the drain bound, and the exact outcome is
        # the drain-bound one rather than any other completion.
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["wrap_up"]["bound"], "drain")

    def test_a_delegated_child_stops_on_the_claude_style_admission_path(self):
        config = _configured(self)
        seen = {"delegated": False}

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                if not seen["delegated"]:
                    seen["delegated"] = True
                    self.project.set_control(draining=True, reason="Operator requested project drain")
                    response = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "List the workspace"})
                    seen["response"] = response
                try:
                    ctx.handle("finish", {"outcome": "continue", "summary": "child stopped",
                                          "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
                except Denied as exc:
                    seen["seal_refused"] = str(exc)
            else:
                seen["child_ran"] = True
                ctx.handle("finish", {"summary": "child ran"})

        result = Engine(config, driver=_AdmitDriver(callback)).run(self.project, "worker")
        # The same rule holds on the path the Claude and Codex adapters use:
        # the child is stopped before its first turn and reports the stop.
        self.assertEqual(seen["response"]["status"], "interrupted")
        self.assertIn("Drain bound refused", seen["response"]["error"])
        self.assertNotIn("child_ran", seen)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["wrap_up"]["bound"], "drain")

    def test_a_delegated_child_stops_on_the_pi_style_transport_poll(self):
        config = _configured(self)
        seen = {"delegated": False}
        driver = _PollDriver()

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                if not seen["delegated"]:
                    seen["delegated"] = True
                    response = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "List the workspace"})
                    seen["response"] = response
                try:
                    ctx.handle("finish", {"outcome": "continue", "summary": "child stopped",
                                          "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
                except Denied as exc:
                    seen["seal_refused"] = str(exc)
            else:
                # The drain arrives while the child is between provider
                # requests, so the transport poll is the crossing it meets.
                self.project.set_control(draining=True, reason="Operator requested project drain")

        driver.callback = callback
        result = Engine(config, driver=driver).run(self.project, "worker")
        # The same rule holds at the transport poll: the child stops there
        # and reports the interruption to its caller.
        self.assertEqual(seen["response"]["status"], "interrupted")
        self.assertIn("Drain bound refused", seen["response"]["error"])
        # The child took no wrap-up turn: a child that cannot finish is not
        # allowed to spend the caller's grant on one.
        self.assertEqual(driver.admissions.get("helper"), 1)
        # The caller seals under the drain bound, as on every other path.
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["wrap_up"]["bound"], "drain")

    def test_a_stopped_child_keeps_the_work_it_already_did(self):
        config = _configured(self)
        seen = {"delegated": False}
        marker = self.project.workspace / "child-work.txt"

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                if not seen["delegated"]:
                    seen["delegated"] = True
                    response = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "Do the work"})
                    seen["response"] = response
                try:
                    ctx.handle("finish", {"outcome": "continue", "summary": "child stopped",
                                          "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
                except Denied as exc:
                    seen["seal_refused"] = str(exc)
            else:
                # The child works in the caller's live workspace, and the
                # drain arrives while it works: the child stops at the next
                # boundary and the work it did stays.
                marker.write_text("child work")
                self.project.set_control(draining=True, reason="Operator requested project drain")

        result = Engine(config, driver=_AdmitDriver(callback)).run(self.project, "worker")
        self.assertEqual(seen["response"]["status"], "interrupted")
        self.assertIn("Drain bound refused", seen["response"]["error"])
        self.assertEqual(marker.read_text(), "child work")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["wrap_up"]["bound"], "drain")

    def test_delegation_error_returns_result(self):
        config = _configured(self)

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                response = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "t"})
                self.assertTrue(response["error_truncated"])
                self.assertLessEqual(len(response["error"].encode()), 2048)
                self.assertNotIn("activity", response)
                stored = read_json(self.project.root / "runs" / response["run"] / "error.json")
                self.assertTrue(stored["error"].endswith("tail"))
                link, = (ctx.run_dir / "children").glob("*.json")
                self.assertEqual(read_json(link)["answers"][0]["run"], response["run"])
                ctx.handle("finish", {"outcome": "continue", "summary": "child error: " + response["error"],
                                      "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
            else:
                raise RuntimeError("synthetic child failure" + "界" * 1000 + "tail")

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertIn("synthetic child failure", result["finish"]["summary"])

    def test_typed_child_failures_report_exact_bound_not_provider_text(self):
        config = _configured(self)
        for error, bound in ((ToolYieldExceeded("local"), "tools"),
                             (RequestYieldExceeded("local"), "requests"),
                             (DrainYieldExceeded("local"), "drain"),
                             (RunDeadlineExceeded("local"), "deadline"),
                             (AuthorityGrantMismatch("local"), "authority"),
                             (InfraExceeded("daily budget"), None),
                             (ModelFailure("test", message="ToolYieldExceeded"), None),
                             (Cancelled("child cancelled"), None)):
            with self.subTest(error=type(error).__name__):
                seen = {}
                def callback(ctx, *_):
                    if ctx.role.name == "helper":
                        raise error
                    seen.update(ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "probe"}))
                    ctx.handle("finish", {"outcome": "continue", "summary": "caller sealed", "next_step": 'Report the child result', "state": "Caller sealed\nNext: Report the child result"})
                result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
                self.assertEqual(result["status"], "completed")
                self.assertEqual(seen["status"], "bounded" if bound else "interrupted")
                self.assertEqual(seen.get("bound"), bound)
                stored = read_json(self.project.root / "runs" / seen["run"] / "error.json")
                self.assertEqual(stored["status"], seen["status"])
                self.assertEqual(stored.get("bound"), bound)

    def test_child_admission_refusal_does_not_mask_later_parent_provider_failure(self):
        config = _configured(self)
        for refusal in (InfraExceeded("child daily budget"), Denied("child admission")):
            with self.subTest(refusal=type(refusal).__name__):
                fault = ModelFailure("test-provider", message="independent provider fault")
                seen = {}
                def callback(ctx, *_):
                    if ctx.role.name == "helper":
                        with patch("mizu.runtime.Budget.take", side_effect=refusal):
                            ctx.handle("_budget", {"sequence": 2})
                    seen.update(ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "probe"}))
                    self.assertFalse(ctx.admission_wait)
                    self.assertIsNone(ctx.admission_error)
                    self.assertIsNone(ctx.admission_exception)
                    self.assertIsNone(ctx.tool_admission_exception)
                    raise fault
                with self.assertRaises(ModelFailure) as raised:
                    Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
                self.assertIs(raised.exception, fault)
                self.assertEqual(seen["status"], "interrupted")
                self.assertEqual(seen["error"], str(refusal))

    def test_parent_admission_refusal_after_child_still_has_host_identity(self):
        config = _configured(self)
        refusal = InfraExceeded("parent daily budget")
        def callback(ctx, *_):
            if ctx.role.name == "helper":
                ctx.handle("finish", {"summary": "child sealed"})
                return
            ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "probe"})
            with patch("mizu.runtime.Budget.take", side_effect=refusal):
                with self.assertRaises(InfraExceeded):
                    ctx.handle("_budget", {"sequence": 2})
            self.assertTrue(ctx.admission_wait)
            self.assertIs(ctx.admission_exception, refusal)
            raise ModelFailure("test-adapter", message="admission bridge failure")
        with self.assertRaises(InfraExceeded) as raised:
            Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertIs(raised.exception, refusal)

    def test_host_cancellation_after_child_seal_still_interrupts_delegation(self):
        config = _configured(self)
        engine = Engine(config)
        seen = {}
        def callback(ctx, *_):
            if ctx.role.name == "helper":
                ctx.handle("finish", {"summary": "child sealed"})
                engine.stop.set()
                return
            seen.update(ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "probe"}))
        engine.driver = ScriptDriver(callback)
        with self.assertRaises(Cancelled):
            engine.run(self.project, "worker")
        self.assertEqual(seen["status"], "interrupted")
        self.assertNotIn("bound", seen)

    def test_child_result_storage_failure_remains_interrupted(self):
        config = _configured(self)
        for operation, filename in (("delegate", "child.json"), ("delegate", "parent-reference"),
                                    ("consult", "parent-reference")):
            with self.subTest(operation=operation, filename=filename):
                seen = {}
                def failing_write(path, value):
                    if (path.name == filename or
                            (filename == "parent-reference" and path.parent.name == "children")):
                        raise OSError("child result storage failed")
                    write_json(path, value)
                def callback(ctx, *_):
                    if ctx.role.name != "worker":
                        ctx.bound_hit = "tools"
                        ctx.handle("finish", {"summary": "child bounded"})
                        return
                    with patch("mizu.runtime.write_json", side_effect=failing_write):
                        if operation == "consult":
                            seen.update(ctx.handle("child", {"mode": operation, "roles": ["consult"], "request": "probe"})["answers"][0])
                        else:
                            seen.update(ctx.handle("child", {"mode": operation, "roles": ["helper"], "request": "probe"}))
                    ctx.handle("finish", {"outcome": "continue", "summary": "caller sealed", "next_step": 'Report the child result', "state": "Caller sealed\nNext: Report the child result"})
                result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
                self.assertEqual(result["status"], "completed")
                self.assertEqual(seen["status"], "interrupted")
                self.assertNotIn("bound", seen)
                self.assertIn("child result storage failed", seen["error"])
                self.assertNotIn("answer", seen)
                directory = self.project.root / "runs" / seen["run"]
                self.assertEqual((directory / "child.json").exists(), filename == "parent-reference")
                self.assertEqual((directory / "error.json").exists(), filename == "child.json")

    def test_selector_delegate_resolves_without_inference(self):
        import copy
        from mizu.selection import validate_selectors
        config = _configured(self)
        spec = {"retry_seconds": 30, "rules": [{"candidates": [
            {"profile": "primary"}, {"profile": "alternate"}]}]}
        validate_selectors({"dynamic": spec}, config.profiles, self.file.parent)
        roles = dict(config.roles)
        helper = roles["helper"]
        roles["helper"] = dataclasses.replace(helper, profile="", selector="dynamic")
        config = dataclasses.replace(config, roles=roles, selectors={"dynamic": spec})

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                response = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "t"})
                ctx.handle("finish", {"outcome": "continue", "summary": "via " + response["profile"],
                                      "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
            else:
                ctx.handle("finish", {"summary": "selected child"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertIn("via primary", result["finish"]["summary"])

    def test_synchronous_delegate_routes_from_current_snapshot_not_capture(self):
        from mizu.selection import validate_selectors
        config = _configured(self)
        spec = {"retry_seconds": 30, "rules": [
            {"when": {"path": "recommendation.profile", "op": "eq", "value": "alternate"},
             "candidates": [{"profile": "alternate"}]},
            {"candidates": [{"profile": "primary"}]}]}
        validate_selectors({"dynamic": spec}, config.profiles, self.file.parent)
        roles = dict(config.roles)
        helper = roles["helper"]
        roles["helper"] = dataclasses.replace(helper, profile="", selector="dynamic")
        config = dataclasses.replace(config, roles=roles, selectors={"dynamic": spec})
        # Bind a recommendation to the published current snapshot. The
        # unpublished delegate capture gets a fresh ID, so only the current
        # pointer still matches; the capture reads as stale.
        from mizu import routing as _routing
        from mizu.fs import digest as _digest
        current_before = self.project.snapshots.get()
        goal_digest = _digest(self.project.goal.encode())
        _routing.record(self.project, "helper", {"next_profile": "alternate"},
                        current_before, goal_digest, "test-routing-run")
        from mizu.classification import prepare as real_prepare
        seen = {}

        def callback(ctx, prompt, profile):
            if ctx.role.name == "worker":
                current = self.project.snapshots.get()
                self.assertEqual(current["id"], current_before["id"])
                with patch("mizu.classification.prepare", wraps=real_prepare) as preview:
                    response = ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "t"})
                    # Synchronous routing uses the published current snapshot.
                    self.assertEqual(preview.call_args.args[3], current)
                    self.assertTrue(preview.call_args.kwargs["preview"])
                    seen["preview_id"] = preview.call_args.args[3]["id"]
                # The capture ID is stale for routing, so only the current
                # pointer can still resolve the alternate recommendation.
                self.assertEqual(response["profile"], "alternate")
                seen["response"] = response
                # The child still runs on the unpublished capture, not the current pointer.
                self.assertNotEqual(response["snapshot"], current["id"])
                capture = self.project.snapshots.get(response["snapshot"])
                self.assertEqual(capture.get("state"), ctx.snapshot.get("state"))
                ctx.handle("finish", {"outcome": "continue", "summary": "via " + response["profile"],
                                      "next_step": 'y.', "state": "Now: x.\nNext: y.\nTasks: none\nBlocking: none"})
            else:
                # The child executes on the capture even though routing saw current.
                seen["child_snapshot"] = ctx.snapshot["id"]
                seen["child_profile"] = ctx.role.profile
                self.assertEqual(ctx.role.profile, "alternate")
                ctx.handle("finish", {"summary": "selected child"})

        result = Engine(config, driver=ScriptDriver(callback)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertIn("via alternate", result["finish"]["summary"])
        self.assertEqual(seen["response"]["snapshot"], seen["child_snapshot"])
        self.assertEqual(seen["preview_id"], current_before["id"])
        self.assertNotEqual(seen["child_snapshot"], current_before["id"])

    def test_config_loads_delegate_capability_and_role(self):
        from mizu.config import load
        text = self.file.read_text().replace('"queues", "consult", "work_items_read"',
                                              '"queues", "delegate", "consult", "work_items_read"', 1)
        def configured(name):
            return text.replace('[roles.worker]\n', f'[roles.worker]\nchild_defaults.delegate = "{name}"\n')
        for name in ("ghost", "searcher", "worker", "consult"):
            self.file.write_text(configured(name))
            with self.assertRaisesRegex(ConfigError, name):
                load(self.file)
        valid = (configured("implementer") +
                 '\n[roles.implementer]\nchild_modes = ["delegate"]\nprofile = "alternate"\n'
                 'policy = "policies/consult.md"\nworkspace = "write"\n'
                 'capabilities = ["files", "read", "diff", "exec", "experiment", '
                 '"verify", "vcs_read", "materialize", "finish"]\n')
        self.file.write_text(valid)
        loaded = load(self.file)
        self.assertEqual(loaded.roles["worker"].child_defaults, {"delegate": "implementer", "consult": "consult"})
        # Without finish the same role still fails load: every configured
        # role carries finish for its own top-level runs.
        self.file.write_text(valid.replace(
            '"verify", "vcs_read", "materialize", "finish"',
            '"verify", "vcs_read", "materialize"'))
        with self.assertRaises(ConfigError):
            load(self.file)


if __name__ == "__main__":
    unittest.main()
