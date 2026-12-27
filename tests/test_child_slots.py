"""Child slot lending with offline drivers and real local admission locks."""
import dataclasses
import threading
import time
import unittest
from unittest.mock import patch

from support import Fixture, ScriptDriver
from mizu.errors import Busy, ConfigError, Denied, ProtocolError
from mizu.protocol import tool_definitions
from mizu.fs import lock, read_json
from mizu.runtime import Engine, slot


FINISH = {"outcome": "continue", "summary": "child result", "next_step": 'review.', "state": "Next: review."}


class ChildSlotTests(Fixture):
    def configured(self, parallel_runs=1, parallel_consults=2):
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"], capabilities=tuple(dict.fromkeys(
                [*roles["worker"].capabilities, "consult", "delegate"])))
        roles["helper"] = dataclasses.replace(
            roles["consult"], name="helper", child_modes=("delegate",), capabilities=("read", "finish"))
        roles["other"] = dataclasses.replace(roles["helper"], name="other")
        return dataclasses.replace(self.config, roles=roles, limits=dataclasses.replace(
            self.config.limits, parallel_runs=parallel_runs, parallel_consults=parallel_consults))

    def args(self, operation):
        return ({"roles": ["consult"], "request": "Review this tree"} if operation == "consult"
                else {"roles": ["helper"], "request": "Inspect this tree"})

    def test_admission_alone_cannot_lend_a_slot_without_grants_or_after_finish(self):
        config = self.configured()
        other = Engine(config, driver=ScriptDriver())
        refused = []
        worker = config.roles["worker"]
        config = dataclasses.replace(config, roles={**config.roles, "worker": dataclasses.replace(
            worker, capabilities=tuple(c for c in worker.capabilities if c != "consult"))})

        def work(ctx, *_):
            with patch.object(ctx.project.snapshots, "capture_files") as capture:
                with self.assertRaises(Denied):
                    engine.request_child(ctx, "consult", self.args("consult"))
                with self.assertRaises(Denied):
                    other.request_child(ctx, "delegate", self.args("delegate"))
                # Neither a stale effective grant nor a configured grant
                # removed from the live turn suffices on its own.
                with patch.object(ctx, "role", worker), self.assertRaises(Denied):
                    engine.request_child(ctx, "consult", self.args("consult"))
                with patch.object(ctx, "role", dataclasses.replace(worker, capabilities=())), self.assertRaises(Denied):
                    engine.request_child(ctx, "delegate", self.args("delegate"))
                # This role's tools fit either mode, but it only accepts isolated calls.
                with self.assertRaisesRegex(ConfigError, "not a delegate target"):
                    engine.request_child(ctx, "delegate", self.args("consult"))
                # A turn cannot introduce a route omitted by the configured caller.
                redirected = dataclasses.replace(ctx.role, child_defaults={"delegate": "helper"})
                tools = tool_definitions(redirected.capabilities, role=redirected, config=config)
                live = next(t for t in tools if t["operation"] == "child")
                self.assertIn("roles", live["inputSchema"]["required"])
                self.assertEqual(live["inputSchema"]["properties"]["mode"]["enum"], ["delegate"])
                with self.assertRaises(Denied):
                    ctx.handle("child", {"mode": "consult", **self.args("consult")})
                with patch.object(ctx, "role", redirected), self.assertRaisesRegex(Denied, "explicit role"):
                    engine.request_child(ctx, "delegate", {"request": "Inspect"})
                capture.assert_not_called()
            ctx.handle("finish", FINISH)
            try:
                engine.request_child(ctx, "delegate", self.args("delegate"))
            except Busy:
                refused.append(ctx.role.name)

        engine = Engine(config, driver=ScriptDriver(work))
        engine.run(self.project, "worker")
        self.assertEqual(refused, ["worker"])

    def test_existing_run_is_never_fresh_input_or_cleanup_authority(self):
        def work(ctx, *_):
            self.assertEqual(ctx.role.name, "worker")
            prior = ctx.run_dir / "started.json"
            original = prior.read_bytes()
            marker = ctx.run_dir / "input" / "retained"
            marker.parent.mkdir()
            marker.touch()
            with patch("mizu.engine_admission.uuid") as ids:
                ids.uuid4.return_value.hex = ctx.run_dir.name
                for operation in ("consult", "delegate"):
                    with self.assertRaises(Denied):
                        ctx.handle("child", {"mode": operation, **self.args(operation)})
            self.assertEqual(prior.read_bytes(), original)
            self.assertTrue(marker.exists())
            ctx.handle("finish", FINISH)

        engine = Engine(self.configured(), driver=ScriptDriver(work))
        result = engine.run(self.project, "worker")
        prior = self.project.root / "runs" / result["run"] / "started.json"
        original = prior.read_bytes()
        with patch("mizu.engine_admission.uuid") as ids:
            ids.uuid4.return_value.hex = result["run"]
            with self.assertRaises(Denied):
                engine.run(self.project, "worker")
        self.assertEqual(prior.read_bytes(), original)
        self.assertEqual(len(engine.driver.calls), 1)

    def test_both_children_run_in_the_single_held_caller_slot(self):
        for operation in ("consult", "delegate"):
            with self.subTest(operation=operation):
                config = self.configured()
                seen = {}
                engine = None
                def work(ctx, *_):
                    if ctx.role.name == "worker":
                        seen["parent"] = ctx
                        self.assertTrue(ctx._slot_lease)
                        response = ctx.handle("child", {"mode": operation, **self.args(operation)})
                        self.assertTrue(ctx.joins_idle.is_set())
                        child = response["answers"][0] if operation == "consult" else response
                        self.assertEqual(child["answer"], FINISH["summary"])
                        stored = read_json(self.project.root / "runs" / child["run"] / "child.json")
                        self.assertEqual(stored["status"], "completed")
                        from mizu.usage import summarize
                        self.assertIn(child["run"], {row["run"] for row in summarize(self.project)["recent_entries"]})
                        ctx.handle("finish", FINISH)
                    else:
                        self.assertFalse(ctx._slot_lease)
                        self.assertFalse(seen["parent"].joins_idle.is_set())
                        # The only slot and the writer lock stay held for the
                        # entire child, including delegation's live-tree work.
                        with self.assertRaises(Busy), slot(config):
                            pass
                        with self.assertRaises(Busy), lock(
                                self.project.root / "locks/workspace.lock", blocking=False):
                            pass
                        outsider = ScriptDriver()
                        with self.assertRaises(Busy):
                            Engine(config, driver=outsider).run(self.project, "reporter")
                        self.assertEqual(outsider.calls, [])
                        with self.assertRaisesRegex(Denied, "Nested child"):
                            ctx.dispatch("child", {"mode": operation, **self.args(operation)})
                        self.assertTrue(ctx.joins_idle.is_set())
                        # Even direct child APIs cannot bypass non-lender status.
                        with self.assertRaisesRegex(Busy, "admitted caller"):
                            engine.request_child(ctx, "consult", self.args("consult"))
                        with self.assertRaisesRegex(Busy, "admitted caller"):
                            engine.request_child(ctx, "delegate", {"roles": ["other"], "request": "nested"})
                        if operation == "delegate":
                            self.assertEqual(ctx.workspace, self.project.workspace)
                            (ctx.workspace / "child.txt").write_text("one writer")
                        tools = tool_definitions(ctx.role.capabilities, role=ctx.role, config=config)
                        seal = next(t for t in tools if t["operation"] == "finish")
                        self.assertEqual(set(seal["inputSchema"]["properties"]), {"summary"})
                        with self.assertRaises(Denied):
                            ctx.handle("finish", FINISH)
                        ctx.handle("finish", {"summary": FINISH["summary"]})
                driver = ScriptDriver(work)
                engine = Engine(config, driver=driver)
                result = engine.run(self.project, "worker")
                self.assertEqual(result["status"], "completed")
                self.assertEqual(len(driver.calls), 2)
                parent = seen["parent"]
                self.assertTrue(parent.closed)
                self.assertFalse(parent._slot_lease)
                # Retaining a completed Context cannot retain admission.
                for child_operation in ("consult", "delegate"):
                    with self.assertRaisesRegex(Busy, "admitted caller"):
                        engine.request_child(parent, child_operation, self.args(child_operation))
                self.assertEqual(len(driver.calls), 2)
                with slot(config):  # Admission releases the slot after the join.
                    pass

    def test_children_keep_the_single_caller_slot_while_an_outsider_is_queued(self):
        for operation in ("consult", "delegate"):
            with self.subTest(operation=operation):
                config = self.configured()
                roles = dict(config.roles)
                roles["reporter"] = dataclasses.replace(roles["reporter"], on_change=False)
                config = dataclasses.replace(config, roles=roles, limits=dataclasses.replace(
                    config.limits, idle_seconds=0.02))
                stop = threading.Event()
                outcome, threads = [], []
                def outsider():
                    try:
                        outcome.append(Engine(config, driver=ScriptDriver(), stop=stop).run(
                            self.project, "reporter", retry_busy=True))
                    except BaseException as exc:
                        outcome.append(exc)
                def work(ctx, *_):
                    if ctx.role.name == "worker":
                        ctx.handle("child", {"mode": operation, **self.args(operation)})
                        ctx.handle("finish", FINISH)
                    else:
                        thread = threading.Thread(target=outsider)
                        threads.append(thread)
                        thread.start()
                        deadline = time.monotonic() + 5
                        while not read_json(config.data / "slots/queue.json", {}).get("tickets"):
                            if time.monotonic() >= deadline:
                                self.fail("outsider did not enqueue")
                            time.sleep(0.01)
                        self.assertEqual(outcome, [])
                        with self.assertRaises(Busy), slot(config):
                            pass
                        with self.assertRaises(Busy), lock(
                                self.project.root / "locks/workspace.lock", blocking=False):
                            pass
                        ctx.handle("finish", {"summary": FINISH["summary"]})
                try:
                    result = Engine(config, driver=ScriptDriver(work)).run(self.project, "worker")
                    self.assertEqual(result["status"], "completed")
                    threads[0].join(10)
                    self.assertFalse(threads[0].is_alive())
                    self.assertEqual(len(outcome), 1)
                    # Do not mask a thread failure with a subscript TypeError:
                    # CI records the original exception class and source frame.
                    if isinstance(outcome[0], BaseException):
                        raise outcome[0]
                    self.assertEqual(outcome[0]["status"], "completed")
                    self.assertEqual(read_json(config.data / "slots/queue.json")["tickets"], [])
                finally:
                    stop.set()
                    for thread in threads:
                        thread.join(5)

    def test_queued_outsider_error_preserves_its_original_type_and_traceback(self):
        original_run = Engine.run

        def run(engine, project, role_name, **kwargs):
            result = original_run(engine, project, role_name, **kwargs)
            if role_name == "reporter":
                raise OSError("offline outsider failure")
            return result

        # Exercise the actual threaded test, injecting a fault only after the
        # outsider has queued and acquired admission normally. A fresh case
        # keeps its subtest errors separate from this regression's assertions.
        case = ChildSlotTests(
            "test_children_keep_the_single_caller_slot_while_an_outsider_is_queued")
        result = unittest.TestResult()
        with patch.object(Engine, "run", run):
            case.run(result)
        self.assertEqual(result.testsRun, 1)
        self.assertEqual(result.failures, [])
        self.assertEqual(len(result.errors), 2)  # consult and delegate both fail
        for _, traceback in result.errors:
            self.assertIn('raise OSError', traceback)
            self.assertIn('OSError: offline outsider failure', traceback)
            self.assertNotIn('TypeError', traceback)

    def test_unadmitted_calls_fail_before_capture_or_inference_even_with_free_slots(self):
        for parallel_runs in (1, 4):
            with self.subTest(parallel_runs=parallel_runs):
                config = self.configured(parallel_runs)
                parent = self.context()
                self.assertFalse(parent._slot_lease)
                driver = ScriptDriver()
                engine = Engine(config, driver=driver)
                with patch.object(parent.project.snapshots, "capture_files") as capture:
                    for operation in ("consult", "delegate"):
                        with self.assertRaisesRegex(Busy, "admitted caller"):
                            engine.request_child(parent, operation, self.args(operation))
                    capture.assert_not_called()
                self.assertEqual(driver.calls, [])
                self.assertFalse((parent.run_dir / "children").exists())

    def test_failed_caller_clears_lease_and_releases_slot(self):
        config = self.configured()
        seen = []
        def work(ctx, *_):
            seen.append(ctx)
            self.assertTrue(ctx._slot_lease)
            raise ProtocolError("offline caller failure")
        with self.assertRaises(ProtocolError):
            Engine(config, driver=ScriptDriver(work)).run(self.project, "worker")
        self.assertTrue(seen[0].closed)
        self.assertFalse(seen[0]._slot_lease)
        with slot(config):
            pass

    def test_draft_fanout_is_private_bounded_and_requires_explicit_replay(self):
        from mizu.config import load

        text = self.file.read_text().replace('"queues", "consult",', '"queues", "consult", "draft", "edit",', 1)
        for name in ("left", "right"):
            text += f'''
[roles.{name}]
child_modes = ["draft"]
profile = "alternate"
policy = "policies/shared.md"
workspace = "read"
capabilities = ["read", "edit", "finish"]
'''
        self.file.write_text(text.replace('"edit", "finish"', '"edit", "finish", "exec"'))
        with self.assertRaisesRegex(ConfigError, "Draft targets"):
            load(self.file)
        self.file.write_text(text)
        config = load(self.file)
        config = dataclasses.replace(config, limits=dataclasses.replace(config.limits, parallel_runs=2))
        rendezvous = threading.Barrier(2, timeout=5)
        copies = []
        live = self.project.workspace / "app.py"

        def work(ctx, *_):
            if ctx.role.name != "worker":
                copies.append(ctx.workspace)
                before = ctx.handle("read", {"path": "app.py"})
                edit = dict(path="app.py", content_id=before["content_id"], match="2", replacement=ctx.role.name)
                with self.assertRaisesRegex(Denied, "no capability"):
                    ctx.handle("exec", {"script": "true"})
                ctx.handle("edit", edit)
                rendezvous.wait()
                self.assertEqual((ctx.workspace / "app.py").read_text(), f"VALUE = {ctx.role.name}\n")
                self.assertEqual(live.read_text(), "VALUE = 2\n")
                return
            args = {"mode": "draft", "roles": ["left", "right"], "request": "Suggest a value"}
            config.profiles["alternate"]["mcp_servers"] = {"external": "tool"}
            try:
                with self.assertRaisesRegex(Denied, "MCP servers"):
                    ctx.handle("child", args)
            finally:
                config.profiles["alternate"]["mcp_servers"] = {}
            with slot(config), self.assertRaises(Busy):
                ctx.handle("child", args)
            self.assertFalse(copies)
            result = ctx.handle("child", args)
            self.assertEqual(ctx.request_count, 3)
            self.assertEqual(len(set(copies)), 2)
            self.assertFalse(any(path.exists() for path in copies))
            self.assertEqual(live.read_text(), "VALUE = 2\n")
            self.assertEqual(result["conflicts"], ["app.py"], result)
            left, right = result["answers"]
            ctx.handle("edit", left["edits"][0])
            with self.assertRaisesRegex(Denied, "changed"):
                ctx.handle("edit", right["edits"][0])

        Engine(config, driver=ScriptDriver(work)).run(self.project, "worker")
        self.assertEqual(live.read_text(), "VALUE = left\n")

    def draft_config(self):
        from mizu.config import load

        text = self.file.read_text().replace('"queues", "consult",', '"queues", "consult", "draft", "edit",', 1)
        for name in ("left", "right"):
            text += f'''
[roles.{name}]
child_modes = ["draft"]
profile = "alternate"
policy = "policies/shared.md"
workspace = "read"
capabilities = ["read", "edit", "finish"]
'''
        self.file.write_text(text)
        loaded = load(self.file)
        return dataclasses.replace(loaded, limits=dataclasses.replace(loaded.limits, parallel_runs=3))

    def test_async_draft_runs_while_caller_continues_and_joins_by_job(self):
        config = self.draft_config()
        caller = config.roles["worker"]
        tools = {t["operation"]: t for t in tool_definitions(caller.capabilities, role=caller, config=config)}
        self.assertIn("Targets: left, right.", tools["child"]["description"])
        self.assertIn("async_mode", tools["child"]["inputSchema"]["properties"])
        self.assertIn("draft_join", tools)
        self.assertNotIn("delegate_join", tools)
        release = threading.Event()
        both_started = threading.Event()
        copies = []
        live = self.project.workspace / "app.py"

        def work(ctx, *_):
            if ctx.role.name != "worker":
                copies.append(ctx.workspace)
                if len(copies) == 2:
                    both_started.set()
                self.assertTrue(release.wait(timeout=10))
                before = ctx.handle("read", {"path": "app.py"})
                ctx.handle("edit", dict(path="app.py", content_id=before["content_id"],
                                        match="2", replacement=ctx.role.name))
                return
            args = {"mode": "draft", "roles": ["left", "right"], "request": "Suggest a value",
                    "async_mode": True}
            with slot(config), slot(config), self.assertRaises(Busy):
                ctx.handle("child", args)
            self.assertFalse(copies)
            started = ctx.handle("child", args)
            self.assertEqual(started["status"], "running")
            self.assertEqual(started["roles"], ["left", "right"])
            self.assertTrue(both_started.wait(timeout=10))
            self.assertTrue(ctx.joins_idle.is_set())  # Drafts are not synchronous joins.
            seen = ctx.handle("read", {"path": "app.py"})
            self.assertIn("VALUE = 2", seen["text"])
            self.assertEqual(live.read_text(), "VALUE = 2\n")
            with self.assertRaisesRegex(Denied, "mizu_draft_join"):
                ctx.handle("finish", {"outcome": "continue", "summary": "still drafting",
                                      "next_step": "join drafts.",
                                      "state": "Now: drafting.\nNext: join.\nTasks: none\nBlocking: none"})
            release.set()
            result = ctx.handle("draft_join", {"job_id": started["job_id"]})
            self.assertTrue(ctx.joins_idle.is_set())
            self.assertEqual(ctx.request_count, 3)
            activity = ctx.activity_summary()
            self.assertNotIn("join:draft", activity["exclusive_seconds"])
            self.assertIn("tool:child", activity["exclusive_seconds"])
            self.assertEqual(activity["counts"]["join:draft_join"], 1)
            self.assertFalse(any(path.exists() for path in copies))
            self.assertEqual(live.read_text(), "VALUE = 2\n")
            self.assertEqual(result["conflicts"], ["app.py"], result)
            left, right = result["answers"]
            self.assertEqual([left["role"], right["role"]], ["left", "right"])
            ctx.handle("edit", left["edits"][0])
            with self.assertRaisesRegex(Denied, "changed"):
                ctx.handle("edit", right["edits"][0])
            with self.assertRaisesRegex(Denied, "Unknown draft job"):
                ctx.handle("draft_join", {"job_id": started["job_id"]})

        Engine(config, driver=ScriptDriver(work)).run(self.project, "worker")
        self.assertEqual(live.read_text(), "VALUE = left\n")

    def test_async_draft_reports_parent_divergence_before_replay(self):
        config = self.draft_config()
        child_started = threading.Event()
        parent_changed = threading.Event()
        live = self.project.workspace / "app.py"

        def work(ctx, *_):
            if ctx.role.name == "left":
                child_started.set()
                self.assertTrue(parent_changed.wait(timeout=10))
                before = ctx.handle("read", {"path": "app.py"})
                self.assertEqual(before["text"], "VALUE = 2\n")
                ctx.handle("edit", dict(path="app.py", content_id=before["content_id"],
                                         match="VALUE = 2", replacement="VALUE = child"))
                return

            started = ctx.handle("child", {"mode": "draft", "roles": ["left"],
                                           "request": "Suggest a value", "async_mode": True})
            self.assertTrue(child_started.wait(timeout=10))
            before = ctx.handle("read", {"path": "app.py", "limit": 5})
            self.assertEqual(before["next_offset"], 5)
            ctx.handle("edit", dict(path="app.py", content_id=before["content_id"],
                                     match="VALUE = 2", replacement="VALUE = parent"))
            parent_changed.set()
            result = ctx.handle("draft_join", {"job_id": started["job_id"]})
            self.assertEqual(result["conflicts"], ["app.py"], result)
            self.assertEqual(live.read_text(), "VALUE = parent\n")
            with self.assertRaisesRegex(Denied, "Read file changed since the previous page"):
                ctx.handle("read", {"path": "app.py", "offset": 5})
            with self.assertRaisesRegex(Denied, "changed"):
                ctx.handle("edit", result["answers"][0]["edits"][0])

        Engine(config, driver=ScriptDriver(work)).run(self.project, "worker")
        self.assertEqual(live.read_text(), "VALUE = parent\n")

    def test_bounded_seal_abandons_pending_async_drafts(self):
        self.check_abandonment(bounded=True)

    def test_parent_failure_drains_async_drafts(self):
        self.check_abandonment(bounded=False)

    def check_abandonment(self, bounded):
        config = self.draft_config()
        started = threading.Barrier(3, timeout=5)
        cancelled = []
        link = None

        def work(ctx, *_):
            if ctx.role.name != "worker":
                started.wait()
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if ctx.host_cancelled():
                        cancelled.append(ctx.workspace)
                        return
                    time.sleep(.01)
                return
            nonlocal link
            job = ctx.handle("child", {"mode": "draft", "roles": ["left", "right"],
                                       "request": "Suggest", "async_mode": True})
            link = ctx.run_dir / "children" / (job["job_id"] + ".json")
            started.wait()
            if not bounded:
                raise RuntimeError("writer failed")
            ctx.bound_hit = "requests"
            self.assertEqual(ctx.handle("finish", FINISH), {"sealed": True})
            self.assertEqual(ctx.finished["bound"], "requests")
            self.assertEqual(len(cancelled), 2)

        engine = Engine(config, driver=ScriptDriver(work))
        if bounded:
            engine.run(self.project, "worker")
        else:
            with self.assertRaisesRegex(RuntimeError, "writer failed"):
                engine.run(self.project, "worker")
        self.assertEqual(len(cancelled), 2)
        record = read_json(link)
        self.assertTrue(record["abandoned"])
        self.assertEqual(record["request"], "Suggest")
        self.assertEqual([a["role"] for a in record["answers"]], ["left", "right"])
        self.assertEqual({a["run"] for a in record["answers"]}, {p.parent.name for p in cancelled})
        self.assertFalse(any(path.exists() for path in cancelled))
        with slot(config), slot(config), slot(config):
            self.assertFalse(engine.stop.is_set())


    def test_consult_fanout_stays_bounded_when_all_global_slots_are_held(self):
        config = self.configured(parallel_runs=2, parallel_consults=2)
        names = [f"advisor-{n}" for n in range(4)]
        roles = dict(config.roles)
        for name in names:
            roles[name] = dataclasses.replace(roles["consult"], name=name)
        config = dataclasses.replace(config, roles=roles)
        barrier = threading.Barrier(config.limits.parallel_consults, timeout=5)
        mutex = threading.Lock()
        active = peak = 0
        def work(ctx, *_):
            nonlocal active, peak
            if ctx.role.name == "worker":
                with slot(config):  # Fill the other slot; children need none.
                    response = ctx.handle("child", {"mode": "consult", "roles": names, "request": "Review"})
                self.assertEqual(len(response["answers"]), len(names))
                self.assertTrue(all(a.get("answer") == FINISH["summary"] for a in response["answers"]))
                ctx.handle("finish", FINISH)
            else:
                with mutex:
                    active += 1
                    peak = max(peak, active)
                try:
                    self.assertFalse(ctx._slot_lease)
                    barrier.wait()
                    ctx.handle("finish", {"summary": FINISH["summary"]})
                finally:
                    with mutex:
                        active -= 1
        result = Engine(config, driver=ScriptDriver(work)).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(peak, config.limits.parallel_consults)
        self.assertEqual(active, 0)


if __name__ == "__main__":
    unittest.main()
