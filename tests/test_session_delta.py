import dataclasses
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from support import Fixture, ScriptDriver
from mizu.config import outcome_effects
from mizu.errors import ConfigError, Denied
from mizu.engine_config import effective, session_generation, session_record, save_session
from mizu.fs import read_json
from mizu.project import Project
from mizu.runtime import Engine
from mizu_development.finish import progress_record


class Capture(ScriptDriver):
    def __init__(self):
        super().__init__()
        self.prompts = []

    def execute(self, context, prompt, *, profile=None):
        self.prompts.append(prompt)
        return super().execute(context, prompt, profile=profile)


def save_worker_session(fixture, usage):
    ctx = fixture.context("worker")
    settings = effective(fixture.config, ctx.role, ctx.role.profile)
    path, _ = session_record(ctx, ctx.role.profile, settings)
    save_session(path, "test-session", usage)
    return path


def projection(fixture, run_id):
    return read_json(fixture.project.root / "runs" / run_id / "prompt_projection.json")


class SessionGenerationTests(unittest.TestCase):
    def test_missing_marker_is_generation_zero(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(session_generation(directory), 0)
            self.assertFalse((Path(directory) / "generation.json").exists())

    def test_valid_markers_preserve_generation_and_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "generation.json"
            for generation in (0, 7, 2 ** 31):
                with self.subTest(generation=generation):
                    content = json.dumps({"generation": generation}).encode()
                    marker.write_bytes(content)
                    self.assertEqual(session_generation(directory), generation)
                    self.assertEqual(marker.read_bytes(), content)

    def test_malformed_markers_are_refused_without_rewriting(self):
        records = (b"null", b"[]", b'"text"', b"0", b"true", b"{}",
                   b'{"generation": 1, "extra": 0}', b'{"generation": null}',
                   b'{"generation": true}', b'{"generation": false}',
                   b'{"generation": 1.0}', b'{"generation": "1"}',
                   b'{"generation": -1}', b'{"generation": 2147483649}',
                   b'{"generation":3,"generation":0}', b'{"generation":0}' + b" " * 128, b"{corrupt")
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "generation.json"
            for content in records:
                with self.subTest(content=content):
                    marker.write_bytes(content)
                    with self.assertRaisesRegex(ConfigError, "Invalid session generation"):
                        session_generation(directory)
                    self.assertEqual(marker.read_bytes(), content)


class SessionDeltaTests(Fixture):
    def test_new_persistent_session_receives_full_prompt(self):
        capture = Capture()
        result = Engine(self.config, driver=capture).run(self.project, "worker")
        decoded = json.loads(capture.prompts[0])
        self.assertNotIn("goal", decoded)
        self.assertEqual(decoded["goal_digest"], self.project.snapshots.get()["goal_digest"])
        self.assertIn("recent_snapshots", decoded)
        record = projection(self, result["run"])
        self.assertEqual(record["prompt_mode"], "full")
        self.assertTrue(record["session_key"])
        page = decoded["open_work_items"]
        self.assertEqual(record["open_work_items"], {
            "shown": len(page["items"]), "total": page["total"],
            "overflow_count": page["overflow_count"], "truncated": page["truncated"]})

    def test_new_writer_next_admits_continuation_without_rotating(self):
        from mizu.runtime import should_run
        step = 'Add the deterministic regression for the parser.'
        state = 'Now: implemented the parser.\nNext: Ignored prose.\nNext: Also ignored.'
        for resumed, outcome in ((False, "continue"), (True, "continue"),
                                 (False, "bounded"), (True, "bounded")):
            with self.subTest(resumed=resumed, outcome=outcome):
                def work(ctx, *_):
                    (ctx.workspace / 'app.py').write_text('VALUE = ' + str(resumed) + '\n')
                    if outcome == 'bounded':
                        ctx.bound_hit = 'requests'  # Host seals a bounded finish.
                    ctx.handle('finish', {'outcome': 'continue', 'summary': 'Parser implemented',
                                          "next_step": step, 'state': state})
                # Use a distinct preceding declaration so each case models a new handoff.
                def clear(ctx, *_):
                    ctx.handle('finish', {'outcome': 'wait', 'wait_seconds': 60, 'next_step': 'Continue the work', 'summary': 'Start slice',
                                          'state': 'Now: starting.\nNext: Implement the parser.'})
                Engine(self.config, driver=ScriptDriver(clear)).run(self.project, 'worker')
                first = Engine(self.config, driver=ScriptDriver(work)).run(self.project, 'worker')
                self.assertEqual(first['finish']['outcome'], outcome)
                self.assertEqual(first['finish']['next_step'], step)
                intent = read_json(self.project.root / 'runs' / first['run'] / 'finish-intent.json')
                self.assertEqual(intent['next_step'], step)
                snapshot = self.project.snapshots.get()
                self.assertEqual(snapshot['state'], state)
                self.assertEqual(snapshot['next_step'], step)
                for _ in range(2):
                    self.assertTrue(should_run(self.project, snapshot, role_name='worker'))
                path = save_worker_session(self, {'tokens': 0})
                if not resumed:
                    path.unlink()
                def followup(ctx, prompt, _):
                    decoded = json.loads(prompt)
                    # The typed handoff admits this unit; prior prose is present only
                    # when its persistent conversation continues.
                    keys = list(decoded)
                    self.assertEqual(keys[:4], ['unit', 'unit_tool_surface', 'goal_digest', 'admission'])
                    self.assertNotIn('task', decoded)
                    self.assertEqual(decoded['published_snapshot']['id'], snapshot['id'])
                    self.assertNotIn('next_step', decoded['published_snapshot'])
                    self.assertNotIn('summary', decoded['published_snapshot'])
                    self.assertNotIn('state', decoded['published_snapshot'])
                    self.assertEqual(decoded['continuation_step'], step)
                    self.assertEqual(decoded['previous_state'], {
                        'summary': 'Parser implemented', 'state': state
                    } if resumed else None)
                    if not resumed:
                        without_handoff = {key: value for key, value in decoded.items()
                                           if key != 'continuation_step'}
                        self.assertNotIn(step, json.dumps(without_handoff))
                        self.assertNotIn('Parser implemented', json.dumps(without_handoff))
                    self.assertLess(keys.index('ready_work'), keys.index('check_jobs'))
                    # Repeating a typed handoff remains valid; daemon spacing, not
                    # step-text deduplication, limits immediate continuations.
                    (ctx.workspace / 'app.py').write_text('VALUE = completed\n')
                    ctx.handle('finish', {'outcome': 'continue', 'summary': 'Regression added',
                                          "next_step": step, 'state': state})
                result = Engine(self.config, driver=ScriptDriver(followup)).run(self.project, 'worker')
                self.assertEqual(read_json(self.project.root / 'runs' / result['run'] / 'started.json')['admission'],
                                 'next_task')
                self.assertEqual(projection(self, result['run'])['prompt_mode'], 'delta' if resumed else 'full')
                self.assertEqual(projection(self, result['run'])['session_key'],
                                 projection(self, first['run'])['session_key'])
                if resumed:
                    self.assertEqual(read_json(path)['id'], 'test-session')
                self.assertTrue(should_run(self.project, self.project.snapshots.get(), role_name='worker'))

    def test_delta_does_not_retry_failed_capture_as_full(self):
        from mizu.runtime import session_prompt
        ctx = self.context("worker")
        save_worker_session(self, {"tokens": 0})
        # A transient capture failure must propagate, not trigger a second
        # observation that might succeed against a different generation.
        for source in ("mizu_development.open_pages.opening_pages", "mizu.check_jobs.prompt_projection"):
            with self.subTest(source=source), patch(source, side_effect=[Denied("capture refused"), {}]):
                with self.assertRaisesRegex(Denied, "capture refused"):
                    session_prompt(ctx, ctx.role, ctx.run_dir)

    def test_resumed_session_receives_bounded_delta(self):
        first = Capture()
        first_result = Engine(self.config, driver=first).run(self.project, "worker")
        save_worker_session(self, {"tokens": 0})
        second = Capture()
        result = Engine(self.config, driver=second).run(self.project, "worker")
        decoded = json.loads(second.prompts[0])
        self.assertNotIn("goal", decoded)
        self.assertNotIn("recent_snapshots", decoded)
        self.assertEqual(decoded["goal_digest"], self.project.snapshots.get()["goal_digest"])
        self.assertIn("snapshot_delta", decoded)
        self.assertLess(len(second.prompts[0]), len(first.prompts[0]))
        record = projection(self, result["run"])
        self.assertEqual(record["prompt_mode"], "delta")
        self.assertEqual(record["session_key"], projection(self, first_result["run"])["session_key"])
        self.assertEqual(record["recent_snapshots"], 0)

    def test_new_unit_after_spend_wrap_up_opens_with_its_own_surface(self):
        from mizu.errors import LimitExceeded
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(roles["worker"], capabilities=("files", "read", "finish"))
        # This grant-transition fixture is not a session-recovery test: keep
        # repeated empty waits from rotating before the delta resume is read.
        limits = dataclasses.replace(self.config.limits, no_progress_recovery_after=100)
        self.config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(self.config, "sample")
        for resumed in (False, True):
            with self.subTest(resumed=resumed):
                # Begin without a remembered session, then exercise either a
                # fresh full opening or a resumed delta after a bounded seal.
                path = save_worker_session(self, {"tokens": 0})
                path.unlink()
                turns = []
                def bounded(ctx, prompt, profile):
                    turns.append((ctx, prompt))
                    if len(turns) == 1:
                        ctx.bound_hit = "requests"
                        raise LimitExceeded("per-run requests exhausted")
                    self.assertEqual(ctx.role.capabilities, ("finish",))
                    notice, original = prompt.split("\n\n", 1)
                    self.assertIn("For the rest of this work unit only:", notice)
                    self.assertIn("(mizu_finish)", notice)
                    self.assertNotIn("mizu_research", notice)
                    self.assertEqual(json.loads(original)["unit_tool_surface"]["tools"],
                                     ["mizu_files", "mizu_read", "mizu_finish", "mizu_snapshot_note_read"])
                    with self.assertRaisesRegex(Denied, "no capability"):
                        ctx.handle("files", {})
                    ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "bounded", "state": "resume"})
                engine = Engine(self.config, driver=ScriptDriver(bounded))
                first = engine.run(self.project, "worker")
                self.assertEqual(first["finish"]["outcome"], "bounded")
                path = save_worker_session(self, {"tokens": 0})
                if not resumed:
                    path.unlink()
                def new_unit(ctx, prompt, profile):
                    decoded = json.loads(prompt)
                    self.assertIsNone(ctx.bound_hit)
                    self.assertFalse(ctx.wrap_up_attempted)
                    self.assertEqual(decoded["unit_tool_surface"]["tools"],
                                     ["mizu_files", "mizu_read", "mizu_finish", "mizu_snapshot_note_read"])
                    self.assertEqual(set(decoded["unit_tool_surface"]), {"tools"})
                    ctx.handle("files", {})  # Restored grant works, not just text.
                    ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "new unit", "state": "ready"})
                second = Engine(self.config, driver=ScriptDriver(new_unit)).run(self.project, "worker")
                self.assertEqual(projection(self, second["run"])["prompt_mode"], "delta" if resumed else "full")
                if resumed:
                    self.assertEqual(projection(self, first["run"])["session_key"],
                                     projection(self, second["run"])["session_key"])

    def test_resumed_grant_transition_uses_the_last_restricted_dispatch(self):
        from mizu.errors import DeadlineWrapUp
        from mizu.runtime import session_prompt
        from mizu.fs import write_json
        roles = dict(self.config.roles)
        roles["worker"] = dataclasses.replace(roles["worker"], unit_opening="Resume work.",
                                              capabilities=("files", "read", "finish"))
        # Keep the bounded grant notice under test; no-progress rotation of a
        # counted wait would otherwise force a full prompt first.
        limits = dataclasses.replace(self.config.limits, no_progress_recovery_after=100)
        self.config = dataclasses.replace(self.config, roles=roles, limits=limits)
        self.project = Project(self.config, "sample")
        for bound in ("drain", "requests"):
            with self.subTest(bound=bound):
                path = save_worker_session(self, {"tokens": 0})
                calls = []
                def bounded(ctx, prompt, profile):
                    # Fake driver selection evidence, not a provider integration.
                    settings = effective(ctx.config, ctx.role, ctx.role.profile)
                    selected, _ = session_record(ctx, ctx.role.profile, settings)
                    self.assertEqual(selected, path)
                    calls.append(prompt)
                    if len(calls) == 1:
                        ctx.bound_hit = bound
                        raise DeadlineWrapUp("per-run " + bound)
                    self.assertEqual(ctx.role.capabilities, ("finish",))
                    ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "bounded", "state": "ready"})
                result = Engine(self.config, driver=ScriptDriver(bounded)).run(self.project, "worker")
                self.assertEqual(result["status"], "completed")
                cursor = read_json(path.parent / "prompt_state.json")
                self.assertEqual(cursor["broker_grant"]["bound"], bound)
                self.assertEqual(cursor["broker_grant"]["tools"], ["mizu_finish", "mizu_snapshot_note_read"])
                self.assertIs(cursor["broker_grant"]["wrap_up"], True)
                self.assertNotIn("test-session", json.dumps(cursor))

                ctx = self.context("worker")
                prompt, mode, *_ = session_prompt(ctx, ctx.role, ctx.run_dir)
                decoded = json.loads(prompt)
                self.assertEqual(mode, "delta")
                transition = decoded["grant_transition"]
                self.assertEqual(transition["previous_bound"], bound)
                self.assertEqual(transition["previous_tools"], ["mizu_finish", "mizu_snapshot_note_read"])
                self.assertIs(transition["previous_wrap_up"], True)
                self.assertEqual(transition["added_tools"], ["mizu_files", "mizu_read"])
                self.assertEqual(transition["removed_tools"], [])
                self.assertEqual(decoded["unit"], "Resume work.")
                self.assertEqual(decoded["unit_tool_surface"]["tools"],
                                 ["mizu_files", "mizu_read", "mizu_finish", "mizu_snapshot_note_read"])
                ctx.handle("files", {})  # The notice does not create the restored grant.
                self.assertEqual(read_json(path.parent / "prompt_state.json"), cursor)

                def resumed(ctx, prompt, profile):
                    settings = effective(ctx.config, ctx.role, ctx.role.profile)
                    session_record(ctx, ctx.role.profile, settings)
                    self.assertEqual(json.loads(prompt)["grant_transition"], transition)
                    ctx.handle("files", {})
                resumed_result = Engine(self.config, driver=ScriptDriver(resumed)).run(self.project, "worker")
                self.assertEqual(resumed_result["status"], "completed")
                current_cursor = read_json(path.parent / "prompt_state.json")
                self.assertIsNone(current_cursor["broker_grant"]["bound"])
                self.assertIs(current_cursor["broker_grant"]["wrap_up"], False)
                next_ctx = self.context("worker")
                self.assertNotIn("grant_transition", json.loads(
                    session_prompt(next_ctx, next_ctx.role, next_ctx.run_dir)[0]))
                write_json(path.parent / "prompt_state.json", dict(cursor, generation=cursor["generation"] + 1))
                stale = self.context("worker")
                self.assertNotIn("grant_transition", json.loads(
                    session_prompt(stale, stale.role, stale.run_dir)[0]))
                write_json(path.parent / "prompt_state.json", cursor)

                # Same directory/key is not proof of the same conversation.
                save_session(path, "replacement-session", {"tokens": 0})
                replaced = self.context("worker")
                self.assertNotIn("grant_transition", json.loads(
                    session_prompt(replaced, replaced.role, replaced.run_dir)[0]))
                path.unlink()
                fresh = self.context("worker")
                prompt, mode, *_ = session_prompt(fresh, fresh.role, fresh.run_dir)
                self.assertEqual(mode, "full")
                self.assertNotIn("grant_transition", json.loads(prompt))
                # Keep old cursor bytes: they must not authorize a fresh session.
                self.assertEqual(read_json(path.parent / "prompt_state.json"), cursor)
                write_json(path.parent / "prompt_state.json", {})

    def test_unobserved_driver_selection_does_not_record_a_grant(self):
        path = save_worker_session(self, {"tokens": 0})
        Engine(self.config, driver=Capture()).run(self.project, "worker")
        self.assertNotIn("broker_grant", read_json(path.parent / "prompt_state.json"))

    def test_age_bound_rotates_to_a_fresh_full_prompt(self):
        config = dataclasses.replace(
            self.config, limits=dataclasses.replace(self.config.limits, session_max_age_seconds=1))
        path = save_worker_session(self, {"tokens": 0})
        project = self.replace_project(config)
        old = time.time() - 10
        record = read_json(path)
        record["created_at"] = old
        from mizu.fs import write_json as _write_json
        _write_json(path, record)
        capture = Capture()
        result = Engine(config, driver=capture).run(project, "worker")
        decoded = json.loads(capture.prompts[0])
        self.assertNotIn("goal", decoded)
        self.assertEqual(decoded["goal_digest"], self.project.snapshots.get()["goal_digest"])
        record = projection(self, result["run"])
        self.assertEqual(record["prompt_mode"], "full")
        self.assertIn("age", record["rotation"])
        rotation = read_json(project.root / "runs" / result["run"] / "rotation.json")
        self.assertTrue(rotation["rotated"])
        self.assertIn("age", rotation["reason"])
        self.assertFalse(path.exists())

    def test_frequent_same_id_saves_still_hit_lifetime_bound(self):
        # Lifetime, not inactivity: repeated saves inside the window must not
        # postpone rotation once total elapsed lifetime crosses the bound.
        from mizu.engine_config import rotation_due, save_session
        config = dataclasses.replace(
            self.config, limits=dataclasses.replace(self.config.limits, session_max_age_seconds=60))
        path = save_worker_session(self, {"tokens": 0})
        project = self.replace_project(config)
        record = read_json(path)
        record["created_at"] = 0
        path.write_text(json.dumps(record))
        save_session(path, "test-session", {"tokens": 1})
        kept = read_json(path)
        self.assertEqual(kept["created_at"], 0)
        due, reason = rotation_due(config.limits, kept)
        self.assertTrue(due)
        self.assertIn("age", reason)
        capture = Capture()
        result = Engine(config, driver=capture).run(project, "worker")
        record_proj = projection(self, result["run"])
        self.assertEqual(record_proj["prompt_mode"], "full")
        self.assertIn("age", record_proj["rotation"])
        self.assertFalse(path.exists())

    def test_invalid_prior_session_never_renews_lifetime(self):
        ctx = self.context("worker")
        settings = effective(self.config, ctx.role, ctx.role.profile)
        path, _ = session_record(ctx, ctx.role.profile, settings)
        base = {"id": "test-session", "usage": {}, "generation": 0}
        invalid = [json.dumps({**base, "created_at": value}) for value in (False, -1, "0", 10**400)]
        duplicate = '{"id":"old","id":"new","generation":0,"usage":{},"created_at":0}'
        for raw in ("null", "{", json.dumps(base), duplicate, *invalid):
            with self.subTest(raw=raw):
                path.write_text(raw)
                with self.assertRaises(ConfigError):
                    session_record(ctx, ctx.role.profile, settings)
                for identifier in ("test-session", "other"):
                    with self.assertRaises(ConfigError):
                        save_session(path, identifier, {})
                self.assertEqual(path.read_text(), raw)
        from mizu.runtime import session_prompt
        raw = json.dumps({**base, "created_at": 0})
        path.write_text(raw)
        with patch("mizu.fs.safe_read_managed", side_effect=PermissionError):
            with self.assertRaises(ConfigError):
                session_prompt(ctx, ctx.role, ctx.run_dir)
            with self.assertRaises(ConfigError):
                save_session(path, "test-session", {})
        self.assertEqual(path.read_text(), raw)

    def test_new_id_resets_lifetime_clock(self):
        path = save_worker_session(self, {"tokens": 0})
        old = time.time() - 120
        record = read_json(path)
        record["created_at"] = old
        from mizu.fs import write_json as _write_json
        _write_json(path, record)
        # A different conversation id mints a fresh creation time.
        save_session(path, "other-session", {"tokens": 0})
        fresh = read_json(path)["created_at"]
        self.assertGreater(fresh, old)
        self.assertAlmostEqual(fresh, time.time(), delta=10.0)

    def test_repeated_no_progress_rotates_on_next_admitted_dispatch(self):
        from mizu.runtime import session_prompt
        from mizu.engine_config import session_generation
        config = dataclasses.replace(
            self.config, limits=dataclasses.replace(
                self.config.limits, no_progress_recovery_after=2))
        ctx = self.context("worker")
        ctx.config = config
        path = save_worker_session(self, {"tokens": 0})
        progress = progress_record({}, "worker", ctx.config.limits.progress_signals, {},
                                   ready_work=None, ready_work_signature=None,
                                   ready_inventory={"status": "unknown"})
        ctx.snapshot = {**ctx.snapshot, "outcome": "continue", "progress": progress,
                        "finish_effects": outcome_effects(ctx.config, ctx.role).pin("continue")}
        _, mode, _, rotation, _ = session_prompt(ctx, ctx.role, ctx.run_dir)
        self.assertEqual(mode, "delta")
        self.assertIsNone(rotation)
        self.assertTrue(path.is_file())
        progress["no_progress_count"] = 2
        ctx.snapshot = {**ctx.snapshot, "progress": progress}
        prompt, mode, _, rotation, _ = session_prompt(ctx, ctx.role, ctx.run_dir)
        self.assertEqual(mode, "full")
        self.assertNotIn("goal", json.loads(prompt))
        self.assertEqual(json.loads(prompt)["goal_digest"], ctx.goal_digest)
        self.assertIn("no-progress units 2 >=2", rotation["reason"])
        self.assertEqual(session_generation(path.parent), 1)
        self.assertFalse(path.exists())

    def test_persistent_observer_recovers_from_its_own_cursor(self):
        roles = dict(self.config.roles)
        roles["searcher"] = dataclasses.replace(roles["searcher"], profile=roles["worker"].profile)
        config = dataclasses.replace(self.config, roles=roles, limits=dataclasses.replace(
            self.config.limits, no_progress_recovery_after=1))
        engine = Engine(config, driver=Capture())
        engine.run(self.project, "searcher")  # Initial operator wake counts as input.
        empty = engine.run(self.project, "searcher")
        self.assertFalse(projection(self, empty["run"])["rotation"])
        result = engine.run(self.project, "searcher")
        self.assertIn("no-progress units 1", projection(self, result["run"])["rotation"])

    def test_no_progress_recovery_rotates_even_without_saved_session_id(self):
        from mizu.runtime import session_prompt
        from mizu.engine_config import session_generation
        ctx = self.context("worker")
        settings = effective(ctx.config, ctx.role, ctx.role.profile)
        path, saved = session_record(ctx, ctx.role.profile, settings)
        self.assertIsNone(saved)
        self.assertFalse(path.exists())
        progress = progress_record({}, "worker", ctx.config.limits.progress_signals, {},
                                   ready_work=None, ready_work_signature=None,
                                   ready_inventory={"status": "unknown"})
        progress["no_progress_count"] = 2
        ctx.snapshot = {**ctx.snapshot, "outcome": "continue", "progress": progress,
                        "finish_effects": outcome_effects(ctx.config, ctx.role).pin("continue")}
        _, mode, _, rotation, _ = session_prompt(ctx, ctx.role, ctx.run_dir)
        self.assertEqual(mode, "full")
        self.assertIn("no-progress units 2", rotation["reason"])
        self.assertEqual(session_generation(path.parent), 1)
        self.assertFalse(path.exists())

    def test_token_bound_rotates_to_a_fresh_full_prompt(self):
        config = dataclasses.replace(
            self.config, limits=dataclasses.replace(self.config.limits, session_max_tokens=10))
        project = self.replace_project(config)
        save_worker_session(self, {"tokens": 11})
        capture = Capture()
        result = Engine(config, driver=capture).run(project, "worker")
        decoded = json.loads(capture.prompts[0])
        self.assertNotIn("goal", decoded)
        self.assertEqual(decoded["goal_digest"], self.project.snapshots.get()["goal_digest"])
        record = projection(self, result["run"])
        self.assertEqual(record["prompt_mode"], "full")
        self.assertIn("tokens", record["rotation"])

    def test_cost_bound_rotates_to_a_fresh_full_prompt(self):
        config = dataclasses.replace(
            self.config, limits=dataclasses.replace(self.config.limits, session_max_cost_usd=1.5))
        project = self.replace_project(config)
        save_worker_session(self, {"model": {"costUSD": 2.0}})
        capture = Capture()
        result = Engine(config, driver=capture).run(project, "worker")
        record = projection(self, result["run"])
        self.assertEqual(record["prompt_mode"], "full")
        self.assertIn("cost", record["rotation"])

    def test_ephemeral_profile_always_receives_full_prompt(self):
        capture = Capture()
        result = Engine(self.config, driver=capture).run(self.project, "searcher")
        decoded = json.loads(capture.prompts[0])
        self.assertNotIn("goal", decoded)
        self.assertEqual(decoded["goal_digest"], self.project.snapshots.get()["goal_digest"])
        record = projection(self, result["run"])
        self.assertEqual(record["prompt_mode"], "full")
        self.assertEqual(record["session_key"], "")


class RotationFailureTests(Fixture):
    def _due_session(self, age_seconds=1, backdate=10):
        import dataclasses, os, time
        config = dataclasses.replace(
            self.config, limits=dataclasses.replace(self.config.limits, session_max_age_seconds=age_seconds))
        project = self.replace_project(config)
        path = save_worker_session(self, {"tokens": 0})
        old = time.time() - backdate
        from mizu.fs import read_json as _read_json, write_json as _write_json
        record = _read_json(path)
        record["created_at"] = old
        _write_json(path, record)
        return config, project, path

    def test_due_rotation_generation_failure_fails_without_dispatch(self):
        import unittest.mock
        from mizu import fs as fs_mod
        config, project, path = self._due_session()
        real = fs_mod.write_json
        def flaky(target, *args, **kwargs):
            from pathlib import Path as _Path
            if _Path(target).name == "generation.json":
                raise OSError("injected generation failure")
            return real(target, *args, **kwargs)
        capture = Capture()
        with unittest.mock.patch.object(fs_mod, "write_json", side_effect=flaky):
            with self.assertRaises(OSError):
                Engine(config, driver=capture).run(project, "worker")
        # Zero driver admission and no successful completion.
        self.assertEqual(capture.prompts, [])
        # Failed bump changes nothing: the old conversation stays resumable
        # for the next dispatch to retry the due rotation, never admitted now.
        self.assertTrue(path.is_file())

    def test_due_rotation_unlink_failure_fails_without_dispatch(self):
        import unittest.mock
        from pathlib import Path as _Path
        config, project, path = self._due_session()
        real_unlink = _Path.unlink
        def flaky_unlink(self, *args, **kwargs):
            if self.name == "session.json":
                raise OSError("injected unlink failure")
            return real_unlink(self, *args, **kwargs)
        capture = Capture()
        with unittest.mock.patch.object(_Path, "unlink", autospec=True,
                                        side_effect=lambda s, *a, **k: flaky_unlink(s, *a, **k)):
            with self.assertRaises(OSError):
                Engine(config, driver=capture).run(project, "worker")
        self.assertEqual(capture.prompts, [])
        # The old ID must not resume even if the age policy is later disabled.
        from mizu.engine_config import read_session
        self.assertTrue(path.exists())
        self.assertIsNone(read_session(path))
        save_session(path, "replacement", {})
        self.assertEqual(read_session(path)["generation"], 1)
        (path.parent / "generation.json").unlink()
        with self.assertRaises(ConfigError):
            read_session(path)


class SessionTotalsTests(unittest.TestCase):
    """Native per-engine shapes total exactly once (review 7837a1c0)."""

    def test_claude_cache_tokens_are_counted(self):
        from mizu.engine_config import session_token_total
        saved = {"usage": {"my-model": {"inputTokens": 10, "outputTokens": 5,
                                        "cacheReadInputTokens": 100,
                                        "cacheCreationInputTokens": 50}}}
        self.assertEqual(session_token_total(saved), 165)

    def test_codex_flat_total_is_used_verbatim(self):
        from mizu.engine_config import session_token_total
        saved = {"usage": {"inputTokens": 1, "outputTokens": 2,
                           "cachedInputTokens": 3, "reasoningOutputTokens": 4,
                           "totalTokens": 10}}
        self.assertEqual(session_token_total(saved), 10)

    def test_aggregates_win_without_double_count(self):
        from mizu.engine_config import session_token_total, session_cost_total
        saved = {"usage": {"m": {"totalTokens": 100, "inputTokens": 60, "outputTokens": 40}}}
        self.assertEqual(session_token_total(saved), 100)
        saved = {"usage": {"costUSD": 2.0, "m": {"costUSD": 2.0}}}
        self.assertEqual(session_cost_total(saved), 2.0)
        saved = {"usage": {"m": {"costUSD": 1.0, "cost_estimate_usd": 1.0}}}
        self.assertEqual(session_cost_total(saved), 1.0)


class SnapshotRevivalTests(Fixture):
    def test_omitted_snapshot_revives_by_exact_id(self):
        # The recent window omits old snapshots, but an exact pinned id
        # revives the full integrity-checked record: omitted blocks
        # return without re-deriving them.
        ids = []
        for i in range(8):
            (self.project.workspace / "app.py").write_bytes(
                f"VALUE = {i}\n".encode())
            record = self.project.snapshots.create(
                self.project.snapshots.capture_files(
                    self.project.workspace),
                goal=self.project.goal, state="next", run=None,
                outcome="wait", summary=f"snap {i}")
            self.project.snapshots.publish(record)
            ids.append(record["id"])
        current = self.project.snapshots.get()
        window = self.project.snapshots.history(
            current["id"], self.config.limits.prompt_snapshots)
        self.assertNotIn(ids[0], [entry["id"] for entry in window])
        revived = self.project.snapshots.get(ids[0])
        self.assertEqual(revived["id"], ids[0])
        self.assertEqual(revived["summary"], "snap 0")



if __name__ == "__main__":
    unittest.main()
