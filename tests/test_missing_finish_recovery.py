"""Missing-finish session rotation: stuck persistent sessions restart fresh."""
import dataclasses
import json

from mizu_development import open_pages
from support import external_wait, Fixture, ScriptDriver
from mizu.engine_config import effective, session_generation, session_record, save_session
from mizu.errors import MissingFinish, ProtocolError
from mizu.fs import read_json
from mizu.runtime import Engine
from mizu.scoped_pause import is_paused, read_pauses


FINISH = {"outcome": "wait", "summary": "Exact saved work", "state": "Next step is explicit.", "wait_seconds": 13}


class NoFinishDriver:
    requires_sandbox = False

    def __init__(self):
        self.context = None
        self.calls = 0

    def execute(self, context, prompt, *, profile=None):
        self.calls += 1
        self.context = context
        context.handle("_hello", {})
        context.handle("_budget", {"sequence": 1})
        context.handle("_request_done", {"sequence": 1})
        return {}


def seed_open_work(project):
    return project.work_items.create(idempotency_key="do-the-thing", title="Do the thing",
                                     actor="worker")["record"]["work_item"]["id"]


def block_open_work(context, _prompt, _profile):
    """Give the fixture's ready work a real observable wait before parking."""
    page = context.handle("work_items_read", {"limit": 100})
    for item in page["items"]:
        if item["status"] == "open":
            context.handle("work_items_transition", {
                "id": item["id"], "expected_rev": item["rev"], "status": "blocked",
                "wait": external_wait(context.project),
            })


def save_worker_session(fixture):
    ctx = fixture.context("worker")
    settings = effective(fixture.config, ctx.role, ctx.role.profile)
    path, _ = session_record(ctx, ctx.role.profile, settings)
    save_session(path, "test-session", {"tokens": 0})
    return path


def health(project, role="worker"):
    return read_json(project.root / "health" / f"{role}.json", {})


def streak(project, role="worker"):
    return health(project, role).get("consecutive_missing_finish", 0)


class MissingFinishRecoveryTests(Fixture):
    def test_consecutive_missing_finish_rotates_with_open_work(self):
        seed_open_work(self.project)
        path = save_worker_session(self)
        # Two consecutive missing-finish failures reach the default threshold (2).
        for _ in range(2):
            driver = NoFinishDriver()
            with self.assertRaises(MissingFinish):
                Engine(self.config, driver=driver).run(self.project, "worker")
        self.assertEqual(streak(self.project), 2)
        self.assertEqual(health(self.project)["consecutive_failures"], 2)
        self.assertFalse(self.project.control()["paused"])
        # Next admitted unit rotates to a fresh conversation before dispatch.
        capture = ScriptDriver(callback=block_open_work)
        result = Engine(self.config, driver=capture).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        run_dir = self.project.root / "runs" / result["run"]
        rotation = read_json(run_dir / "rotation.json")
        self.assertTrue(rotation["rotated"])
        self.assertIn("missing-finish units 2 >=2", rotation["reason"])
        self.assertEqual(rotation["generation"], 1)
        self.assertEqual(session_generation(path.parent), 1)
        self.assertFalse(path.exists())
        projection = read_json(run_dir / "prompt_projection.json")
        self.assertEqual(projection["prompt_mode"], "full")
        self.assertIn("missing-finish units 2 >=2", projection["rotation"])
        # A sealed unit resets the streak.
        self.assertEqual(streak(self.project), 0)
        self.assertEqual(health(self.project)["consecutive_failures"], 0)
        self.assertEqual(open_pages.page_ready(self.project.work_items, limit=10)["items"], [])

    def test_consecutive_finish_only_units_rotate_with_open_work(self):
        seed_open_work(self.project)
        path = save_worker_session(self)
        # ScriptDriver seals with a wait and no tool call besides finish.
        for _ in range(2):
            result = Engine(self.config, driver=ScriptDriver()).run(self.project, "worker")
            self.assertEqual(result["status"], "completed")
        self.assertEqual(health(self.project)["consecutive_finish_only"], 2)
        # The next admitted unit rotates before dispatch: the transcript that
        # only parked is not continued.
        result = Engine(self.config, driver=ScriptDriver()).run(self.project, "worker")
        run_dir = self.project.root / "runs" / result["run"]
        rotation = read_json(run_dir / "rotation.json")
        self.assertTrue(rotation["rotated"])
        self.assertIn("finish-only units 2 >=2", rotation["reason"])
        self.assertEqual(session_generation(path.parent), 1)
        self.assertFalse(path.exists())

    def test_real_tool_activity_resets_finish_only_streak(self):
        seed_open_work(self.project)
        Engine(self.config, driver=ScriptDriver()).run(self.project, "worker")
        self.assertEqual(health(self.project)["consecutive_finish_only"], 1)
        Engine(self.config, driver=ScriptDriver(
            callback=lambda context, prompt, profile: context.handle(
                "work_items_read", {"limit": 1}))).run(self.project, "worker")
        self.assertEqual(health(self.project)["consecutive_finish_only"], 0)

    def test_success_resets_streak(self):
        seed_open_work(self.project)
        with self.assertRaises(MissingFinish):
            Engine(self.config, driver=NoFinishDriver()).run(self.project, "worker")
        self.assertEqual(streak(self.project), 1)
        result = Engine(self.config, driver=ScriptDriver(callback=block_open_work)).run(
            self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(streak(self.project), 0)
        self.assertEqual(health(self.project)["consecutive_failures"], 0)
        self.assertEqual(open_pages.page_ready(self.project.work_items, limit=10)["items"], [])

    def test_non_missing_failure_resets_streak(self):
        seed_open_work(self.project)
        with self.assertRaises(MissingFinish):
            Engine(self.config, driver=NoFinishDriver()).run(self.project, "worker")
        self.assertEqual(streak(self.project), 1)

        class BoomDriver:
            requires_sandbox = False

            def execute(self, context, prompt, *, profile=None):
                context.handle("_hello", {})
                context.handle("_budget", {"sequence": 1})
                raise ProtocolError("synthetic transport fault")

        with self.assertRaises(ProtocolError):
            Engine(self.config, driver=BoomDriver()).run(self.project, "worker")
        self.assertEqual(streak(self.project), 0)
        self.assertEqual(health(self.project)["consecutive_failures"], 2)

    def test_no_open_work_never_rotates(self):
        # Empty queue: no open work at all.
        path = save_worker_session(self)
        for _ in range(2):
            with self.assertRaises(MissingFinish):
                Engine(self.config, driver=NoFinishDriver()).run(self.project, "worker")
        self.assertEqual(streak(self.project), 2)
        result = Engine(self.config, driver=ScriptDriver()).run(self.project, "worker")
        run_dir = self.project.root / "runs" / result["run"]
        self.assertFalse((run_dir / "rotation.json").exists())
        self.assertEqual(session_generation(path.parent), 0)
        projection = read_json(run_dir / "prompt_projection.json")
        self.assertNotIn("missing-finish", projection.get("rotation", ""))

    def test_fully_blocked_queue_never_rotates(self):
        item_id = seed_open_work(self.project)
        self.project.work_items.transition(
            item_id, expected_rev=1, status="blocked", actor="worker",
                wait=external_wait(self.project))
        page = self.project.work_items.page_open(limit=100)
        self.assertTrue(page["total"] >= 1)
        self.assertTrue(all(row["status"] == "blocked" for row in page["items"]))
        path = save_worker_session(self)
        for _ in range(2):
            with self.assertRaises(MissingFinish):
                Engine(self.config, driver=NoFinishDriver()).run(self.project, "worker")
        self.assertEqual(streak(self.project), 2)
        result = Engine(self.config, driver=ScriptDriver()).run(self.project, "worker")
        run_dir = self.project.root / "runs" / result["run"]
        self.assertFalse((run_dir / "rotation.json").exists())
        self.assertEqual(session_generation(path.parent), 0)

    def test_rotated_session_failure_still_hits_brake(self):
        limits = dataclasses.replace(self.config.limits, failure_pause_scope="project",
                                     max_failures=3)
        config = dataclasses.replace(self.config, limits=limits)
        self.config = config
        self.project.config = config
        seed_open_work(self.project)
        save_worker_session(self)
        for _ in range(2):
            with self.assertRaises(MissingFinish):
                Engine(config, driver=NoFinishDriver()).run(self.project, "worker")
        self.assertFalse(self.project.control()["paused"])
        self.assertEqual(read_pauses(self.project), [])
        # The rotated session also fails missing: the third identical failure
        # reaches the configured threshold and records a durable scoped pause.
        with self.assertRaises(MissingFinish):
            Engine(config, driver=NoFinishDriver()).run(self.project, "worker")
        final = health(self.project)
        self.assertEqual(final["consecutive_failures"], 3)
        self.assertEqual(final.get("consecutive_missing_finish"), 3)
        self.assertTrue(is_paused(self.project, "worker"))
        pauses = read_pauses(self.project)
        self.assertEqual([r["name"] for r in pauses], ["failure-project"])
        self.assertFalse(self.project.control()["paused"])
        self.assertNotIn("pause_cause", self.project.control())
