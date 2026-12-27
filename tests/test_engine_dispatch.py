"""Preview behavior for Engine dispatch."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mizu.errors import Denied
from mizu.runtime import Engine
from support import Fixture


class EngineDispatchTests(unittest.TestCase):
    def test_preview_uses_the_bounded_selection_prepare_path(self):
        snapshot = {"id": "snapshot"}
        role = SimpleNamespace(profile="configured", selector=(("code", "python"),))
        config = SimpleNamespace(roles={"reader": role})
        project = SimpleNamespace(roles={"reader": True},
                                  snapshots=SimpleNamespace(get=lambda: snapshot))
        engine = Engine(config)
        with patch("mizu.classification.prepare", return_value={"profile": "selected"}) as prepare:
            result = engine.preview(project, "reader", {"hint": "value"})
        prepare.assert_called_once_with(engine, project, role, snapshot, {"hint": "value"}, preview=True)
        self.assertEqual(result, {"profile": "selected"})
        role.selector = None
        self.assertEqual(engine.preview(project, "reader"),
                         {"profile": "configured", "selector": None})
        with self.assertRaisesRegex(Denied, "Role is not enabled"):
            engine.preview(project, "absent")


class WorkerWaitRouteTests(Fixture):
    def test_queue_holder_dispatch_skips_direct_wait_scan(self):
        engine = Engine(self.config)
        role = self.config.roles["worker"]
        with patch("mizu_development.work_wait_results.direct_pages",
                   side_effect=AssertionError("duplicate wait scan")):
            state = engine._dispatch_state(self.project, "worker", role,
                                           event_trigger=False, prepare=False)
        self.assertEqual(state["wait_manifests"], {})
        self.assertEqual(state["wait_events"], [])


if __name__ == "__main__":
    unittest.main()
