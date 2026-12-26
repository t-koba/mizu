"""Focused owner tests for bounded role-admission facts."""
import unittest


class RoleAdmissionOwnerTests(unittest.TestCase):
    def test_on_change_observation_requires_the_current_cursor_schema(self):
        snapshot = {"id": "a" * 64, "code_digest": "b" * 64}
        unversioned = {"snapshot": snapshot["id"], "code_digest": snapshot["code_digest"]}
        current = {"schema": 1, **unversioned}
        from types import SimpleNamespace
        from mizu.wake_evidence import observed
        project = SimpleNamespace(config=SimpleNamespace(cursor_evidence=lambda *_: None))
        self.assertFalse(observed(project, "reader", unversioned, snapshot))
        self.assertFalse(observed(project, "reader", {"schema": 1, "snapshot": snapshot["id"]}, snapshot))
        self.assertTrue(observed(project, "reader", current, snapshot))
