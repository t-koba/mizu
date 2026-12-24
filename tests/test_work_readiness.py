"""Ready-page and parked-writer liveness live in shipped development policy."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mizu import runtime
from mizu_development.work_history import WorkItems
from mizu_development import open_pages as policy


class FakeRole:
    def __init__(self, name='worker', capabilities=('work_items_transition',)):
        self.name = name
        self.workspace = 'read'
        self.capabilities = frozenset(capabilities)
        self.context_include = ()
        self.context_exclude = ()


class WorkReadinessOwnerTests(unittest.TestCase):
    def test_ready_probes_belong_to_development_policy(self):
        for name in ('page_ready', '_has_ready_work',
                     '_writer_wait_liveness'):
            self.assertEqual(getattr(policy, name).__module__, policy.__name__)
            self.assertFalse(hasattr(runtime, name))

        self.assertFalse(hasattr(WorkItems, 'page_ready'))


class WorkReadinessProbeTests(unittest.TestCase):
    def setUp(self):
        self.project = SimpleNamespace(work_items=object())
        self.page = self.enterContext(patch.object(policy, 'page_ready', autospec=True))

    def test_has_ready_work_needs_the_capability_and_reads_one_row(self):
        self.page.return_value = {'items': []}
        self.assertFalse(policy._has_ready_work(self.project, FakeRole(capabilities=())))
        self.page.assert_not_called()
        self.assertFalse(policy._has_ready_work(self.project, FakeRole()))
        self.page.assert_called_once_with(self.project.work_items, limit=1, role_name='worker')

    def test_event_admission_uses_initial_cursor_but_rejects_malformed_progress(self):
        with patch.object(policy, 'ready_work_event_signature', return_value='c' * 64):
            self.assertTrue(policy.ready_work_event_changed(
                self.project.work_items, {}, 'reviewer', 'work_history'))
            self.assertFalse(policy.ready_work_event_changed(
                self.project.work_items, {'progress': {'schema': 3}}, 'reviewer', 'work_history'))
            self.assertFalse(policy.ready_work_event_changed(
                self.project.work_items, None, 'reviewer', 'work_history'))
