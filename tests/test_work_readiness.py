"""Ready probe and parked writer liveness live in shipped development policy."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mizu import runtime
from mizu.work_items import WorkItems
from mizu_development import open_pages as policy
from mizu_development.finish import progress_record


class FakeRole:
    def __init__(self, name='worker', capabilities=('work_items_transition',)):
        self.name = name
        self.workspace = 'read'
        self.capabilities = frozenset(capabilities)
        self.context_include = ()
        self.context_exclude = ()


class WorkReadinessOwnerTests(unittest.TestCase):
    def test_ready_probes_belong_to_development_policy(self):
        for name in ('page_ready', 'ready_admission', '_has_ready_work',
                     '_ready_work_observation', '_writer_wait_liveness'):
            self.assertEqual(getattr(policy, name).__module__, policy.__name__)
            self.assertFalse(hasattr(runtime, name))

        for name in ('page_ready', 'ready_admission'):
            self.assertFalse(hasattr(WorkItems, name))


class WorkReadinessProbeTests(unittest.TestCase):
    def setUp(self):
        self.project = SimpleNamespace(work_items=object())
        self.page = self.enterContext(patch.object(policy, 'page_ready', autospec=True))
        self.admission = self.enterContext(patch.object(policy, 'ready_admission', autospec=True))

    def test_has_ready_work_needs_the_capability_and_reads_one_row(self):
        self.page.return_value = {'items': []}
        self.assertFalse(policy._has_ready_work(self.project, FakeRole(capabilities=())))
        self.page.assert_not_called()
        self.assertFalse(policy._has_ready_work(self.project, FakeRole()))
        self.page.assert_called_once_with(self.project.work_items, limit=1, role_name='worker')
        self.admission.assert_not_called()

    def test_presence_needs_only_items_while_change_needs_signature(self):
        self.page.return_value = {'items': [{'id': 'wi_1'}]}
        self.admission.return_value = {'total': 1}
        self.assertTrue(policy._has_ready_work(self.project, FakeRole()))
        self.assertEqual(policy._ready_work_observation(self.project, {}, FakeRole()), (False, False))
        self.page.assert_called_once_with(self.project.work_items, limit=1, role_name='worker')
        self.admission.assert_called_once_with(self.project.work_items, role_name='worker')

    def test_observation_fails_closed_on_malformed_progress(self):
        seal = progress_record({}, 'worker', (), {}, 'wait', ready_work=None,
                               ready_work_signature=None, ready_inventory={'status': 'unknown'})
        for progress in ({'schema': 3}, seal):
            self.assertEqual(policy._ready_work_observation(
                self.project, {'progress': progress}, FakeRole()), (False, False))
        self.admission.assert_not_called()
        self.page.assert_not_called()

    def test_event_cursor_uses_queue_head_without_ready_set_admission(self):
        progress = progress_record({}, 'worker', (), {}, 'wait', ready_work=None,
                                   ready_work_signature='a' * 64, ready_inventory=None,
                                   ready_work_event_signature='b' * 64)
        with (patch.object(policy, 'ready_work_event_signature', return_value='c' * 64) as event,
              patch.object(policy, 'ready_admission', return_value=None) as bounded,
              patch.object(policy, 'page_ready', side_effect=AssertionError)):
            self.assertTrue(policy.ready_work_event_changed(
                self.project.work_items, {'progress': progress}, 'worker', 'work_history',
                max_dynamic=1))
        bounded.assert_called_once_with(self.project.work_items, role_name='worker', max_dynamic=1)
        event.assert_called_once_with(self.project.work_items, 'work_history')

    def test_observation_scopes_prior_receipts_to_the_current_role(self):
        progress = progress_record({}, 'reporter', (), {}, 'wait', ready_work=None,
                                   ready_work_signature='1' * 64, ready_inventory=None)
        store = object()
        self.admission.return_value = {'signature': 'b' * 64, 'total': 1}
        self.assertEqual(policy._ready_work_observation(
            self.project, {'progress': progress}, FakeRole(), work_items=store), (True, True))
        self.admission.assert_called_once_with(store, role_name='worker')
        self.page.assert_not_called()


if __name__ == '__main__':
    raise SystemExit(unittest.main())
