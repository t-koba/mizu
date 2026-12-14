"""Ready probe and parked writer liveness live in shipped development policy."""
import unittest

from mizu import runtime
from mizu_development import open_pages as policy
from mizu_development.progress import PROGRESS_SIGNALS


class FakeRole:
    def __init__(self, name='worker', capabilities=('work_items_transition',)):
        self.name = name
        self.workspace = 'read'
        self.capabilities = frozenset(capabilities)
        self.context_include = ()
        self.context_exclude = ()


class FakeStore:
    def __init__(self, page):
        self.page = page
        self.calls = []
        self.admission_calls = []

    def page_ready(self, **kwargs):
        self.calls.append(kwargs)
        return self.page

    def ready_admission(self, **kwargs):
        self.admission_calls.append(kwargs)
        return self.page


class FakeProject:
    def __init__(self, page):
        self.work_items = FakeStore(page)


def _progress(role, **extra):
    record = {
        'schema': 1, 'signals': {name: False for name in PROGRESS_SIGNALS},
        'selected': [], 'role': role, 'has_progress': False,
        'no_progress_count': 1, 'obligations_digest': '0' * 64,
        'recorded_at': '2026-01-01T00:00:00+00:00',
    }
    record.update(extra)
    return record


class WorkReadinessOwnerTests(unittest.TestCase):
    def test_ready_probes_belong_to_development_policy(self):
        for name in ('_has_ready_work', '_ready_work_observation', '_writer_wait_liveness'):
            self.assertEqual(getattr(policy, name).__module__, policy.__name__)
            self.assertFalse(hasattr(runtime, name))

    def test_has_ready_work_needs_the_capability_and_reads_one_row(self):
        project = FakeProject({'items': [{'id': 'wi_1'}]})
        reader = FakeRole(capabilities=())
        self.assertFalse(policy._has_ready_work(project, reader))
        self.assertEqual(project.work_items.calls, [])
        self.assertTrue(policy._has_ready_work(project, FakeRole()))
        self.assertEqual(project.work_items.calls,
                         [{'limit': 1, 'role_name': 'worker'}])
        project.work_items.page = {'items': []}
        self.assertFalse(policy._has_ready_work(project, FakeRole()))
        self.assertEqual(project.work_items.calls[-1],
                         {'limit': 1, 'role_name': 'worker'})

    def test_presence_needs_only_items_while_change_needs_signature(self):
        # Presence reads items even when the change signature is absent.
        # Admission uses the indexed aggregate, not the one-row page scan.
        project = FakeProject({'items': [{'id': 'wi_1'}]})
        self.assertTrue(policy._has_ready_work(project, FakeRole()))
        self.assertEqual(
            policy._ready_work_observation(project, {}, FakeRole()),
            (False, False))
        self.assertEqual(len(project.work_items.calls), 1)
        self.assertEqual(len(project.work_items.admission_calls), 1)

    def test_observation_fails_closed_on_malformed_progress(self):
        project = FakeProject({'signature': 'a' * 64, 'total': 1})
        self.assertEqual(policy._ready_work_observation(
            project, {'progress': {'schema': 3}}, FakeRole()), (False, False))
        self.assertEqual(project.work_items.calls, [])

    def test_observation_scopes_prior_receipts_to_the_current_role(self):
        progress = _progress(
            'reporter', schema=4, ready_work=False, ready_work_signature='1' * 64,
            wait_resolution_tokens=['wi_' + 'a' * 32 + ':1'])
        store = FakeStore({'signature': 'b' * 64, 'total': 1})
        self.assertEqual(policy._ready_work_observation(
            object(), {'progress': progress}, FakeRole(), work_items=store), (True, True))
        self.assertEqual(store.admission_calls, [{'role_name': 'worker'}])
        self.assertEqual(store.calls, [])


if __name__ == '__main__':
    raise SystemExit(unittest.main())
