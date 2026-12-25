"""Focused owner tests for bounded role-admission facts and their runtime seam."""
import unittest
from unittest.mock import patch

from mizu import role_admission, runtime
from mizu.config import OutcomeEffects
from mizu_development.finish import progress_record

OWNED = ('_progress_self_admits', '_on_change_observed',
         '_receipt_wait_due', '_role_events_due')


def _progress(role):
    return progress_record({}, role, (), {}, "continue", ready_work=None,
                           ready_work_signature=None, ready_inventory=None)


class RoleAdmissionOwnerTests(unittest.TestCase):
    def test_runtime_reexports_owner_functions_by_identity(self):
        for name in OWNED:
            with self.subTest(name=name):
                self.assertIs(getattr(runtime, name), getattr(role_admission, name))

    def test_on_change_observation_requires_the_current_cursor_schema(self):
        snapshot = {"id": "a" * 64, "code_digest": "b" * 64}
        unversioned = {"snapshot": snapshot["id"], "code_digest": snapshot["code_digest"]}
        current = {"schema": 1, **unversioned}
        self.assertFalse(role_admission._on_change_observed(unversioned, snapshot))
        self.assertTrue(role_admission._on_change_observed(current, snapshot))

    def test_progress_self_admits_refuses_foreign_and_non_continue(self):
        foreign = {'outcome': 'continue', 'finish_effects': OutcomeEffects().pin('continue'), 'progress': _progress('other')}
        with patch.object(role_admission, 'progress_disposition',
                          side_effect=AssertionError('no disposition read')):
            self.assertFalse(role_admission._progress_self_admits(foreign, None, 'writer'))
        done = {'outcome': 'done', 'finish_effects': OutcomeEffects().pin('done'), 'progress': _progress('writer')}
        with patch.object(role_admission, 'progress_disposition',
                          side_effect=AssertionError('no progress read')):
            self.assertFalse(role_admission._progress_self_admits(done, None, 'writer'))

    def test_progress_self_admits_only_on_explicit_self_admit_disposition(self):
        record = {'outcome': 'continue', 'finish_effects': OutcomeEffects().pin('continue'), 'progress': _progress('writer')}
        # Any evidence-gap or non-self-admitting disposition must fail closed:
        # a reevaluate is an evidence gap, never proof of progress.
        for disposition in ('reevaluate', 'not_applicable', 'parked_no_progress'):
            with self.subTest(disposition=disposition):
                with patch.object(role_admission, 'progress_disposition',
                                  return_value=disposition):
                    self.assertFalse(
                        role_admission._progress_self_admits(record, None, 'writer'))
        # Only an explicit self_admit_* disposition may admit the run.
        for disposition in ('self_admit_progress', 'self_admit_allowance',
                            'self_admit_backoff'):
            with self.subTest(disposition=disposition):
                with patch.object(role_admission, 'progress_disposition',
                                  return_value=disposition):
                    self.assertTrue(
                        role_admission._progress_self_admits(record, None, 'writer'))


if __name__ == '__main__':
    unittest.main()
