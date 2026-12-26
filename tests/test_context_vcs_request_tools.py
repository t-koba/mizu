"""Coverage refusals before provider dispatch."""
import unittest
from unittest.mock import Mock, patch

from mizu_development.ci_requests import request_id
from mizu_development import vcs_request_tool
from mizu.errors import Denied

PUB = "a" * 64
SHA = "b" * 40
REQUEST = request_id(PUB, SHA, ["ci"])
RECEIPT = {"publication_id": PUB, "published_sha": SHA}


def _coverage_context(capabilities=("work_items_transition",), poll=True):
    context = Mock()
    context.role.capabilities = set(capabilities)
    context.config.vcs = {"poll_enabled": poll, "command": ["git"] if poll else "",
                          "wait_driver": "vcs_wait" if poll else ""}
    return context


class InvalidCoveredItemsTests(unittest.TestCase):
    def test_empty_coverage_is_allowed(self):
        context = _coverage_context(capabilities=(), poll=False)
        self.assertEqual(vcs_request_tool._covered_waits(context, None, RECEIPT, REQUEST), [])

    def test_invalid_covered_item_shapes_are_refused_before_normalization(self):
        item = {"id": "wi_" + "0" * 32, "rev": 1, "checks": ["unit"]}
        cases = (
            (_coverage_context(), [item] * 17, "A CI request covers at most 16 work items"),
            (_coverage_context(), {}, "A CI request covers at most 16 work items"),
            (_coverage_context(capabilities=()), [item],
             "Covering work items requires the work-item capability"),
            (_coverage_context(poll=False), [item],
             "Covering work items requires automatic VCS polling and a host wait driver"),
        )
        for context, raw, message in cases:
            with self.subTest(message=message), \
                    patch("mizu_development.ci_waits.normalize") as normalize:
                with self.assertRaisesRegex(Denied, message):
                    vcs_request_tool._covered_waits(context, raw, RECEIPT, REQUEST)
                normalize.assert_not_called()

    def test_duplicate_and_oversized_coverage_are_refused(self):
        wait = {"kind": "ci", "publication_id": PUB, "branch": "published",
                "sha": SHA, "checks": [], "request_id": REQUEST}
        context = _coverage_context()
        one = {"id": "wi_" + "0" * 32, "rev": 1, "checks": []}
        with patch("mizu_development.ci_waits.normalize", return_value=wait) as normalize:
            with self.assertRaisesRegex(Denied, "Duplicate covered work item"):
                vcs_request_tool._covered_waits(context, [one, one], RECEIPT, REQUEST)
            normalize.assert_called_once()
        # Sixteen items whose records push the canonical set past the moved bound.
        bulky = [{"id": "wi_%032d" % i, "rev": "r" * 200, "checks": []} for i in range(16)]
        with patch("mizu_development.ci_waits.normalize", return_value=wait):
            with self.assertRaisesRegex(Denied, "The covered work-item set exceeds 2048 UTF-8 bytes"):
                vcs_request_tool._covered_waits(context, bulky, RECEIPT, REQUEST)


def _state_context(items):
    context = Mock()
    context.project.work_items.get.side_effect = items.__getitem__
    return context


def _wait_entry(item_id, rev=1, wait=None):
    wait = wait if wait is not None else {"kind": "ci"}
    return {"id": item_id, "rev": rev, "wait": wait, "input": wait}


class CoverageCannotTakeWaitTests(unittest.TestCase):
    def test_finished_and_foreign_wait_items_are_refused_without_transition(self):
        blocked_wait = {"kind": "code_change"}
        items = {
            "done": {"status": "done", "rev": 1},
            "dropped": {"status": "dropped", "rev": 1},
            "blocked": {"status": "blocked", "rev": 1, "wait": blocked_wait},
        }
        context = _state_context(items)
        for item_id, rev in (("done", 1), ("dropped", 1), ("blocked", 1)):
            with self.subTest(item_id=item_id):
                with self.assertRaisesRegex(
                        Denied, "Covered work item %s cannot take the CI wait" % item_id):
                    vcs_request_tool._coverage_state(
                        context, [_wait_entry(item_id, rev)], "req-1", register=False)
        context.project.work_items.transition.assert_not_called()

    def test_a_moved_revision_is_refused_before_registration(self):
        context = _state_context({"moved": {"status": "open", "rev": 7}})
        with self.assertRaisesRegex(Denied, "Covered work item moved changed; "):
            vcs_request_tool._coverage_state(
                context, [_wait_entry("moved", 1)], "req-1", register=False)
        context.project.work_items.transition.assert_not_called()

    def test_an_already_registered_item_reports_waiting_without_a_second_transition(self):
        wait = {"kind": "ci", "publication_id": PUB}
        context = _state_context({"held": {"status": "blocked", "rev": 2, "wait": wait}})
        state = vcs_request_tool._coverage_state(
            context, [_wait_entry("held", 2, wait)], "req-1", register=True)
        self.assertEqual(state["waiting"], ["held"])
        self.assertEqual(state["registered"], [])
        context.project.work_items.transition.assert_not_called()


if __name__ == "__main__":
    unittest.main()
