"""The shipped template and example userland share the core queue model."""
import re
import shutil
import tempfile
import tomllib
import unittest
from pathlib import Path

import support  # noqa: F401  (puts src on the path)
from mizu.config import load
from mizu.errors import ConfigError
from mizu.kernel import parse_queues

ROOT = Path(__file__).resolve().parents[1]
NAMES = {"proposals", "questions", "notices", "work_history", "work_order",
         "worker_resolutions", "resolution_acks", "work_wait_results",
         "work_wait_result_acks"}


def declarations(path):
    return parse_queues(tomllib.loads(path.read_text(encoding="utf-8"))["queues"])


class ShippedQueueDeclarations(unittest.TestCase):
    def test_template_and_example_declare_the_core_queues(self):
        shipped = declarations(ROOT / "config/config.example.toml")
        example = declarations(ROOT / "examples/development/queues.toml")
        for path in ('config/config.example.toml', 'examples/development/queues.toml'):
            document = tomllib.loads((ROOT / path).read_text(encoding='utf-8'))
            self.assertEqual(document['work_tools'], {'source': 'work_history'})
            self.assertEqual(document['queue_consumers'], {'worker_resolutions': {
                'source': 'work_history', 'evaluators': ['publication_ci', 'object_resolved',
                                                        'code_change', 'snapshot_identity']},
                'observer_ready': {'source': 'work_history', 'evaluators': ['ready_set'],
                                   'roles': ['searcher', 'reviewer']}})
        self.assertEqual(set(shipped), NAMES)

        self.assertEqual(set(example), NAMES | {"worker_reminders"})
        # Questions are threads: the operator may answer, with no wake list.
        self.assertEqual(shipped["questions"], example["questions"])
        self.assertEqual(shipped["worker_resolutions"], example["worker_resolutions"])
        self.assertEqual(shipped["work_history"], example["work_history"])
        order = shipped["work_order"]
        self.assertEqual(order.write, ("host",))
        self.assertEqual(order.read, ("host", "operator"))
        self.assertEqual(order.retain_last, 1)
        history = shipped["work_history"]
        self.assertEqual(history.write, ("host",))
        self.assertEqual(history.read, ("host",))
        self.assertEqual(history.wake, ())
        self.assertEqual(history.retain_days, 0)
        self.assertIsNone(history.retain_last)
        self.assertEqual(history.replace, ())
        self.assertEqual(history.remove, ())
        self.assertFalse(history.until_ack)
        self.assertIsNone(history.ack_queue)
        self.assertEqual(set(history.fields), {"item", "ordinal", "record", "status"})
        self.assertEqual(history.query_indexes, ())
        self.assertEqual(history.fields["item"].type, "string")
        self.assertTrue(history.fields["item"].required)
        self.assertEqual(history.fields["item"].max, 35)
        self.assertEqual(history.fields["ordinal"].type, "integer")
        self.assertTrue(history.fields["ordinal"].required)
        self.assertEqual(history.fields["ordinal"].min, 1)
        self.assertEqual(history.fields["ordinal"].max, 257)
        self.assertEqual(history.fields["record"].type, "string")
        self.assertTrue(history.fields["record"].required)
        self.assertEqual(history.fields["record"].max, 131593)
        self.assertEqual(history.fields["status"].type, "string")
        self.assertFalse(history.fields["status"].required)
        self.assertEqual(history.fields["status"].max, 7)
        self.assertEqual(history.fields["status"].values,
                         ("open", "doing", "blocked", "done", "dropped"))
        self.assertEqual(shipped["resolution_acks"], example["resolution_acks"])
        reminders = example["worker_reminders"]
        self.assertEqual((reminders.write, reminders.read, reminders.wake),
                         (("role:worker", "host"), ("role:worker",), ("role:worker",)))
        self.assertTrue(reminders.generic_write)
        self.assertTrue(reminders.independent_delivery)
        self.assertTrue(reminders.fields["text"].required)
        self.assertEqual(reminders.fields["text"].max, 2048)
        for label, queues in (("template", shipped), ("example", example)):
            with self.subTest(source=label):
                self.assertTrue(queues["proposals"].generic_write)
                self.assertTrue(queues["questions"].generic_write)
        for label, queues in (("template", shipped), ("example", example)):
            with self.subTest(source=label):
                self.assertFalse(queues["notices"].generic_write)
        self.assertFalse(example["work_wait_results"].generic_write)
        for label, queues in (("template", shipped), ("example", example)):
            result_queue = queues["work_wait_results"]
            with self.subTest(source=label, queue="work_wait_results"):
                self.assertEqual(result_queue.ack_queue, "work_wait_result_acks")
                self.assertTrue(result_queue.until_ack)
                self.assertTrue(result_queue.removal_binding)
                self.assertIn("role:worker", result_queue.read)
                self.assertIn("role:worker", result_queue.wake)
                self.assertIn("wait_event", result_queue.query_indexes)
                self.assertIn("wait_event", result_queue.query_live_indexes)
                self.assertEqual(result_queue.fields["kind"].values,
                                 ("ci", "ci_cancelled", "publication_recorded", "publication_outcome", "proposal_merged"))
                self.assertTrue(queues["work_wait_result_acks"].removal_binding)
                self.assertEqual(set(queues["work_wait_result_acks"].query_indexes),
                                 {"source_id", "ack_token"})
        for label, queues in (("template", shipped), ("example", example)):
            with self.subTest(source=label):
                self.assertIn("operator", queues["questions"].write)
                self.assertEqual(queues["questions"].wake, ())
                self.assertIn("answer", queues["questions"].fields)
                self.assertFalse(queues["questions"].fields["question"].required)
                self.assertFalse(queues["questions"].fields["default"].required)

    def test_reviewer_removal_is_configuration_only(self):
        def variant(text):
            temporary = tempfile.TemporaryDirectory(prefix="mizu-noreview-")
            self.addCleanup(temporary.cleanup)
            shutil.copytree(support.default_config_tree(), Path(temporary.name) / "config")
            path = Path(temporary.name) / "config/config.toml"
            path.write_text(text, encoding="utf-8")
            return path

        text = (support.default_config_tree() / "config.toml").read_text(encoding="utf-8")
        without_role = re.sub(r"\[roles\.reviewer\]\n(?:.*\n)*?(?=\[roles\.)", "", text, count=1)
        self.assertNotIn("[roles.reviewer]", without_role)
        # A stale consumer reference fails closed and names the section to fix.
        with self.assertRaisesRegex(ConfigError, "observer_ready"):
            load(variant(without_role))
        config = load(variant(without_role.replace(
            'roles = ["searcher", "reviewer"]', 'roles = ["searcher"]')))
        self.assertNotIn("reviewer", config.roles)
        self.assertEqual(config.publication.reviewers, ())
        self.assertEqual(config.publication.required_approvals, 0)
