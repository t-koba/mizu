"""The shipped template and example userland declare the same queue model."""
import tomllib
import unittest
from pathlib import Path

import support  # noqa: F401  (puts src on the path)
from mizu.kernel import parse_queues

ROOT = Path(__file__).resolve().parents[1]
NAMES = {"proposals", "questions", "notices", "work"}


def declarations(path):
    return parse_queues(tomllib.loads(path.read_text(encoding="utf-8"))["queues"])


class ShippedQueueDeclarations(unittest.TestCase):
    def test_template_and_example_declare_the_same_queues(self):
        shipped = declarations(ROOT / "config/config.example.toml")
        example = declarations(ROOT / "examples/development/queues.toml")
        for label, queues in (("template", shipped), ("example", example)):
            with self.subTest(source=label):
                self.assertEqual(set(queues), NAMES)
                self.assertNotIn("answers", queues)

        # Questions are threads: the operator may answer, with no wake list.
        for name in ("questions", "work"):
            with self.subTest(queue=name):
                self.assertEqual(shipped[name], example[name])
        for label, queues in (("template", shipped), ("example", example)):
            with self.subTest(source=label):
                self.assertEqual(queues["work"].retain_days, 0)
                self.assertEqual(queues["work"].remove, ("host", "operator"))
        for label, queues in (("template", shipped), ("example", example)):
            with self.subTest(source=label):
                self.assertIn("operator", queues["questions"].write)
                self.assertEqual(queues["questions"].wake, ())
                self.assertIn("answer", queues["questions"].fields)
                self.assertFalse(queues["questions"].fields["question"].required)
                self.assertFalse(queues["questions"].fields["default"].required)

        for label, fields in (("template", shipped["work"].fields),
                              ("example", example["work"].fields)):
            with self.subTest(source=label):
                self.assertEqual(fields["kind"].values,
                                 ("item", "transition", "wait", "completion"))
                self.assertEqual(fields["status"].values,
                                 ("open", "doing", "blocked", "done", "dropped"))
                self.assertEqual(fields["holder"].type, "principal")
                self.assertEqual(fields["body"].type, "string")
                self.assertEqual(fields["body"].max, 32768)
                self.assertEqual(fields["checks"].max_items, 64)

    def test_outside_fact_work_waits_use_visible_messages_and_waking_queues(self):
        sources = (ROOT / "config/config.example.toml",
                   ROOT / "examples/development/queues.toml")
        for source in sources:
            queues = declarations(source)
            for name in ("proposals", "notices"):
                with self.subTest(source=source.name, queue=name):
                    self.assertIn("role:worker", queues[name].wake)
        policy = (ROOT / "examples/development/policies/messages.md").read_text(encoding="utf-8")
        work = " ".join(policy.split("## work", 1)[1].split()).lower()
        self.assertIn("until cutover", work)
        self.assertIn("immediately delivered `kind=wait` message", work)
        self.assertIn("`body` is a string containing json text", work)
        self.assertIn("encode the object as json text", work)
        self.assertIn("decode that string before interpreting it", work)
        self.assertIn("do not set `deliver_at`", work)
        self.assertIn("both shipped `work` declarations use `retain_days = 0`", work)
        self.assertIn("only `host` and `operator` may explicitly remove conversion messages", work)
        self.assertIn("only when no conversion proof or cutover depends on them", work)
        self.assertIn("do not remove a message while its item is open", work)
        self.assertIn("once `work` is authoritative", work)
        self.assertIn("native live threads, even before cutover", work)
        self.assertIn("each transition, wait or completion refers to exactly the immediately", work)
        self.assertIn("include the seed message's id in `refs`", work)
        self.assertIn("this delivers that direct message, not its descendant", work)
        self.assertIn("the `work_view.py` cli is an operator-run proof reader", work)
        self.assertIn("it is not available to sandboxed roles", work)
        self.assertIn("must not invoke it with host privileges", work)
        self.assertIn("`message_refs` exposes reachable edges, not an exhaustive item listing", work)
        self.assertIn("until a role-accessible complete-history source and replay are available", work)
        self.assertIn("this example does not yet provide that role-readable full-history capability", work)
        self.assertIn("do not infer absence or satisfaction", work)
        self.assertIn("replay the full lifecycle before ranking", work)
        self.assertIn("invalid sealed/live history refuses even against newer inventory", work)
        self.assertIn("invalid archival v1 chain is excluded", work)
        self.assertIn("reminder to re-read", work)
        readme = (ROOT / "examples/development/README.md").read_text(encoding="utf-8")
        flat_readme = " ".join(readme.split())
        self.assertIn("activate its `work` section only with the stage-3 authority cutover",
                      flat_readme)
        self.assertIn("only the host or operator can remove conversion evidence", flat_readme)
        self.assertIn("only when no conversion proof or cutover depends on it", flat_readme)
        self.assertIn("projection until the work-item lifecycle cutover", flat_readme)
        migration = " ".join((ROOT / "docs/os-migration.md").read_text(
            encoding="utf-8").split())
        self.assertIn("shipped `work` declaration uses `retain_days = 0`", migration)
        self.assertIn("only host/operator explicit removal is granted before cutover", migration)
        self.assertIn("only when no conversion proof or cutover depends on those messages", migration)

    def test_policy_and_docs_describe_the_thread_model(self):
        policy = (ROOT / "policies/shared.md").read_text(encoding="utf-8")
        self.assertNotIn("`answers`", policy)
        self.assertIn("the operator's answer is a later message in `questions`", policy)
        self.assertIn("referring to that question", policy)
        docs = (ROOT / "docs/configuration.md").read_text(encoding="utf-8")
        self.assertIn("[queues.*]", docs)
        self.assertIn("`work` for stage-3 work messages", docs)
        self.assertIn("the dedicated work-item store stays authoritative", docs)
        scheduling = (ROOT / "docs/scheduling.md").read_text(encoding="utf-8")
        self.assertNotIn("`answers`", scheduling)
        self.assertIn("operator appends a referring answer in the same `questions` thread",
                      scheduling)
        for name in ("README.md", "docs/architecture.md", "docs/shared-records.md"):
            with self.subTest(doc=name):
                text = (ROOT / name).read_text(encoding="utf-8")
                self.assertNotIn("questions / answers /", text)
                self.assertNotIn("Questions, answers, notices and proposals", text)
                self.assertNotIn("Role questions, answers, notices and proposals", text)
                flat = " ".join(text.split())
                self.assertNotIn("questions, questions", flat)
                if name == "docs/architecture.md":
                    self.assertIn("proposals, decisions, questions carrying their answers, "
                                  "notices and receipts", flat)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
