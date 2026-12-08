"""Process-level tests for the queue-backed operator reopen request command."""
import json
import os
import subprocess
import sys
from pathlib import Path

import support  # noqa: F401  (puts src on the path)
from support import DevelopmentWorkFixture
from mizu.config import load
from mizu.project import Project

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "examples" / "development" / "submit_work_open_request.py"
POLICY = ROOT / "examples" / "development" / "queues.toml"
REQUEST_ID = "cd" * 16
ITEM = "wi_" + "ab" * 16
REASON = "blocked needs operator reopen"


def request_queue_policy():
    text = POLICY.read_text(encoding="utf-8")
    start = text.index("[queues.work_open_requests]")
    end = text.index("[queues.work_wait_results]", start)
    return text[start:end]


class SubmitWorkOpenRequestProcessTests(DevelopmentWorkFixture):
    def setUp(self):
        super().setUp()
        text = self.file.read_text(encoding="utf-8")
        self.assertNotIn("[queues.work_open_requests]", text)
        self.file.write_text(text.rstrip() + "\n\n" + request_queue_policy(), encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)

    def env(self):
        variables = dict(os.environ)
        variables["MIZU_CONFIG"] = str(self.file)
        variables["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + variables.get("PYTHONPATH", "")
        return variables

    def run_cli(self, *, request_id=REQUEST_ID, expected_rev=3, reason=REASON):
        return subprocess.run(
            [sys.executable, str(SCRIPT), self.project.name,
             "--item", ITEM, "--expected-rev", str(expected_rev),
             "--reason", reason, "--request-id", request_id],
            capture_output=True, text=True, encoding="utf-8", env=self.env(), check=False)

    def queue_messages(self, name):
        return self.project.kernel_queues.read(name, "host", cursor=0)["messages"]

    def test_process_submission_retries_exactly_and_never_reopens(self):
        before_work = self.queue_messages("work")
        before_results = self.queue_messages("work_open_results")
        before_items = self.project.work_items.page_open(limit=25)

        first = self.run_cli()
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertEqual(first.stderr, "")
        self.assertEqual(json.loads(first.stdout), {
            "project": self.project.name, "queue": "work_open_requests",
            "request_id": REQUEST_ID, "submitted": True})
        requests = self.queue_messages("work_open_requests")
        self.assertEqual(len(requests), 1)
        row = requests[0]
        self.assertEqual(row["id"], REQUEST_ID)
        self.assertEqual(row["author"], "operator")
        self.assertEqual(row["body"], {"item": ITEM, "expected_rev": 3, "reason": REASON})
        self.assertEqual(row["refs"], [])

        retry = self.run_cli()
        self.assertEqual(retry.returncode, 0, retry.stderr)
        self.assertEqual(json.loads(retry.stdout), json.loads(first.stdout))
        self.assertEqual(self.queue_messages("work_open_requests"), requests)
        conflict = self.run_cli(expected_rev=4)
        self.assertEqual(conflict.returncode, 1)
        self.assertEqual(conflict.stdout, "")
        self.assertIn("submit_work_open_request:", conflict.stderr)
        self.assertEqual(self.queue_messages("work_open_requests"), requests)
        self.assertEqual(self.queue_messages("work"), before_work)
        self.assertEqual(self.queue_messages("work_open_results"), before_results)
        self.assertEqual(self.project.work_items.page_open(limit=25), before_items)

    def test_process_refuses_without_operator_append_grant(self):
        text = self.file.read_text(encoding="utf-8")
        start = text.index("[queues.work_open_requests]")
        end = text.index("[queues.work_open_requests.schema]", start)
        section = text[start:end]
        self.assertIn('write = ["operator"]', section)
        self.file.write_text(text[:start] + section.replace(
            'write = ["operator"]', 'write = ["host"]', 1) + text[end:], encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)

        failed = self.run_cli()
        self.assertEqual(failed.returncode, 1)
        self.assertEqual(failed.stdout, "")
        self.assertIn("submit_work_open_request:", failed.stderr)
        self.assertEqual(self.queue_messages("work_open_requests"), [])
        self.assertEqual(self.queue_messages("work"), [])
        self.assertEqual(self.queue_messages("work_open_results"), [])


if __name__ == "__main__":
    import unittest

    unittest.main()
