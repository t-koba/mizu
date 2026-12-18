"""A non-development workflow runs on the kernel without the development policy.

The kernel is mechanism: a deployment brings its own queues, roles and rules.
An intake desk (tickets in, replies out) shares nothing with the development
workflow, and keeps working even when ``mizu_development`` cannot be imported
at all. This pins the boundary: kernel code names no development role, queue
or state, and the same store, grants and pages serve any workflow.
"""
import json
import os
import subprocess
import sys
import unittest

from support import ROOT

SCRIPT = r"""
import sys
sys.modules["mizu_development"] = None  # any import of it now fails
import json, tempfile
from pathlib import Path
from mizu.kernel import QueueStore, parse_queues

desk = parse_queues({
    "tickets": {"write": ["role:clerk", "operator"], "read": ["role:clerk", "operator"]},
    "replies": {"write": ["role:clerk"], "read": ["operator"]},
})
store = QueueStore(Path(tempfile.mkdtemp()), desk)
ticket = store.append("tickets", {"title": "Broken printer"}, "operator")
store.append("replies", {"ticket": ticket["id"]}, "role:clerk")
page = store.read("tickets", "role:clerk", limit=10)
refused = None
try:
    store.read("replies", "role:clerk")
except Exception as error:
    refused = type(error).__name__
print(json.dumps({
    "tickets": [message["body"] for message in page["messages"]],
    "authors": [message["author"] for message in page["messages"]],
    "refused": refused,
}))
"""


class IndependentWorkflowTest(unittest.TestCase):
    def test_non_development_workflow_runs_without_development_policy(self):
        environment = dict(os.environ, PYTHONPATH=str(ROOT / "src"))
        finished = subprocess.run([sys.executable, "-c", SCRIPT], cwd=ROOT,
                                  env=environment, capture_output=True, text=True)
        self.assertEqual(finished.returncode, 0, finished.stderr)
        observed = json.loads(finished.stdout)
        self.assertEqual(observed["tickets"], [{"title": "Broken printer"}])
        self.assertEqual(observed["authors"], ["operator"])
        self.assertEqual(observed["refused"], "Denied")
