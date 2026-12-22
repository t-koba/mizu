"""A non-development workflow runs on the kernel without the development policy.

The kernel is mechanism: a deployment brings its own queues, roles and rules.
An intake desk (tickets in, replies out) shares nothing with the development
workflow, and keeps working even when ``mizu_development`` cannot be imported
at all. This pins the boundary: the kernel imports no development policy and names
no development role, and the same store, grants and pages serve any workflow.
"""
import ast
import json
import tomllib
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


def development_roles():
    """Every role the example deployment declares, never a hand-kept subset."""
    example = (ROOT / "config/config.example.toml").read_text(encoding="utf-8")
    return tuple(sorted(tomllib.loads(example)["roles"]))


def kernel_modules():
    return sorted((ROOT / "src/mizu/kernel").glob("*.py"))


class KernelBoundaryTest(unittest.TestCase):
    """The kernel stays usable by any deployment: no development policy inside."""

    def test_kernel_imports_no_development_policy(self):
        for path in kernel_modules():
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    names = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom):
                    names = [node.module or ""]
                else:
                    continue
                for name in names:
                    self.assertFalse(name == "mizu_development" or name.startswith("mizu_development."),
                                     f"{path.name} imports development policy {name}")

    def test_kernel_names_no_development_role(self):
        references = {f"role:{role}" for role in development_roles()}
        for path in kernel_modules():
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
                    continue
                for reference in references:
                    self.assertNotIn(reference, node.value,
                                     f"{path.name}:{node.lineno} names {reference}")
