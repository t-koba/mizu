"""A non-development workflow runs on the kernel without the development policy.

The kernel is mechanism: a deployment brings its own queues, roles and rules.
An intake desk (tickets in, replies out) shares nothing with the development
workflow, and keeps working even when ``mizu_development`` cannot be imported
at all. This pins the boundary: neither the kernel nor the host imports development
policy statically or names a development role or queue, and the same store, grants
and pages serve any workflow.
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


def development_queues():
    """Every queue the example deployment declares, from its own fragments."""
    names = set()
    for fragment in ("queues.toml", "observation_queues.toml", "author_queue.toml"):
        path = ROOT / "examples/development" / fragment
        if path.exists():
            names |= set(tomllib.loads(path.read_text(encoding="utf-8")).get("queues", {}))
    return tuple(sorted(names))


def host_modules():
    return sorted((ROOT / "src/mizu").rglob("*.py"))


class HostBoundaryTest(unittest.TestCase):
    """The host selects its deployment by configuration; it implements none of it."""

    def test_host_imports_no_development_policy_statically(self):
        for path in host_modules():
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

    def test_host_names_no_development_role_or_queue(self):
        roles = {f"role:{role}" for role in development_roles()}
        queues = set(development_queues())
        for path in host_modules():
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
                    continue
                for reference in roles:
                    self.assertNotIn(reference, node.value,
                                     f"{path.name}:{node.lineno} names {reference}")
                # A queue is named by an exact literal or a path segment in a
                # short name-like constant, never by an English word in prose.
                if len(node.value) > 120:
                    continue
                segments = set(node.value.replace("\\", "/").split("/"))
                for reference in queues & segments:
                    self.fail(f"{path.name}:{node.lineno} names queue {reference}")
