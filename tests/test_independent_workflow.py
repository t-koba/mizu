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
import os
import subprocess
import tempfile
import sys
import unittest

from support import ROOT, default_config_tree
from mizu.config import load

SCRIPT = r"""
import sys
sys.modules["mizu_development"] = None  # any import of it now fails
import json
from pathlib import Path
from types import SimpleNamespace
from mizu.config import (CAPABILITIES, EVENT_WAKE_KINDS, LIMIT_RANGES, ROOT_KEYS,
                         Config as HostConfig, Limits, Role, load)
from mizu.kernel import QueueStore
from mizu.cli import parser

# Minimal installed deployment for command discovery and configuration.
class Config(HostConfig):
    deployment = sys.modules[__name__]

class driver_config:
    ROLE_KEYS = set()
    def validate_capabilities(*args): pass
    def role_settings(*args): return SimpleNamespace()
    def parse(*args): return driver_config()
    def observation_queues(self): return ()

def add_cli_commands(sub): sub.add_parser("desk")
def deployment_observations(root, directory, template): return template
def record_kinds(value): return value
def parse_queue_consumers(*args): return {}
def prompt_sections(): return {}

parser().parse_args(["desk"])
root = Path(sys.argv[1])
(root / "desk.md").write_text("Handle tickets.")
file = root / "config.toml"
file.write_text('''
[engines.pi]
[profiles.local]
engine = "pi"
session = "ephemeral"
[roles.clerk]
profile = "local"
policy = "desk.md"
capabilities = ["queues", "finish"]
[queues.tickets]
write = ["role:clerk", "operator"]
read = ["role:clerk", "operator"]
[queues.replies]
write = ["role:clerk"]
read = ["operator"]
''')
store = QueueStore(root, load(file).queues)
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
        environment = dict(os.environ, PYTHONPATH=str(ROOT / "src"), MIZU_DEPLOYMENT="__main__")
        with tempfile.TemporaryDirectory() as directory:
            finished = subprocess.run([sys.executable, "-c", SCRIPT, directory], cwd=ROOT,
                                      env=environment, capture_output=True, text=True, timeout=20)
        self.assertEqual(finished.returncode, 0, finished.stderr)
        observed = json.loads(finished.stdout)
        self.assertEqual(observed["tickets"], [{"title": "Broken printer"}])
        self.assertEqual(observed["authors"], ["operator"])
        self.assertEqual(observed["refused"], "Denied")


class HostBoundaryTest(unittest.TestCase):
    """The host selects its deployment by configuration; it implements none of it."""

    def test_host_and_kernel_exclude_development_policy(self):
        config = load(default_config_tree() / "config.toml")
        roles = {f"role:{role}" for role in config.roles}
        queues = set(config.queues)
        prompt_source = (ROOT / "src/mizu/unit_prompts.py").read_text(encoding="utf-8")
        for development_fact in ("work_item", "wi_", "message_origin_facts"):
            self.assertNotIn(development_fact, prompt_source)
        for path in (ROOT / "src/mizu").rglob("*.py"):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    names = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom):
                    names = [node.module or ""]
                elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                    self.check_literal(path, node, roles, queues)
                    continue
                else:
                    continue
                for name in names:
                    self.assertNotEqual(name.split(".")[0], "mizu_development",
                                        f"{path.name} imports development policy {name}")

    def check_literal(self, path, node, roles, queues):
        location = f"{path.name}:{node.lineno}"
        if "role:" in node.value:
            for reference in roles:
                self.assertNotIn(reference, node.value, location)
        segments = set(node.value.replace("\\", "/").split("/"))
        self.assertFalse(queues & segments, f"{location} names queue {queues & segments}")
