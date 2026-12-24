"""Model-facing generic driver tool: grants, context binding and isolation."""
import dataclasses
import json
import os
import sys
from pathlib import Path
from types import MappingProxyType
from unittest import mock
import unittest

import support  # noqa: F401
from support import Fixture
from mizu.config import load
from mizu.errors import ConfigError, Denied
from mizu.host_drivers import observe as host_observe
from mizu.kernel import record_observations
from mizu.project import Project
from mizu.protocol import DRIVER_CALL_OPERATION, operation_allowed, tool_definitions


def toml_array(*items):
    """Encode command arguments as a TOML-compatible JSON array."""
    return json.dumps([str(item) for item in items], ensure_ascii=False)


ECHO_SCRIPT = (
    "import json, os, sys\n"
    "envelope = json.load(sys.stdin)\n"
    "print(json.dumps({\n"
    "    'echo': envelope,\n"
    "    'cwd': os.getcwd(),\n"
    "    'env': {'PATH': os.environ.get('PATH', ''), 'KEEP': os.environ.get('KEEP')},\n"
    "    'opaque': {'nested': [1, True, None]},\n"
    "}))\n"
)


def marker_script(marker, *, body=""):
    return (
        "import pathlib\n"
        f"pathlib.Path({str(marker)!r}).write_text('ran')\n"
        + body
    )


def grant_driver_tools(fixture, role="worker"):
    text = fixture.file.read_text()
    marker = f"[roles.{role}]"
    start = text.index(marker)
    end = text.find("\n[", start + len(marker))
    end = len(text) if end < 0 else end
    block = text[start:end]
    idx = block.index("capabilities = [")
    close = block.index("]", idx)
    if '"driver_tools"' not in block[idx:close]:
        block = block[:close] + ', "driver_tools"' + block[close:]
        fixture.file.write_text(text[:start] + block + text[end:])


def add_driver(fixture, name="act", *, roles=("worker",), observation_queue=None,
               timeout=20, max_bytes=524288, source=ECHO_SCRIPT,
               description="Accept one JSON request object and return a bounded echo."):
    script = fixture.root / f"{name}_driver.py"
    script.write_text(source, encoding="utf-8")
    lines = [
        f"\n[drivers.{name}]",
        f"command = {toml_array(sys.executable, script)}",
        f"timeout_seconds = {timeout}",
        f"max_bytes = {max_bytes}",
    ]
    if roles is not None:
        lines.append(f"roles = {json.dumps(list(roles))}")
        if description is not None:
            lines.append(f"description = {json.dumps(description)}")
    if observation_queue is not None:
        lines.append(f'observation_queue = "{observation_queue}"')
    fixture.file.write_text(fixture.file.read_text() + "\n".join(lines) + "\n")
    return script


def driver_tools_for(cfg, role_name):
    role = cfg.roles[role_name]
    return [t for t in tool_definitions(role.capabilities, role=role, config=cfg)
            if t["operation"] == DRIVER_CALL_OPERATION]


class Exposure(Fixture):
    def test_tool_requires_capability_and_configured_driver_grant(self):
        self.assertEqual(driver_tools_for(self.config, "worker"), [])
        grant_driver_tools(self)
        cfg = load(self.file)
        # The default observation-only drivers grant no role call access.
        self.assertEqual(driver_tools_for(cfg, "worker"), [])
        add_driver(self)
        cfg = load(self.file)
        tools = driver_tools_for(cfg, "worker")
        self.assertEqual([t["name"] for t in tools], ["mizu_driver_call"])
        self.assertEqual(tools[0]["operation"], "driver_call")
        self.assertEqual(set(tools[0]["inputSchema"]["properties"]), {"driver", "request"})
        properties = tools[0]["inputSchema"]["properties"]
        self.assertIn("act:\nAccept one JSON request object", properties["driver"]["description"])
        self.assertIn("selected driver contract", properties["request"]["description"])

    def test_callable_driver_requires_a_model_visible_contract(self):
        add_driver(self, description=None)
        with self.assertRaisesRegex(ConfigError, "description is required"):
            load(self.file)

    def test_callable_driver_contract_rejects_unbounded_or_control_text(self):
        for description in ("x" * 2001, "hidden\x00text", " \t\n"):
            with self.subTest(length=len(description)):
                add_driver(self, description=description)
                with self.assertRaises(ConfigError):
                    load(self.file)

    def test_empty_driver_grant_is_rejected(self):
        add_driver(self, roles=())
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_selector_is_scoped_to_role_grants(self):
        add_driver(self, "worker_only", roles=("worker",))
        add_driver(self, "reporter_only", roles=("reporter",))
        add_driver(self, "shared", roles=("worker", "reporter"))
        grant_driver_tools(self, "worker")
        grant_driver_tools(self, "reporter")
        cfg = load(self.file)
        worker_tools = driver_tools_for(cfg, "worker")
        reporter_tools = driver_tools_for(cfg, "reporter")
        self.assertEqual(len(worker_tools), 1)
        self.assertEqual(len(reporter_tools), 1)
        self.assertEqual(
            set(worker_tools[0]["inputSchema"]["properties"]["driver"]["enum"]),
            {"worker_only", "shared"})
        self.assertEqual(
            set(reporter_tools[0]["inputSchema"]["properties"]["driver"]["enum"]),
            {"reporter_only", "shared"})
        worker_contract = worker_tools[0]["inputSchema"]["properties"]["driver"]["description"]
        reporter_contract = reporter_tools[0]["inputSchema"]["properties"]["driver"]["description"]
        self.assertIn("worker_only", worker_contract)
        self.assertNotIn("reporter_only", worker_contract)
        self.assertIn("reporter_only", reporter_contract)
        self.assertNotIn("worker_only", reporter_contract)

    def test_tool_is_never_listed_unscoped_or_unconfigured(self):
        grant_driver_tools(self)
        add_driver(self)
        cfg = load(self.file)
        role = cfg.roles["worker"]
        names = {t["name"] for t in tool_definitions(role.capabilities, role=role, config=cfg)}
        self.assertIn("mizu_driver_call", names)
        self.assertNotIn("mizu_driver_act", names)
        for kwargs in ({"role": None, "config": cfg}, {"role": role, "config": None}):
            listed = {t["name"] for t in tool_definitions(role.capabilities, **kwargs)}
            self.assertNotIn("mizu_driver_call", listed)
        self.assertFalse(operation_allowed("driver_call", ()))
        self.assertTrue(operation_allowed("driver_call", ("driver_tools",)))


class Dispatch(Fixture):
    def setUp(self):
        super().setUp()
        grant_driver_tools(self)
        add_driver(self)
        self.refresh()

    def refresh(self):
        self.cfg = load(self.file)
        self.config = self.cfg
        self.project = Project(self.cfg, self.project.name)
        return self.cfg

    def ctx_for(self, role_name):
        ctx = self.context(role_name)
        ctx.config = self.cfg
        ctx.project = self.project
        ctx.role = self.cfg.roles[role_name]
        return ctx

    def test_call_uses_fixed_command_and_injects_context(self):
        request = {"q": "hi", "nested": {"any": [1, True, None]}}
        ctx = self.ctx_for("worker")
        result = ctx.handle("driver_call", {"driver": "act", "request": request})
        envelope = result["echo"]
        self.assertEqual(set(envelope), {"request", "context"})
        self.assertEqual(envelope["request"], request)
        context = envelope["context"]
        self.assertEqual(set(context),
                         {"project_root", "config_file", "project", "role", "run_id"})
        self.assertEqual(context["project_root"], str(self.project.root))
        self.assertEqual(context["config_file"], str(ctx.config.file))
        self.assertEqual(context["project"], self.project.name)
        self.assertEqual((context["role"], context["run_id"]),
                         ("worker", ctx.run_dir.name))
        self.assertEqual(os.path.realpath(result["cwd"]),
                         os.path.realpath(str(ctx.run_dir)))
        self.assertNotIn(str(ctx.workspace.resolve()),
                         result["env"]["PATH"].split(os.pathsep))
        self.assertEqual(result["opaque"], {"nested": [1, True, None]})

    def test_responses_are_opaque_objects(self):
        ctx = self.ctx_for("worker")
        script = self.root / "act_driver.py"
        response = {"arbitrary": {"not": "a schema"}, "ok": "text", "items": [1, None]}
        script.write_text(f"print({json.dumps(response)!r})\n", encoding="utf-8")
        self.assertEqual(
            ctx.handle("driver_call", {"driver": "act", "request": {}}), response)
        for source in ("print('[1, 2]')\n", "print('not json')\n"):
            script.write_text(source, encoding="utf-8")
            with self.subTest(source=source), self.assertRaises(Denied):
                ctx.handle("driver_call", {"driver": "act", "request": {}})

    def test_invalid_calls_refused_before_subprocess(self):
        marker = self.root / "marker"
        script = self.root / "act_driver.py"
        script.write_text(marker_script(marker, body="print('{}')\n"), encoding="utf-8")
        ctx = self.ctx_for("worker")
        invalid = (
            {"driver": "act", "request": [1]},
            {"driver": "act", "request": {}, "context": {}},
            {"driver": "act", "request": {}, "command": ["true"]},
            {"driver": "missing", "request": {}},
            {"request": {}},
        )
        for args in invalid:
            with self.subTest(args=args), self.assertRaises(Denied):
                ctx.handle("driver_call", args)
        self.assertFalse(marker.exists())

    def test_direct_call_enforces_capability_and_driver_grant(self):
        marker = self.root / "marker"
        script = self.root / "act_driver.py"
        script.write_text(marker_script(marker, body="print('{}')\n"), encoding="utf-8")
        reporter = self.ctx_for("reporter")
        self.assertNotIn("driver_tools", reporter.role.capabilities)
        with self.assertRaises(Denied):
            reporter.handle("driver_call", {"driver": "act", "request": {}})
        grant_driver_tools(self, "reporter")
        self.refresh()
        reporter = self.ctx_for("reporter")
        self.assertIn("driver_tools", reporter.role.capabilities)
        with self.assertRaises(Denied):
            reporter.handle("driver_call", {"driver": "act", "request": {}})
        self.assertFalse(marker.exists())

    def test_generic_json_depth_and_node_limits(self):
        marker = self.root / "marker"
        script = self.root / "act_driver.py"
        script.write_text(marker_script(marker, body="print('{}')\n"), encoding="utf-8")
        ctx = self.ctx_for("worker")
        nested = {}
        current = nested
        for _ in range(40):
            current["n"] = {}
            current = current["n"]
        for request in ({"deep": nested}, {"items": [0] * 5000}):
            with self.subTest(request=request), self.assertRaises(Denied):
                ctx.handle("driver_call", {"driver": "act", "request": request})
        self.assertFalse(marker.exists())
        script.write_text(
            "import json\n"
            "value = {}\n"
            "current = value\n"
            "for _ in range(40):\n"
            "    current['n'] = {}\n"
            "    current = current['n']\n"
            "print(json.dumps(value))\n", encoding="utf-8")
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "act", "request": {"q": "hi"}})

    def test_byte_limits_bound_request_and_response(self):
        add_driver(self, "small", roles=("worker",), max_bytes=1024)
        self.refresh()
        marker = self.root / "marker"
        script = self.root / "small_driver.py"
        script.write_text(marker_script(marker, body="print('{}')\n"), encoding="utf-8")
        ctx = self.ctx_for("worker")
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "small",
                                       "request": {"q": "x" * 2000}})
        self.assertFalse(marker.exists())
        script.write_text("import json\nprint(json.dumps({'x': 'x' * 2000}))\n",
                          encoding="utf-8")
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "small", "request": {"q": "hi"}})

    def test_timeout_and_nonzero_exit_fail_closed(self):
        add_driver(self, "slow", roles=("worker",), timeout=1)
        self.refresh()
        ctx = self.ctx_for("worker")
        slow_script = self.root / "slow_driver.py"
        slow_script.write_text("import time\ntime.sleep(5)\nprint('{}')\n", encoding="utf-8")
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "slow", "request": {}})
        act_script = self.root / "act_driver.py"
        act_script.write_text(
            "import sys\nsys.stderr.write('boom\\n')\nprint('{}')\nsys.exit(3)\n",
            encoding="utf-8")
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "act", "request": {}})

    def test_workspace_paths_are_filtered_from_driver_path(self):
        import mizu.driver_tools as tools

        ctx = self.ctx_for("worker")
        workspace = str(ctx.workspace.resolve())
        safe = "/usr/bin"
        with mock.patch.object(tools, "environment", return_value={
                "PATH": os.pathsep.join((workspace, safe)), "KEEP": "kept"}):
            result = ctx.handle("driver_call", {"driver": "act", "request": {}})
        self.assertEqual(result["env"]["PATH"], safe)
        self.assertEqual(result["env"]["KEEP"], "kept")

    def test_workspace_code_cannot_be_selected_as_driver_command(self):
        workspace = Path(self.project.workspace)
        script = workspace / "unsafe_driver.py"
        marker = self.root / "marker"
        script.write_text(marker_script(marker, body="print('{}')\n"), encoding="utf-8")
        driver = dataclasses.replace(
            self.cfg.drivers["act"], command=(sys.executable, str(script)))
        cfg = dataclasses.replace(
            self.cfg, drivers=MappingProxyType({**self.cfg.drivers, "act": driver}))
        ctx = self.ctx_for("worker")
        ctx.config = cfg
        ctx.role = cfg.roles["worker"]
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "act", "request": {}})
        self.assertFalse(marker.exists())

    def test_observation_only_driver_is_not_callable(self):
        marker = self.root / "obs_marker"
        source = (
            "import json, pathlib\n"
            f"pathlib.Path({str(marker)!r}).write_text('ran')\n"
            "print(json.dumps({'observations': [{'body': 'hi'}]}))\n"
        )
        add_driver(self, "obs", roles=None, observation_queue="notices", source=source)
        self.refresh()
        ctx = self.ctx_for("worker")
        tool = driver_tools_for(self.cfg, "worker")[0]
        self.assertEqual(tool["inputSchema"]["properties"]["driver"]["enum"], ["act"])
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "obs", "request": {}})
        self.assertFalse(marker.exists())
        with self.assertRaises(Denied):
            host_observe(self.cfg, self.project, "act", {})
        with self.assertRaises(Denied):
            record_observations(self.project.kernel_queues, self.cfg.drivers["act"],
                                {"observations": []})
        self.assertEqual(host_observe(self.cfg, self.project, "obs", {})["appended"], 1)
        self.assertTrue(marker.exists())


if __name__ == "__main__":
    unittest.main()
