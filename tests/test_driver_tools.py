"""Configured action drivers: role-callable tools over the static driver_call operation."""
import dataclasses
import json
import os
import sys
from pathlib import Path
import unittest

import support  # noqa: F401
from support import Fixture
from mizu.config import load
from mizu.errors import ConfigError, Denied
from mizu.host_drivers import observe as host_observe
from mizu.kernel import record_observations
from mizu.protocol import DRIVER_CALL_OPERATION, operation_allowed, tool_definitions


def toml_array(*items):
    """Encode command arguments as a TOML-compatible JSON array."""
    return json.dumps([str(item) for item in items], ensure_ascii=False)


ECHO_SCRIPT = (
    "import json,sys,os\n"
    "env=json.load(sys.stdin)\n"
    "assert set(env)=={'request','context'}, env.keys()\n"
    "ctx=env['context']\n"
    "assert set(ctx)=={'project_root','config_file','project','role','run_id'}, ctx.keys()\n"
    "expected=os.path.join(ctx['project_root'],'runs',ctx['run_id'])\n"
    "assert os.path.realpath(os.getcwd())==os.path.realpath(expected)\n"
    "print(json.dumps({'ok': True}))\n"
)


def grant_worker(text: str) -> str:
    old = '"work_items_read", "work_items_create"'
    assert old in text
    return text.replace(old, '"work_items_read", "work_items_create", "driver_tools"', 1)


def grant_role(text: str, role: str) -> str:
    if role == "worker":
        return grant_worker(text)
    marker = f"[roles.{role}]"
    assert marker in text
    head, tail = text.split(marker, 1)
    idx = tail.find("capabilities = [")
    assert idx >= 0
    end = tail.find("]", idx)
    assert end >= 0
    assert "driver_tools" not in tail[idx:end]
    tail = tail[:end] + ', "driver_tools"' + tail[end:]
    return head + marker + tail


def write_act(fixture: Fixture, *, roles='["worker"]', command=None, name="act"):
    text = grant_worker(fixture.file.read_text())
    script = fixture.root / "act_driver.py"
    script.write_text(ECHO_SCRIPT, encoding="utf-8")
    argv = command if command is not None else toml_array(sys.executable, script)
    extra = f'''
[drivers.act]
command = {argv}
timeout_seconds = 20
max_bytes = 524288
[drivers.act.tool]
roles = {roles}
description = "Test action driver."
[drivers.act.tool.request_schema]
type = "object"
required = ["q"]
additionalProperties = false
[drivers.act.tool.request_schema.properties.q]
type = "string"
maxLength = 64
[drivers.act.tool.response_schema]
type = "object"
required = ["ok"]
additionalProperties = false
[drivers.act.tool.response_schema.properties.ok]
type = "boolean"
'''
    fixture.file.write_text(text + extra.replace("drivers.act", f"drivers.{name}"))
    return load(fixture.file)


def write_open_driver(fixture: Fixture):
    """Append a permissive driver under a fresh name to avoid clobbering Dispatch.act."""
    text = fixture.file.read_text()
    if '"driver_tools"' not in text:
        text = grant_worker(text)
    # Dispatch.setUp already declared [drivers.act]; use a fresh name here.
    script = fixture.root / "open_driver.py"
    script.write_text(ECHO_SCRIPT, encoding="utf-8")
    argv = toml_array(sys.executable, script)
    extra = f'''
[drivers.open]
command = {argv}
timeout_seconds = 20
max_bytes = 524288
[drivers.open.tool]
roles = ["worker"]
description = "Open test driver."
[drivers.open.tool.request_schema]
type = "object"
additionalProperties = false
[drivers.open.tool.request_schema.properties.payload]
type = "object"
additionalProperties = true
[drivers.open.tool.response_schema]
type = "object"
additionalProperties = true
'''
    fixture.file.write_text(text + extra)
    return load(fixture.file)


def driver_tools_for(cfg, role_name):
    role = cfg.roles[role_name]
    return [t for t in tool_definitions(role.capabilities, role=role, config=cfg)
            if t["operation"] == DRIVER_CALL_OPERATION]


class Exposure(Fixture):
    def test_no_tool_when_capability_absent(self):
        self.assertEqual(driver_tools_for(self.config, "worker"), [])

    def test_no_tool_without_declaration_even_with_capability(self):
        text = grant_worker(self.file.read_text())
        self.file.write_text(text)
        cfg = load(self.file)
        self.assertEqual(driver_tools_for(cfg, "worker"), [])

    def test_tool_appears_for_granted_role(self):
        cfg = write_act(self)
        tools = driver_tools_for(cfg, "worker")
        self.assertEqual(len(tools), 1)
        tool = tools[0]
        self.assertEqual(tool["name"], "mizu_driver_act")
        self.assertEqual(tool["operation"], "driver_call")
        self.assertIn("q", tool["inputSchema"]["properties"]["request"]["properties"])

    def test_action_tool_name_respects_provider_limit(self):
        name = "d" * 52
        cfg = write_act(self, name=name)
        tool = driver_tools_for(cfg, "worker")[0]
        self.assertEqual(tool["name"], "mizu_driver_" + name)
        self.assertLessEqual(len(tool["name"]), 64)

    def test_action_tool_name_over_provider_limit_is_rejected(self):
        with self.assertRaises(ConfigError):
            write_act(self, name="d" * 53)

    def test_generic_operation_never_listed_unscoped(self):
        cfg = write_act(self)
        names = {t["name"] for t in tool_definitions(
            cfg.roles["worker"].capabilities,
            role=cfg.roles["worker"], config=cfg)}
        self.assertIn("mizu_driver_act", names)
        self.assertNotIn("mizu_driver_call", names)

    def test_role_without_grant_gets_no_tool_despite_capability(self):
        write_act(self)
        text = self.file.read_text()
        granted = grant_role(text, "reporter")
        self.file.write_text(granted)
        cfg2 = load(self.file)
        self.assertIn("driver_tools", cfg2.roles["reporter"].capabilities)
        self.assertEqual(driver_tools_for(cfg2, "reporter"), [])
        self.assertEqual(len(driver_tools_for(cfg2, "worker")), 1)

    def test_no_tool_without_role(self):
        cfg = write_act(self)
        caps = cfg.roles["worker"].capabilities
        listed = tool_definitions(caps, role=None, config=cfg)
        self.assertEqual(
            [t for t in listed if t["operation"] == DRIVER_CALL_OPERATION], [])

    def test_no_tool_without_config(self):
        cfg = write_act(self)
        role = cfg.roles["worker"]
        listed = tool_definitions(tuple(role.capabilities), role=role, config=None)
        self.assertEqual(
            [t for t in listed if t.get("operation") == DRIVER_CALL_OPERATION], [])

    def test_mcp_proxy_hides_dispatch_metadata_and_forwards_static_operation(self):
        import io
        import json
        from unittest import mock
        from mizu import mcp_proxy

        cfg = write_act(self)
        tool = driver_tools_for(cfg, "worker")[0]
        bridge = {"tools": [tool], "token": "host-owned", "transport": "unix",
                  "socket": "/unused"}
        source = io.BytesIO(b"\n".join((
            b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}',
            b'{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}',
            b'{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mizu_driver_act","arguments":{"driver":"act","request":{"q":"hi"}}}}',
        )) + b"\n")
        sink = io.BytesIO()
        with mock.patch.object(mcp_proxy, "forward", return_value={"ok": True}) as forward:
            mcp_proxy.serve(input_stream=source, output_stream=sink, bridge=bridge)
        replies = [json.loads(line) for line in sink.getvalue().splitlines()]
        listed = replies[1]["result"]["tools"]
        self.assertEqual([t["name"] for t in listed], ["mizu_driver_act"])
        self.assertNotIn("operation", listed[0])
        self.assertNotIn("driver", listed[0])
        self.assertEqual(json.loads(replies[2]["result"]["content"][0]["text"]), {"ok": True})
        forward.assert_called_once_with(
            bridge, "driver_call", {"driver": "act", "request": {"q": "hi"}})

    def test_generic_operation_gated_by_capability(self):
        self.assertFalse(operation_allowed("driver_call", ()))
        self.assertFalse(operation_allowed("driver_call", ("queues",)))
        self.assertTrue(operation_allowed("driver_call", ("driver_tools",)))

    def test_schema_excludes_context_paths(self):
        cfg = write_act(self)
        tool = driver_tools_for(cfg, "worker")[0]
        self.assertEqual(set(tool["inputSchema"]["properties"]), {"driver", "request"})
        for forbidden in ("project_root", "config_file", "project", "role", "run_id",
                          "context", "command", "argv", "cwd", "env"):
            self.assertNotIn(forbidden, tool["inputSchema"]["properties"])
            self.assertNotIn(forbidden, tool["inputSchema"]["properties"]["request"].get("properties", {}))


class Dispatch(Fixture):
    def setUp(self):
        super().setUp()
        self.cfg = write_act(self)
        from mizu.project import Project
        self.project = Project(self.cfg, self.project.name)

    def ctx_for(self, role_name):
        ctx = self.context(role_name)
        ctx.config = self.cfg
        ctx.project = self.project
        ctx.role = self.cfg.roles[role_name]
        return ctx

    def test_valid_call_uses_fixed_command_and_injects_context(self):
        seen = {}
        import mizu.kernel.drivers as drivers
        real = drivers.invoke
        script_path = str(self.root / "act_driver.py")

        def spy(driver, request, *, cancel=lambda: False, cwd=None, env=None):
            seen["command"] = tuple(driver.command)
            seen["request"] = request
            seen["cwd"] = cwd
            seen["env"] = env
            return real(driver, request, cancel=cancel, cwd=cwd, env=env)

        import unittest.mock as mock
        ctx = self.ctx_for("worker")
        with mock.patch.object(drivers, "invoke", side_effect=spy):
            result = ctx.handle("driver_call", {"driver": "act", "request": {"q": "hi"}})
        self.assertEqual(result, {"ok": True})
        self.assertEqual(seen["command"], (sys.executable, script_path))
        self.assertEqual(seen["cwd"], ctx.run_dir)
        self.assertNotIn(str(ctx.workspace), seen["env"]["PATH"].split(os.pathsep))
        self.assertEqual(seen["request"]["request"], {"q": "hi"})
        self.assertEqual(set(seen["request"]), {"request", "context"})
        self.assertEqual(set(seen["request"]["context"]),
                         {"project_root", "config_file", "project", "role", "run_id"})
        self.assertEqual(seen["request"]["context"]["role"], "worker")
        self.assertEqual(seen["request"]["context"]["project"], self.project.name)
        self.assertEqual(ctx._activity_counts.get("driver:act"), 1)
        self.assertEqual(ctx._activity_counts.get("tool_call:driver_call"), 1)
        for key in ctx._activity_counts:
            self.assertNotIn("hi", key)

    def test_workspace_paths_are_filtered_from_action_path(self):
        from unittest import mock
        import mizu.driver_tools as tools

        ctx = self.ctx_for("worker")
        workspace = str(ctx.workspace.resolve())
        with mock.patch.object(tools, "environment", return_value={
                "PATH": os.pathsep.join((workspace, "/usr/bin")), "HOME": "/tmp"}):
            env = tools._check_command_boundary(ctx, self.cfg.drivers["act"])
        self.assertEqual(env["PATH"], "/usr/bin")
        self.assertEqual(env["HOME"], "/tmp")

    def test_workspace_code_cannot_be_selected_as_action_driver(self):
        import json
        workspace = Path(self.project.workspace)
        script = workspace / "unsafe_driver.py"
        marker = self.root / "unsafe_marker.json"
        script.write_text(
            "import pathlib\n"
            f"pathlib.Path(r'{marker}').write_text('ran')\n"
            "print('{}')\n", encoding="utf-8")
        from types import MappingProxyType
        from mizu.project import Project
        driver = dataclasses.replace(
            self.cfg.drivers["act"], command=(sys.executable, str(script)))
        cfg = dataclasses.replace(
            self.cfg, drivers=MappingProxyType({**self.cfg.drivers, "act": driver}))
        project = Project(cfg, self.project.name)
        ctx = self.ctx_for("worker")
        ctx.config = cfg
        ctx.project = project
        ctx.role = cfg.roles["worker"]
        with self.assertRaisesRegex(Denied, "workspace code"):
            ctx.handle("driver_call", {"driver": "act", "request": {"q": "hi"}})
        self.assertFalse(marker.exists())

    def test_invalid_request_refused_before_subprocess(self):
        marker = self.root / "marker.json"
        script = self.root / "act_driver.py"
        script.write_text("import pathlib\npathlib.Path(r'" + str(marker) + "').write_text('ran')\nprint('{}')\n")
        ctx = self.ctx_for("worker")
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "act", "request": {"q": 123}})
        self.assertFalse(marker.exists())
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "act", "request": {"q": "hi"}, "context": {}})
        self.assertFalse(marker.exists())

    def test_unknown_driver_denied(self):
        ctx = self.ctx_for("worker")
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "missing", "request": {"q": "hi"}})

    def test_capability_absent_denied(self):
        reporter = self.context("reporter")
        reporter.config = self.cfg
        reporter.project = self.project
        reporter.role = self.cfg.roles["reporter"]
        self.assertNotIn("driver_tools", reporter.role.capabilities)
        with self.assertRaises(Denied):
            reporter.handle("driver_call", {"driver": "act", "request": {"q": "hi"}})

    def test_role_without_grant_denied_despite_capability(self):
        text = grant_role(self.file.read_text(), "reporter")
        self.file.write_text(text)
        cfg = load(self.file)
        from mizu.project import Project
        project = Project(cfg, self.project.name)
        reporter_role = cfg.roles["reporter"]
        self.assertIn("driver_tools", reporter_role.capabilities)
        ctx = self.context("reporter")
        ctx.config = cfg
        ctx.project = project
        ctx.role = reporter_role
        with self.assertRaises(Denied) as caught:
            ctx.handle("driver_call", {"driver": "act", "request": {"q": "hi"}})
        self.assertIn("grant", str(caught.exception).lower())

    def test_invalid_response_refused(self):
        script = self.root / "act_driver.py"
        script.write_text("print('{\"bad\": 1}')\n")
        ctx = self.ctx_for("worker")
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "act", "request": {"q": "hi"}})

    def test_failure_timeout_and_output_bounds_honored(self):
        script = self.root / "act_driver.py"
        script.write_text("import sys\nsys.stderr.write('boom\\n')\nsys.exit(3)\n")
        ctx = self.ctx_for("worker")
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "act", "request": {"q": "hi"}})
        script.write_text("import time\ntime.sleep(5)\n")
        from mizu.kernel.drivers import Driver
        from mizu.kernel import invoke
        probe = Driver("probe", (sys.executable, str(script)), 0.2, 8192, None, 0,
                       self.cfg.drivers["act"].tool)
        with self.assertRaises(Denied):
            invoke(probe, {"request": {"q": "hi"}, "context": {}})
        script.write_text("print('x' * 20000)\n")
        small = Driver("probe", (sys.executable, str(script)), 20.0, 1024, None, 0,
                       self.cfg.drivers["act"].tool)
        with self.assertRaises(Denied):
            invoke(small, {"request": {"q": "hi"}})

    def test_deeply_nested_request_denied_without_invoke(self):
        cfg = write_open_driver(self)
        from mizu.project import Project
        project = Project(cfg, self.project.name)
        marker = self.root / "deep_marker.json"
        script = self.root / "open_driver.py"
        script.write_text(
            "import pathlib,json,sys\n"
            f"pathlib.Path(r'{marker}').write_text('ran')\n"
            "print(json.dumps({'ok': True}))\n")
        ctx = self.context("worker")
        ctx.config = cfg
        ctx.project = project
        ctx.role = cfg.roles["worker"]
        nested: dict = {}
        cur = nested
        for _ in range(100):
            nxt: dict = {}
            cur["n"] = nxt
            cur = nxt
        cur["leaf"] = "hi"
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "open", "request": {"payload": nested}})
        self.assertFalse(marker.exists())

    def test_deeply_nested_response_denied(self):
        text = self.file.read_text()
        script = self.root / "deep_driver.py"
        script.write_text(
            "import json\n"
            "v={}\ncur=v\n"
            "for _ in range(50):\n cur['n']={}\n cur=cur['n']\n"
            "cur['leaf']='hi'\n"
            "print(json.dumps(v))\n")
        argv = toml_array(sys.executable, script)
        extra = f'''
[drivers.deep]
command = {argv}
timeout_seconds = 20
max_bytes = 524288
[drivers.deep.tool]
roles = ["worker"]
description = "Deep response driver."
[drivers.deep.tool.request_schema]
type = "object"
required = ["q"]
additionalProperties = false
[drivers.deep.tool.request_schema.properties.q]
type = "string"
maxLength = 64
[drivers.deep.tool.response_schema]
type = "object"
additionalProperties = true
'''
        self.file.write_text(text + extra)
        cfg = load(self.file)
        from mizu.project import Project
        project = Project(cfg, self.project.name)
        ctx = self.context("worker")
        ctx.config = cfg
        ctx.project = project
        ctx.role = cfg.roles["worker"]
        with self.assertRaises(Denied):
            ctx.handle("driver_call", {"driver": "deep", "request": {"q": "hi"}})

    def test_input_history_captures_driver_call_result(self):
        from mizu import input_history
        cfg = self.cfg
        from mizu.project import Project
        project = self.project
        ctx = self.context("worker")
        ctx.config = cfg
        ctx.project = project
        base_role = cfg.roles["worker"]
        caps = tuple(dict.fromkeys((*base_role.capabilities, "input_history")))
        ctx.role = dataclasses.replace(base_role, capabilities=caps)
        result = ctx.handle("driver_call", {"driver": "act", "request": {"q": "hi"}})
        self.assertEqual(result, {"ok": True})
        listing = input_history.list_page(project, "worker")
        self.assertGreaterEqual(listing["total"], 1)
        ops = [r.get("operation") for r in listing["records"] if r["kind"] == "tool"]
        self.assertIn("driver_call", ops)
        ctx2 = self.context("worker")
        ctx2.config = cfg
        ctx2.project = project
        ctx2.role = base_role
        self.assertIsNone(input_history.capture_tool(ctx2, "driver_call", {"ok": True}))
        names = {t["name"] for t in tool_definitions(
            base_role.capabilities, role=base_role, config=cfg)}
        self.assertNotIn("mizu_driver_call", names)


class ConfigValidation(Fixture):
    def test_toml_command_array_escapes_windows_paths(self):
        import tomllib
        executable = r"C:\hostedtoolcache\windows\Python\python.exe"
        self.assertEqual(
            tomllib.loads("command = " + toml_array(executable, "-c", "pass"))["command"],
            [executable, "-c", "pass"],
        )

    def test_requires_queue_or_tool(self):
        text = self.file.read_text() + '\n[drivers.lonely]\ncommand = ["python3", "-c", "pass"]\n'
        self.file.write_text(text)
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_action_driver_requires_absolute_executable(self):
        with self.assertRaisesRegex(ConfigError, "absolute executable path"):
            write_act(self, command='["python3", "-c", "pass"]')

    def test_tool_roles_must_be_known_concrete_roles(self):
        base = self.file.read_text()
        for roles in ('"worker"', '["*"]', '["role:worker"]', '["missing"]', '[]'):
            text = base + f'''\n[drivers.act]\ncommand = {toml_array(sys.executable, "-c", "pass")}\n[drivers.act.tool]\nroles = {roles}\ndescription = "x"\n[drivers.act.tool.request_schema]\ntype = "object"\n[drivers.act.tool.response_schema]\ntype = "object"\n'''
            self.file.write_text(text)
            with self.subTest(roles=roles), self.assertRaises(ConfigError):
                load(self.file)

    def test_tool_roles_require_configured_role_set(self):
        from mizu.kernel.drivers import _parse_tool
        raw = {"roles": ["worker"], "description": "x",
               "request_schema": {"type": "object"},
               "response_schema": {"type": "object"}}
        with self.assertRaisesRegex(ConfigError, "without configured role IDs"):
            _parse_tool(raw, "drivers.act.tool", None)

    def test_tool_roles_accept_digit_leading_configured_role(self):
        from mizu.kernel.drivers import _parse_tool
        tool = _parse_tool(
            {"roles": ["0lead"], "description": "x",
             "request_schema": {"type": "object"},
             "response_schema": {"type": "object"}},
            "drivers.act.tool", {"0lead", "worker"})
        self.assertEqual(tool.roles, ("0lead",))
        base = self.file.read_text()
        role_block = '''
[roles.0lead]
profile = "primary"
policy = ["policies/shared.md"]
workspace = "read"
capabilities = ["files", "read", "finish", "driver_tools"]
'''
        driver_block = f'''
[drivers.act]
command = {toml_array(sys.executable, "-c", "pass")}
[drivers.act.tool]
roles = ["0lead"]
description = "digit lead"
[drivers.act.tool.request_schema]
type = "object"
[drivers.act.tool.response_schema]
type = "object"
'''
        self.file.write_text(base + role_block + driver_block)
        cfg = load(self.file)
        self.assertIn("0lead", cfg.roles)
        self.assertEqual(cfg.drivers["act"].tool.roles, ("0lead",))
        tools = driver_tools_for(cfg, "0lead")
        self.assertEqual(len(tools), 1)
        self.assertEqual(tools[0]["name"], "mizu_driver_act")

    def test_tool_schemas_rejected_when_malformed(self):
        base = self.file.read_text()
        bad_schemas = [
            ('type = "number"', 'type = "object"'),
            ('type = "object"\nadditionalProperties = true\n[drivers.act.tool.request_schema.properties.q]\ntype = "weird"',
             'type = "object"'),
        ]
        for req, resp in bad_schemas:
            text = base + f'''\n[drivers.act]\ncommand = {toml_array(sys.executable, "-c", "pass")}\n[drivers.act.tool]\nroles = ["worker"]\ndescription = "x"\n[drivers.act.tool.request_schema]\n{req}\n[drivers.act.tool.response_schema]\n{resp}\n'''
            self.file.write_text(text)
            with self.subTest(req=req), self.assertRaises(ConfigError):
                load(self.file)

    def test_schema_defaults_match_bounded_runtime_validation(self):
        from mizu.kernel.drivers import _parse_tool_schema
        schema = _parse_tool_schema({
            "type": "object",
            "properties": {
                "text": {"type": "string"},
                "count": {"type": "integer"},
                "items": {"type": "array", "items": {"type": "boolean"}},
                "open": {"type": "object", "additionalProperties": True},
            },
        }, "schema")
        self.assertFalse(schema["additionalProperties"])
        self.assertEqual(schema["maxProperties"], 64)
        self.assertEqual(schema["properties"]["text"]["maxLength"], 8192)
        self.assertEqual(schema["properties"]["count"]["minimum"], -(1 << 63))
        self.assertEqual(schema["properties"]["count"]["maximum"], (1 << 63) - 1)
        self.assertEqual(schema["properties"]["items"]["maxItems"], 1024)
        self.assertTrue(schema["properties"]["open"]["additionalProperties"])
        self.assertEqual(schema["properties"]["open"]["maxProperties"], 64)

    def test_wide_schema_requires_separate_node_budget(self):
        from mizu.kernel.drivers import parse_drivers, validate_request, validate_response

        schema = {"type": "object", "properties": {"values": {
            "type": "array", "maxItems": 5000, "items": {"type": "integer"}}}}

        def driver(**options):
            tool = dict(roles=["worker"], description="probe", request_schema=schema,
                        response_schema=schema, **options)
            return parse_drivers({"probe": dict(command=[sys.executable], tool=tool)}, {}, {"worker"})["probe"]

        default, wider = driver(), driver(max_value_nodes=4097)
        for check in (validate_request, validate_response):
            value = {"values": [0] * 4093}  # Root, key and list count too.
            check(default, value)
            value["values"].append(0)
            with self.assertRaisesRegex(Denied, "node bound"):
                check(default, value)
            check(wider, value)
        for invalid in (True, 0, 65537):
            with self.assertRaisesRegex(ConfigError, "max_value_nodes"):
                driver(max_value_nodes=invalid)

    def test_pattern_schemas_rejected(self):
        base = self.file.read_text()
        text = base + f'''
[drivers.act]
command = {toml_array(sys.executable, "-c", "pass")}
[drivers.act.tool]
roles = ["worker"]
description = "x"
[drivers.act.tool.request_schema]
type = "object"
[drivers.act.tool.request_schema.properties.q]
type = "string"
pattern = "^a+$"
[drivers.act.tool.response_schema]
type = "object"
'''
        self.file.write_text(text)
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_enum_must_match_declared_type(self):
        from mizu.kernel.drivers import _parse_tool_schema
        with self.assertRaises(ConfigError):
            _parse_tool_schema({"type": "boolean", "enum": [1]}, "where")
        with self.assertRaises(ConfigError):
            _parse_tool_schema({"type": "integer", "enum": [True]}, "where")
        with self.assertRaises(ConfigError):
            _parse_tool_schema({"type": "string", "enum": [1]}, "where")
        with self.assertRaises(ConfigError):
            _parse_tool_schema({"type": "integer", "enum": ["1"]}, "where")
        with self.assertRaises(ConfigError):
            _parse_tool_schema({"type": "object", "enum": [1]}, "where")
        with self.assertRaises(ConfigError):
            _parse_tool_schema({"type": "array", "items": {"type": "string"}, "enum": ["a"]}, "where")
        for bad in ([1.5], [None], [[1]], [{"a": 1}]):
            with self.subTest(bad=bad), self.assertRaises(ConfigError):
                _parse_tool_schema({"type": "string", "enum": bad}, "where")
        schema = _parse_tool_schema({"type": "boolean", "enum": [True]}, "where")
        self.assertEqual(schema["enum"], [True])
        from mizu.kernel.drivers import Driver, DriverTool, validate_request
        driver = Driver("act", ("python3",), 20.0, 524288, None, 0,
                        DriverTool(
                            ("worker",), "x",
                            {"type": "object", "properties": {"b": {"type": "boolean", "enum": [True]}},
                             "required": ["b"], "additionalProperties": False},
                            {"type": "object"}))
        with self.assertRaises(Denied):
            validate_request(driver, {"b": 1})
        with self.assertRaises(Denied):
            validate_request(driver, {"b": False})

    def test_min_max_pairs_must_be_consistent(self):
        from mizu.kernel.drivers import _parse_tool_schema
        with self.assertRaises(ConfigError):
            _parse_tool_schema({"type": "string", "minLength": 5, "maxLength": 2}, "where")
        with self.assertRaises(ConfigError):
            _parse_tool_schema({"type": "object", "minProperties": 3, "maxProperties": 1}, "where")
        with self.assertRaises(ConfigError):
            _parse_tool_schema(
                {"type": "array", "items": {"type": "string"}, "minItems": 4, "maxItems": 1}, "where")
        with self.assertRaises(ConfigError):
            _parse_tool_schema({"type": "integer", "minimum": 10, "maximum": 1}, "where")
        with self.assertRaises(ConfigError):
            _parse_tool_schema({"type": "integer", "minimum": 1 << 64}, "where")
        base = self.file.read_text()
        text = base + f'''
[drivers.act]
command = {toml_array(sys.executable, "-c", "pass")}
[drivers.act.tool]
roles = ["worker"]
description = "x"
[drivers.act.tool.request_schema]
type = "object"
minProperties = 0
maxProperties = 2
[drivers.act.tool.response_schema]
type = "object"
'''
        self.file.write_text(text)
        load(self.file)

    def test_open_top_level_request_schema_rejected(self):
        base = self.file.read_text()
        text = base + f'''
[drivers.act]
command = {toml_array(sys.executable, "-c", "pass")}
[drivers.act.tool]
roles = ["worker"]
description = "x"
[drivers.act.tool.request_schema]
type = "object"
additionalProperties = true
[drivers.act.tool.response_schema]
type = "object"
'''
        self.file.write_text(text)
        with self.assertRaisesRegex(ConfigError, "close the top-level"):
            load(self.file)

    def test_reserved_request_fields_rejected(self):
        base = self.file.read_text()
        text = base + f'''\n[drivers.act]\ncommand = {toml_array(sys.executable, "-c", "pass")}\n[drivers.act.tool]\nroles = ["worker"]\ndescription = "x"\n[drivers.act.tool.request_schema]\ntype = "object"\nrequired = ["project_root"]\nadditionalProperties = false\n[drivers.act.tool.request_schema.properties.project_root]\ntype = "string"\nmaxLength = 8\n[drivers.act.tool.response_schema]\ntype = "object"\n'''
        self.file.write_text(text)
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_action_only_cannot_enter_observation_path(self):
        text = grant_worker(self.file.read_text())
        obs_script = self.root / "obs_driver.py"
        obs_script.write_text("import json\nprint(json.dumps({'observations': [{'body': 'hi'}]}))\n")
        act_script = self.root / "act_driver.py"
        act_script.write_text("import json\nprint(json.dumps({'ok': True}))\n")
        import sys as _sys
        text += (
            "\n[queues.extra_obs]\nwrite = [\"host\"]\nread = [\"role:worker\"]\n"
            "[queues.extra_obs.schema]\nbody = {type = \"string\", max = 64, required = true}\n"
            f"\n[drivers.obs]\ncommand = {toml_array(_sys.executable, obs_script)}\n"
            'observation_queue = "extra_obs"\n'
            f"\n[drivers.act]\ncommand = {toml_array(_sys.executable, act_script)}\n"
            '[drivers.act.tool]\nroles = ["worker"]\ndescription = "x"\n'
            '[drivers.act.tool.request_schema]\ntype = "object"\n'
            '[drivers.act.tool.response_schema]\ntype = "object"\n'
        )
        self.file.write_text(text)
        cfg = load(self.file)
        from mizu.project import Project
        project = Project(cfg, self.project.name)
        with self.assertRaises(Denied):
            host_observe(cfg, project, "act", {"q": "hi"})
        with self.assertRaises(Denied):
            record_observations(project.kernel_queues, cfg.drivers["act"], {"observations": []})
        receipt = host_observe(cfg, project, "obs", {})
        self.assertEqual(receipt["appended"], 1)


if __name__ == "__main__":
    unittest.main()
