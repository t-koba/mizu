"""Generic configured drivers: bounded, operator-owned host programs.

A driver is an operator-configured command that speaks one JSON
request/response protocol over stdin/stdout. The kernel passes a request and
returns a response without interpreting its contents; an observing driver
reports what it found as plain objects that are appended to a declared queue.
A role-callable action driver instead exposes a typed tool: the model calls
it through the single ``driver_call`` bridge operation and the kernel
validates the typed request/response against the declared schemas.
No name of an external system, record, state, event or workflow appears here:
commands, bounds, destination queues, role grants and schemas are deployment
configuration.

Schema: ``[drivers.<name>]`` declares ``command``, ``timeout_seconds``,
``max_bytes``, ``diagnostic_bytes`` and at least one of ``observation_queue``
or ``[drivers.<name>.tool]``. A response is one JSON object; an observation
response carries an ``observations`` list of plain objects. A tool declaration
carries ``roles`` (concrete configured role IDs), a bounded model-visible
``description`` and typed ``request_schema``/``response_schema`` without
``pattern`` (string patterns are refused; only static ``protocol.py`` patterns
remain for built-in tools). Bounds: the
canonical request and the program's combined output are each capped at
``max_bytes``; a single call is bounded by ``timeout_seconds`` and an
observation response holds at most 1024 objects. Tool schemas are bounded in
size, node count and depth; callable-tool request/response values are bounded
by an iterative shape check before schema traversal. Trust: the command is
operator configuration, never model-provided argv, and never run in the
sandbox. Requests and
responses, including the bounded stderr tail attached to a nonzero-exit
failure, stay external-untrusted. Retry: one invocation per call under an
optional ``cancel`` callback, with no automatic replay. Evidence: callers bind
the returned dict and append receipt to their own records; the kernel records
no driver-specific evidence. Failure: fail-closed ``Denied`` on any bound,
exit, transport, decoding or schema violation, and on any observation body the
destination queue refuses.
"""
from __future__ import annotations

import copy
import dataclasses
import math
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any

from ..errors import ConfigError, Denied
from ..fs import ID, canonical, loads_finite
from ..process import (
    ADAPTER_DIAGNOSTIC_BYTES_MAX, adapter_failure_diagnostic, run,
)
from .queues import NAME, allows

#: One call wall deadline: one second to one day.
TIMEOUT_DEFAULT = 20.0
TIMEOUT_MIN = 1
TIMEOUT_MAX = 86400
#: Canonical request and combined program output byte cap: 1 KiB to 16 MiB.
MAX_BYTES_DEFAULT = 524288
MAX_BYTES_MIN = 1024
MAX_BYTES_MAX = 16777216
#: Stderr tail attached to a nonzero-exit failure; zero disables it.
DIAGNOSTIC_BYTES_DEFAULT = 0
#: Upper observation count in one response; a fixed mechanism bound.
MAX_OBSERVATIONS = 1024
_COMMAND_KEYS = frozenset({"command", "timeout_seconds", "max_bytes",
                          "diagnostic_bytes"})
_TOOL_KEYS = frozenset({"roles", "description", "request_schema", "response_schema"})

#: Model-visible tool description bound (characters, no NUL/controls).
TOOL_DESCRIPTION_MAX = 2000
#: Tool schema mechanism bounds (fixed, never operator policy).
TOOL_SCHEMA_MAX_CHARS = 8192
TOOL_SCHEMA_MAX_NODES = 64
TOOL_SCHEMA_MAX_DEPTH = 8
TOOL_SCHEMA_MAX_PROPERTIES = 64
TOOL_SCHEMA_STRING_MAX = 8192
TOOL_SCHEMA_ARRAY_MAX = 1024
TOOL_SCHEMA_ENUM_MAX = 64
TOOL_ROLES_MAX = 64
#: Request/response value shape bounds (fixed mechanism, iterative check).
#: Values deeper or larger than this are denied before any recursive
#: traversal or serialization, so hostile nesting cannot raise outside Denied.
TOOL_VALUE_MAX_DEPTH = 32
TOOL_VALUE_MAX_NODES = 4096

_SCHEMA_TYPES = frozenset({"object", "string", "integer", "boolean", "array"})


@dataclasses.dataclass(frozen=True)
class DriverTool:
    roles: tuple[str, ...]
    description: str
    request_schema: dict
    response_schema: dict


@dataclasses.dataclass(frozen=True)
class Driver:
    name: str
    command: tuple[str, ...]
    timeout_seconds: float
    max_bytes: int
    observation_queue: str | None
    diagnostic_bytes: int
    tool: DriverTool | None = None


def _number(value: Any, where: str, low: int, high: int, *, integral: bool = False):
    """Return a bounded finite number, coerced to int when bytes require it."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{where} must be a finite number in [{low}, {high}]")
    if isinstance(value, int):
        # No finite conversion is needed; huge integers are rejected by the
        # range check rather than overflowing a float conversion.
        finite = True
    else:
        finite = math.isfinite(value)
    if (not finite or not low <= value <= high
            or (integral and int(value) != value)):
        raise ConfigError(f"{where} must be a finite number in [{low}, {high}]")
    return int(value) if integral else float(value)


def _parse_tool_schema(raw: Any, where: str, *, response=False) -> dict:
    """Validate one typed tool schema; return a deep copy. Fail closed."""
    if not isinstance(raw, Mapping):
        raise ConfigError(f"{where} must be a table")
    try:
        size = len(canonical(dict(raw)))
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise ConfigError(f"{where} is not JSON-serializable") from exc
    if size > TOOL_SCHEMA_MAX_CHARS:
        raise ConfigError(f"{where} exceeds {TOOL_SCHEMA_MAX_CHARS} bytes")
    nodes = [0]

    def check(node: Any, path: str, depth: int) -> None:
        if depth > TOOL_SCHEMA_MAX_DEPTH:
            raise ConfigError(f"{path} exceeds schema depth {TOOL_SCHEMA_MAX_DEPTH}")
        nodes[0] += 1
        if nodes[0] > TOOL_SCHEMA_MAX_NODES:
            raise ConfigError(f"{where} exceeds {TOOL_SCHEMA_MAX_NODES} schema nodes")
        if not isinstance(node, Mapping):
            raise ConfigError(f"{path} must be a table")
        kind = node.get("type")
        if response and depth and kind == ["object", "null"]:
            kind = "object"
        if not isinstance(kind, str) or kind not in _SCHEMA_TYPES:
            raise ConfigError(f"{path}.type must be one of {sorted(_SCHEMA_TYPES)}")
        allowed = {"type", "description", "enum"}
        if kind == "object":
            allowed |= {"properties", "required", "additionalProperties",
                        "minProperties", "maxProperties"}
        elif kind == "string":
            allowed |= {"minLength", "maxLength"}
        elif kind == "integer":
            allowed |= {"minimum", "maximum"}
        elif kind == "array":
            allowed |= {"items", "minItems", "maxItems", "uniqueItems"}
        elif kind == "boolean":
            pass
        unknown = set(node) - allowed
        if unknown:
            raise ConfigError(f"Unsupported keys in {path}: {', '.join(sorted(unknown))}")
        desc = node.get("description")
        if desc is not None and (not isinstance(desc, str) or len(desc) > TOOL_DESCRIPTION_MAX
                                 or "\x00" in desc):
            raise ConfigError(f"{path}.description must be a string of at most {TOOL_DESCRIPTION_MAX} chars")
        enum = node.get("enum")
        if enum is not None:
            if not isinstance(enum, list) or not enum or len(enum) > TOOL_SCHEMA_ENUM_MAX:
                raise ConfigError(f"{path}.enum must list 1-{TOOL_SCHEMA_ENUM_MAX} scalar values")
            if kind in ("object", "array"):
                raise ConfigError(f"{path}.enum values must match {kind} type")
            seen: list = []
            for value in enum:
                if kind == "string":
                    if type(value) is not str:
                        raise ConfigError(f"{path}.enum values must match string type")
                elif kind == "integer":
                    if type(value) is not int:
                        raise ConfigError(f"{path}.enum values must match integer type")
                elif kind == "boolean":
                    if type(value) is not bool:
                        raise ConfigError(f"{path}.enum values must match boolean type")
                else:
                    raise ConfigError(f"{path}.enum values must match {kind} type")
                if isinstance(value, str):
                    if len(value) > TOOL_SCHEMA_STRING_MAX or "\x00" in value:
                        raise ConfigError(f"{path}.enum strings must be bounded without NUL")
                if isinstance(value, int) and not isinstance(value, bool):
                    if not -(1 << 63) <= value <= (1 << 63) - 1:
                        raise ConfigError(f"{path}.enum integers out of range")
                if any(type(prior) is type(value) and prior == value for prior in seen):
                    raise ConfigError(f"{path}.enum must not repeat values")
                seen.append(value)
        if kind == "object":
            props = node.get("properties", {})
            if not isinstance(props, dict):
                raise ConfigError(f"{path}.properties must be a table")
            if len(props) > TOOL_SCHEMA_MAX_PROPERTIES:
                raise ConfigError(f"{path}.properties exceeds {TOOL_SCHEMA_MAX_PROPERTIES} entries")
            for key in props:
                if not isinstance(key, str) or not key or len(key) > 128 or "\x00" in key:
                    raise ConfigError(f"{path}.properties keys must be bounded nonempty strings")
            required = node.get("required", [])
            if not isinstance(required, list) or any(not isinstance(r, str) for r in required):
                raise ConfigError(f"{path}.required must be an array of strings")
            if len(set(required)) != len(required) or any(r not in props for r in required):
                raise ConfigError(f"{path}.required must name distinct declared properties")
            additional = node.get("additionalProperties", False)
            if type(additional) is not bool:
                raise ConfigError(f"{path}.additionalProperties must be boolean")
            for bound in ("minProperties", "maxProperties"):
                if bound in node:
                    value = node[bound]
                    if type(value) is not int or not 0 <= value <= TOOL_SCHEMA_MAX_PROPERTIES:
                        raise ConfigError(f"{path}.{bound} must be an integer in [0, {TOOL_SCHEMA_MAX_PROPERTIES}]")
            low = node.get("minProperties")
            high = node.get("maxProperties")
            if low is not None and high is not None and low > high:
                raise ConfigError(f"{path}.minProperties exceeds maxProperties")
            for key, child in props.items():
                check(child, f"{path}.properties.{key}", depth + 1)
        elif kind == "string":
            for bound in ("minLength", "maxLength"):
                if bound in node:
                    value = node[bound]
                    if type(value) is not int or not 0 <= value <= TOOL_SCHEMA_STRING_MAX:
                        raise ConfigError(f"{path}.{bound} must be an integer in [0, {TOOL_SCHEMA_STRING_MAX}]")
            low = node.get("minLength")
            high = node.get("maxLength")
            if low is not None and high is not None and low > high:
                raise ConfigError(f"{path}.minLength exceeds maxLength")
        elif kind == "integer":
            for bound in ("minimum", "maximum"):
                if bound in node:
                    value = node[bound]
                    if (type(value) is not int
                            or not -(1 << 63) <= value <= (1 << 63) - 1):
                        raise ConfigError(f"{path}.{bound} must be a signed 64-bit integer")
            low = node.get("minimum", -(1 << 63))
            high = node.get("maximum", (1 << 63) - 1)
            if low > high:
                raise ConfigError(f"{path}.minimum exceeds maximum")
        elif kind == "array":
            items = node.get("items")
            if items is None:
                raise ConfigError(f"{path}.items is required for array schemas")
            for bound in ("minItems", "maxItems"):
                if bound in node:
                    value = node[bound]
                    if type(value) is not int or not 0 <= value <= TOOL_SCHEMA_ARRAY_MAX:
                        raise ConfigError(f"{path}.{bound} must be an integer in [0, {TOOL_SCHEMA_ARRAY_MAX}]")
            low = node.get("minItems")
            high = node.get("maxItems")
            if low is not None and high is not None and low > high:
                raise ConfigError(f"{path}.minItems exceeds maxItems")
            unique = node.get("uniqueItems", False)
            if type(unique) is not bool:
                raise ConfigError(f"{path}.uniqueItems must be boolean")
            check(items, f"{path}.items", depth + 1)

    check(dict(raw), where, 0)
    schema = copy.deepcopy(dict(raw))

    def normalize(node: dict) -> None:
        """Make Mizu's bounded validator rules explicit in provider schemas."""
        kind = node["type"]
        if kind in ("object", ["object", "null"]):
            node.setdefault("additionalProperties", False)
            node.setdefault("maxProperties", TOOL_SCHEMA_MAX_PROPERTIES)
            for child in node.get("properties", {}).values():
                normalize(child)
        elif kind == "string":
            node.setdefault("maxLength", TOOL_SCHEMA_STRING_MAX)
        elif kind == "integer":
            node.setdefault("minimum", -(1 << 63))
            node.setdefault("maximum", (1 << 63) - 1)
        elif kind == "array":
            node.setdefault("maxItems", TOOL_SCHEMA_ARRAY_MAX)
            normalize(node["items"])

    normalize(schema)
    try:
        normalized_size = len(canonical(schema))
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise ConfigError(f"{where} is not JSON-serializable") from exc
    if normalized_size > TOOL_SCHEMA_MAX_CHARS:
        raise ConfigError(f"{where} exceeds {TOOL_SCHEMA_MAX_CHARS} bytes after defaults")
    return schema


def _parse_tool(raw: Any, where: str, role_names: set[str] | None) -> DriverTool:
    """Validate one ``[drivers.<name>.tool]`` table."""
    if not isinstance(raw, Mapping):
        raise ConfigError(f"{where} must be a table")
    unknown = set(raw) - _TOOL_KEYS
    if unknown:
        raise ConfigError(f"Unknown keys in {where}: {', '.join(sorted(unknown))}")
    missing = _TOOL_KEYS - set(raw)
    if missing:
        raise ConfigError(f"Missing keys in {where}: {', '.join(sorted(missing))}")
    roles = raw.get("roles")
    if (not isinstance(roles, list) or not roles or len(roles) > TOOL_ROLES_MAX
            or any(not isinstance(r, str) for r in roles)):
        raise ConfigError(f"{where}.roles must be a nonempty array of role names")
    if len(set(roles)) != len(roles):
        raise ConfigError(f"{where}.roles must not repeat roles")
    if role_names is None:
        raise ConfigError(f"{where}.roles cannot be validated without configured role IDs")
    for role in roles:
        if not ID.fullmatch(role):
            raise ConfigError(f"{where}.roles holds an invalid role name: {role}")
        if role_names is not None and role not in role_names:
            raise ConfigError(f"{where}.roles names an unknown role: {role}")
    description = raw.get("description")
    if (not isinstance(description, str) or not 1 <= len(description) <= TOOL_DESCRIPTION_MAX
            or "\x00" in description):
        raise ConfigError(f"{where}.description must be 1-{TOOL_DESCRIPTION_MAX} chars without NUL")
    if any(ord(c) < 0x20 and c not in ("\n", "\t") for c in description):
        raise ConfigError(f"{where}.description must not hold control characters")
    request_schema = _parse_tool_schema(raw.get("request_schema"), f"{where}.request_schema")
    response_schema = _parse_tool_schema(raw.get("response_schema"), f"{where}.response_schema", response=True)
    if request_schema.get("type") != "object" or response_schema.get("type") != "object":
        raise ConfigError(f"{where} request/response schemas must be objects")
    if request_schema.get("additionalProperties", False):
        raise ConfigError(f"{where}.request_schema must close the top-level request object")
    reserved = {"command", "argv", "cwd", "env", "environment", "executable", "path",
                "workspace", "project_root", "config_file", "project", "role", "run_id",
                "actor", "code", "config", "context", "driver"}
    top = set((request_schema.get("properties") or {}))
    clash = top & reserved
    if clash:
        raise ConfigError(f"{where}.request_schema must not declare reserved fields: "
                          f"{', '.join(sorted(clash))}")
    return DriverTool(tuple(roles), description, request_schema, response_schema)


def parse_command(name: str, spec: Any, where: str) -> Driver:
    """Parse bounded argv without granting observation or model access."""
    if not isinstance(spec, Mapping):
        raise ConfigError(f"{where} must be a table")
    unknown = set(spec) - _COMMAND_KEYS
    if unknown:
        raise ConfigError(f"Unknown keys in {where}: {', '.join(sorted(unknown))}")
    command = spec.get("command")
    if not isinstance(command, list) or not command:
        raise ConfigError(f"{where}.command must be a non-empty argv array")
    if any(not isinstance(arg, str) or not arg or "\n" in arg or "\x00" in arg
           for arg in command):
        raise ConfigError(f"{where}.command must hold nonempty strings without newlines or NUL")
    timeout = _number(spec.get("timeout_seconds", TIMEOUT_DEFAULT),
                      f"{where}.timeout_seconds", TIMEOUT_MIN, TIMEOUT_MAX)
    maximum = _number(spec.get("max_bytes", MAX_BYTES_DEFAULT),
                      f"{where}.max_bytes", MAX_BYTES_MIN, MAX_BYTES_MAX, integral=True)
    diagnostic = spec.get("diagnostic_bytes", DIAGNOSTIC_BYTES_DEFAULT)
    if type(diagnostic) is not int or not 0 <= diagnostic <= ADAPTER_DIAGNOSTIC_BYTES_MAX:
        raise ConfigError(f"{where}.diagnostic_bytes must be an integer in "
                          f"[0, {ADAPTER_DIAGNOSTIC_BYTES_MAX}]")
    return Driver(name, tuple(command), timeout, maximum, None, diagnostic)


def parse_drivers(raw: Any, queues: Mapping[str, Any], role_names: Any = None) -> Mapping[str, Driver]:
    """Validate every declared driver; refuse the whole set on any error."""
    if not isinstance(raw, Mapping):
        raise ConfigError("drivers must be a table")
    names: set[str] | None = None
    if role_names is not None:
        try:
            names = set(role_names)
        except TypeError as exc:
            raise ConfigError("drivers role names must be iterable") from exc
        for role in names:
            if not isinstance(role, str):
                raise ConfigError("drivers role names must be strings")
    result = {}
    for name, spec in raw.items():
        where = f"drivers.{name}"
        if not isinstance(name, str) or not NAME.fullmatch(name):
            raise ConfigError(f"{where} must be a lowercase identifier")
        if not isinstance(spec, Mapping):
            raise ConfigError(f"{where} must be a table")
        driver = parse_command(name, {k: v for k, v in spec.items()
                                      if k not in ("observation_queue", "tool")}, where)
        queue = spec.get("observation_queue")
        tool_raw = spec.get("tool")
        if queue is None and tool_raw is None:
            raise ConfigError(f"{where} must declare observation_queue, tool, or both")
        if queue is not None:
            if (not isinstance(queue, str) or queue not in queues
                    or not allows(queues[queue].write, "host")):
                raise ConfigError(f"{where}.observation_queue must name a declared queue that host may write")
        tool = None
        if tool_raw is not None:
            from ..protocol import DRIVER_TOOL_NAME_PREFIX, MAX_MODEL_TOOL_NAME_CHARS
            if len(DRIVER_TOOL_NAME_PREFIX) + len(name) > MAX_MODEL_TOOL_NAME_CHARS:
                raise ConfigError(
                    f"{where} action tool name exceeds {MAX_MODEL_TOOL_NAME_CHARS} characters")
            if not Path(driver.command[0]).is_absolute():
                raise ConfigError(f"{where}.command[0] must be an absolute executable path for action drivers")
            tool = _parse_tool(tool_raw, f"{where}.tool", names)
        result[name] = dataclasses.replace(driver, observation_queue=queue, tool=tool)
    return MappingProxyType(result)


def _check_shape(value: Any) -> None:
    """Iteratively bound a JSON value's shape before recursion or serialization.

    Counts nodes, limits container depth and refuses NUL without recursion.
    Callable-driver request and response values pass through here before
    recursive schema traversal or serialization. Non-JSON scalars and
    non-string keys are denied; ``canonical`` would refuse them later too.
    """
    count = 0
    stack: list[tuple[Any, int]] = [(value, 0)]
    while stack:
        obj, depth = stack.pop()
        count += 1
        if count > TOOL_VALUE_MAX_NODES:
            raise Denied("Driver value exceeds node bound")
        if isinstance(obj, dict):
            if depth > TOOL_VALUE_MAX_DEPTH:
                raise Denied("Driver value exceeds depth bound")
            if count + 2 * len(obj) > TOOL_VALUE_MAX_NODES:
                raise Denied("Driver value exceeds node bound")
            for key, item in obj.items():
                if not isinstance(key, str):
                    raise Denied("Driver value must have string keys")
                if "\x00" in key:
                    raise Denied("Driver value must not contain NUL")
                count += 1
                if count > TOOL_VALUE_MAX_NODES:
                    raise Denied("Driver value exceeds node bound")
                stack.append((item, depth + 1))
        elif isinstance(obj, (list, tuple)):
            if depth > TOOL_VALUE_MAX_DEPTH:
                raise Denied("Driver value exceeds depth bound")
            if count + len(obj) > TOOL_VALUE_MAX_NODES:
                raise Denied("Driver value exceeds node bound")
            stack.extend((item, depth + 1) for item in obj)
        elif isinstance(obj, str):
            if "\x00" in obj:
                raise Denied("Driver value must not contain NUL")
        elif obj is None or isinstance(obj, (bool, int)):
            continue
        elif isinstance(obj, float) and math.isfinite(obj):
            continue
        else:
            raise Denied("Driver value is not JSON-serializable")


def _has_nul(value: Any) -> bool:
    """Iteratively detect NUL without recursing into untrusted JSON."""
    stack: list[Any] = [value]
    while stack:
        obj = stack.pop()
        if isinstance(obj, str):
            if "\x00" in obj:
                return True
        elif isinstance(obj, dict):
            for key, item in obj.items():
                if isinstance(key, str) and "\x00" in key:
                    return True
                stack.append(item)
                # Keys are strings; non-string keys hold no NUL but are
                # rejected later by the shape check.
        elif isinstance(obj, (list, tuple)):
            stack.extend(obj)
    return False


def _no_duplicates(pairs: list) -> dict:
    seen: dict = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError("Duplicate key")
        seen[key] = value
    return seen


def _loads(raw: str) -> Any:
    return loads_finite(raw, object_pairs_hook=_no_duplicates)


def invoke(driver: Driver, request: dict, *, cancel=lambda: False,
           cwd: Path | None = None, env: dict[str, str] | None = None) -> dict:
    """Run one configured program once and return its external-untrusted object.

    ``request`` is a plain dict; ``cancel`` is polled by the bounded runner. A
    successful response is any JSON object, returned verbatim. All failures
    raise ``Denied``; a normally exited nonzero program may attach a bounded,
    labelled stderr diagnostic.
    """
    if not isinstance(request, dict):
        raise Denied("Driver request must be a dict")
    if _has_nul(request):
        raise Denied("Driver request must not contain NUL")
    try:
        payload = canonical(request)
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise Denied("Driver request is not JSON-serializable") from exc
    if len(payload) > driver.max_bytes:
        raise Denied("Driver request exceeds byte limit")
    bounds = {"timeout": driver.timeout_seconds, "maximum": driver.max_bytes,
              "input_data": payload + b"\n", "cancel": cancel}
    if cwd is not None:
        bounds["cwd"] = cwd
    if env is not None:
        bounds["env"] = env
    result = run(list(driver.command), **bounds)
    if result.reason == "timeout":
        raise Denied("Driver timed out")
    if result.reason == "output_limit":
        raise Denied("Driver response exceeds byte limit")
    if result.exit_code != 0 or result.reason != "exited":
        diagnostic = adapter_failure_diagnostic(
            result, source="driver", maximum_bytes=driver.diagnostic_bytes)
        raise Denied(f"Driver failed ({result.reason}){diagnostic}")
    try:
        response = _loads(result.stdout)
    except (ValueError, RecursionError, UnicodeError) as exc:
        raise Denied("Driver must return a JSON object") from exc
    if not isinstance(response, dict):
        raise Denied("Driver must return a JSON object")
    return response


def validate_request(driver: Driver, value: Any) -> None:
    """Validate a model request against the driver's declared request schema."""
    if driver.tool is None:
        raise Denied(f"Driver has no callable tool: {driver.name}")
    if not isinstance(value, dict):
        raise Denied("Driver request must be an object")
    try:
        _check_shape(value)
    except RecursionError as exc:
        raise Denied("Driver request exceeds depth bound") from exc
    from ..protocol import validate
    try:
        validate(value, driver.tool.request_schema, "request")
    except RecursionError as exc:
        raise Denied("Driver request exceeds depth bound") from exc


def validate_response(driver: Driver, value: Any) -> None:
    """Validate a driver response against the declared response schema."""
    if driver.tool is None:
        raise Denied(f"Driver has no callable tool: {driver.name}")
    if not isinstance(value, dict):
        raise Denied("Driver response must be an object")
    try:
        _check_shape(value)
    except RecursionError as exc:
        raise Denied("Driver response exceeds depth bound") from exc
    from ..protocol import validate
    try:
        validate(value, driver.tool.response_schema, "response")
    except RecursionError as exc:
        raise Denied("Driver response exceeds depth bound") from exc


def record_observations(store: Any, driver: Driver, response: dict) -> dict:
    """Append a response's observations to the declared queue as ``host``.

    Observation bodies are opaque to the kernel: the queue's own schema and
    body bound validate each one. Appends are sequential and not transactional;
    a refusal raises ``Denied`` and reports no success receipt. The returned
    dict has no meaning beyond the count appended. Action-only drivers (no
    observation queue) are refused and never enter this path.
    """
    if driver.observation_queue is None:
        raise Denied("Driver has no observation queue")
    if not isinstance(response, dict):
        raise Denied("Driver response must be a dict")
    items = response.get("observations")
    if not isinstance(items, list):
        raise Denied("Driver response must carry a list of observations")
    if len(items) > MAX_OBSERVATIONS:
        raise Denied("Driver response carries too many observations")
    appended = 0
    for body in items:
        if type(body) is not dict:
            raise Denied("Each observation must be a plain object")
        store.append(driver.observation_queue, body, "host")
        appended += 1
    return {"appended": appended}
