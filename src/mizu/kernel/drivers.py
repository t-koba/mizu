"""Generic configured drivers: bounded, operator-owned host programs.

A driver is an operator-configured command that speaks one bounded JSON
request/response protocol over stdin/stdout. A single role-granted tool can
call any configured driver by name; request and response objects remain opaque
to the kernel. An observing driver reports plain objects that the kernel appends
to its declared queue. Commands, bounds, destination queues and role grants are
configuration; operation-specific schemas and meaning belong to the driver and
its caller.

Schema: ``[drivers.<name>]`` declares ``command``, ``timeout_seconds``,
``max_bytes`` and ``diagnostic_bytes``, with optional ``observation_queue``
and ``roles``. A driver with neither is an action available only to trusted
host code. Bounds: request and combined program output are each capped at
``max_bytes``; a call is bounded by ``timeout_seconds``; generic JSON values
have a fixed depth and configured node bound; an observation response holds at
most 1024 objects. Trust: the command
is operator configuration, never model-provided argv, and never run in the
sandbox. Requests and responses, including the bounded stderr tail attached to
a nonzero-exit failure, stay external-untrusted. Retry: one invocation per call
under an optional ``cancel`` callback, with no automatic replay. Evidence:
callers bind returned data and append receipts to their own records; the kernel
records no driver-specific evidence. Failure: fail-closed ``Denied`` on any
bound, exit, transport or decoding violation, and on any observation body the
destination queue refuses.
"""
from __future__ import annotations

import dataclasses
import math
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any

from ..errors import ConfigError, Denied
from ..fs import ID, canonical, loads_finite, unique_object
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
COMMAND_KEYS = frozenset({"command", "timeout_seconds", "max_bytes",
                          "diagnostic_bytes"})
#: Generic request/response value bound before serialization or interpretation.
VALUE_MAX_DEPTH = 32
VALUE_MAX_NODES = 4096
VALUE_MAX_NODES_MAX = 65536
#: Model-visible contract bound for one role-callable driver.
TOOL_DESCRIPTION_MAX = 2000


@dataclasses.dataclass(frozen=True)
class Driver:
    name: str
    command: tuple[str, ...]
    timeout_seconds: float
    max_bytes: int
    observation_queue: str | None
    diagnostic_bytes: int
    roles: tuple[str, ...] = ()
    max_value_nodes: int = VALUE_MAX_NODES
    description: str = ""


def _number(value: Any, where: str, low: int, high: int, *, integral: bool = False):
    """Return a bounded finite number, coerced to int when bytes require it."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{where} must be a finite number in [{low}, {high}]")
    finite = isinstance(value, int) or math.isfinite(value)
    if (not finite or not low <= value <= high
            or (integral and int(value) != value)):
        raise ConfigError(f"{where} must be a finite number in [{low}, {high}]")
    return int(value) if integral else float(value)


def parse_command(name: str, spec: Any, where: str) -> Driver:
    """Parse bounded argv without granting observation or model access."""
    if not isinstance(spec, Mapping):
        raise ConfigError(f"{where} must be a table")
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
    """Validate bounded driver commands, their queue destinations and call grants."""
    if not isinstance(raw, Mapping):
        raise ConfigError("drivers must be a table")
    names = None if role_names is None else set(role_names)
    if names is not None and any(not isinstance(role, str) for role in names):
        raise ConfigError("drivers role names must be strings")
    result = {}
    allowed = COMMAND_KEYS | {"observation_queue", "roles", "description"}
    for name, spec in raw.items():
        where = f"drivers.{name}"
        if not isinstance(name, str) or not NAME.fullmatch(name):
            raise ConfigError(f"{where} must be a lowercase identifier")
        if not isinstance(spec, Mapping):
            raise ConfigError(f"{where} must be a table")
        unknown = set(spec) - allowed - {"max_value_nodes"}
        if unknown:
            raise ConfigError(f"Unknown keys in {where}: {', '.join(sorted(unknown))}")
        driver = parse_command(name, spec, where)
        max_value_nodes = spec.get("max_value_nodes", VALUE_MAX_NODES)
        if type(max_value_nodes) is not int or not 1 <= max_value_nodes <= VALUE_MAX_NODES_MAX:
            raise ConfigError(f"{where}.max_value_nodes must be an integer in [1, {VALUE_MAX_NODES_MAX}]")
        queue = spec.get("observation_queue")
        if queue is not None and (not isinstance(queue, str) or queue not in queues
                                  or not allows(queues[queue].write, "host")):
            raise ConfigError(f"{where}.observation_queue must name a declared queue that host may write")
        roles = spec.get("roles", [])
        if (not isinstance(roles, list) or ("roles" in spec and not roles)
                or len(roles) > 64 or any(not isinstance(role, str) for role in roles)):
            raise ConfigError(f"{where}.roles must be a nonempty bounded array of role names")
        if len(set(roles)) != len(roles):
            raise ConfigError(f"{where}.roles must not repeat roles")
        description = spec.get("description", "")
        if (not isinstance(description, str)
                or ("description" in spec and
                    (not description.strip() or not 1 <= len(description) <= TOOL_DESCRIPTION_MAX))
                or "\x00" in description
                or any(ord(char) < 0x20 and char not in ("\n", "\t") for char in description)):
            raise ConfigError(f"{where}.description must be 1-{TOOL_DESCRIPTION_MAX} chars without controls")
        if roles and not description.strip():
            raise ConfigError(f"{where}.description is required for a role-callable driver")
        if roles:
            if names is None:
                raise ConfigError(f"{where}.roles cannot be validated without configured role IDs")
            for role in roles:
                if not ID.fullmatch(role) or role not in names:
                    raise ConfigError(f"{where}.roles names an invalid or unknown role: {role}")
            if not Path(driver.command[0]).is_absolute():
                raise ConfigError(f"{where}.command[0] must be an absolute executable path for callable drivers")
        result[name] = dataclasses.replace(driver, observation_queue=queue, roles=tuple(roles),
                                           max_value_nodes=max_value_nodes,
                                           description=description)
    return MappingProxyType(result)


def _check_shape(value: Any, max_nodes: int) -> None:
    """Iteratively bound a JSON value's shape before recursion or serialization.

    Counts keys and values, limits container depth and refuses NUL without
    recursion. Generic driver input and output pass through here before
    serialization or return. Non-JSON scalars and non-string keys are denied.
    """
    count = 0
    stack: list[tuple[Any, int]] = [(value, 0)]
    while stack:
        obj, depth = stack.pop()
        count += 1
        if count > max_nodes:
            raise Denied("Driver value exceeds node bound")
        if isinstance(obj, dict):
            if depth > VALUE_MAX_DEPTH:
                raise Denied("Driver value exceeds depth bound")
            if count + 2 * len(obj) > max_nodes:
                raise Denied("Driver value exceeds node bound")
            for key, item in obj.items():
                if not isinstance(key, str):
                    raise Denied("Driver value must have string keys")
                if "\x00" in key:
                    raise Denied("Driver value must not contain NUL")
                count += 1
                if count > max_nodes:
                    raise Denied("Driver value exceeds node bound")
                stack.append((item, depth + 1))
        elif isinstance(obj, (list, tuple)):
            if depth > VALUE_MAX_DEPTH:
                raise Denied("Driver value exceeds depth bound")
            if count + len(obj) > max_nodes:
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


def invoke(driver: Driver, request: dict, *, cancel=lambda: False,
           cwd: Path | None = None, env: dict[str, str] | None = None,
           before_invoke=None) -> dict:
    """Run one configured program once and return its external-untrusted object.

    ``request`` is a plain dict; ``cancel`` is polled by the bounded runner.
    ``before_invoke`` runs once after local validation immediately before
    dispatch. A successful response is any JSON object, returned verbatim. All
    failures raise ``Denied``; a normally exited nonzero program may attach a
    bounded, labelled stderr diagnostic.
    """
    if not isinstance(request, dict):
        raise Denied("Driver request must be a dict")
    _check_shape(request, driver.max_value_nodes)
    response = exchange(run, driver.command, request, source="driver", timeout=driver.timeout_seconds,
                        maximum=driver.max_bytes, diagnostic_bytes=driver.diagnostic_bytes,
                        cancel=cancel, cwd=cwd, env=env, before_invoke=before_invoke)
    _check_shape(response, driver.max_value_nodes)
    return response


def exchange(runner, command, request: dict, *, source: str, timeout, maximum: int,
             diagnostic_bytes: int, cancel, cwd=None, env=None, before_invoke=None) -> dict:
    """One bounded JSON exchange for trusted host programs; callers own schemas.

    Send exactly the checked canonical bytes (already newline terminated).
    A response must be one finite, depth-bounded object with unique members.
    """
    try:
        payload = canonical(request)
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise Denied(f"Configured {source} request is not JSON-serializable") from exc
    if len(payload) > maximum:
        raise Denied(f"Configured {source} request exceeds byte limit")
    if before_invoke is not None and not callable(before_invoke):
        raise Denied("Invalid driver dispatch guard")
    bounds = {"timeout": timeout, "maximum": maximum,
              "input_data": payload, "cancel": cancel}
    if cwd is not None:
        bounds["cwd"] = cwd
    if env is not None:
        bounds["env"] = env
    if before_invoke is not None:
        before_invoke()
    result = runner(list(command), **bounds)
    if result.reason == "timeout":
        raise Denied(f"Configured {source} program timed out")
    if result.reason == "output_limit":
        raise Denied(f"Configured {source} response exceeds byte limit")
    if result.exit_code != 0 or result.reason != "exited":
        diagnostic = adapter_failure_diagnostic(
            result, source=source, maximum_bytes=diagnostic_bytes)
        raise Denied(f"Configured {source} program failed ({result.reason}){diagnostic}")
    try:
        response = loads_finite(result.stdout, object_pairs_hook=unique_object)
        if not isinstance(response, dict):
            raise ValueError("Expected an object")
    except (ValueError, RecursionError) as exc:
        raise Denied(f"Configured {source} program must return a JSON object") from exc
    return response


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
    _check_shape(response, driver.max_value_nodes)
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
