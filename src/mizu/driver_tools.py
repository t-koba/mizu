"""Model-facing action-driver dispatch over the single ``driver_call`` operation.

One static bridge operation serves every callable driver; per-driver model
tools (``mizu_driver_<name>``) share it and differ only by their declared
request schema. The host binds the program, its fixed argv and the trusted
context; the model supplies only the driver name and its typed request.
"""
from __future__ import annotations

import os
from pathlib import Path

from .errors import Denied
from .process import environment


def _inside(path: Path, root: Path) -> bool:
    """Resolve a configured argv path and detect the active model workspace."""
    try:
        path = path.resolve()
        root = root.resolve()
    except (OSError, RuntimeError) as exc:
        raise Denied("Action driver path could not be checked") from exc
    return path == root or root in path.parents


def _check_command_boundary(context, driver) -> dict[str, str]:
    return command_environment(driver, Path(context.run_dir), Path(context.workspace))


def command_environment(driver, cwd: Path, workspace: Path, *excluded: Path) -> dict[str, str]:
    """Keep command resolution/cwd/PATH outside the model-mutable workspace."""
    def unsafe(path):
        return any(_inside(path, root) for root in (workspace, *excluded))

    if unsafe(cwd):
        raise Denied("Action driver cwd must be outside the model workspace")
    for argument in driver.command:
        # Direct argv path operands are fixed by config; reject any that point
        # into the active workspace. The host-run cwd prevents implicit
        # relative imports from starting in model-controlled files.
        candidates = [argument]
        if "=" in argument:
            candidates.append(argument.split("=", 1)[1])
        for candidate in candidates:
            path = Path(candidate)
            if not (path.is_absolute() or "/" in candidate or "\\" in candidate):
                continue
            if not path.is_absolute():
                path = cwd / path
            if unsafe(path):
                raise Denied("Action driver argv must not reference model workspace code")
    env = environment()
    entries = env.get("PATH", os.defpath).split(os.pathsep)
    safe = []
    for entry in entries:
        path = Path(entry) if entry else Path(".")
        if not path.is_absolute():
            path = cwd / path
        if not unsafe(path):
            safe.append(entry)
    env["PATH"] = os.pathsep.join(safe) if safe else os.defpath
    return env


def op_driver_call(context, args: dict) -> dict:
    """Invoke one callable driver once and return its external-untrusted response."""
    from .kernel.drivers import invoke, validate_request, validate_response

    if "driver_tools" not in set(getattr(context.role, "capabilities", ()) or ()):
        raise Denied("Role has no capability: driver_call")
    if not isinstance(args, dict):
        raise Denied("Invalid arguments for driver_call")
    # Generic validation already enforced the driver/request shape; re-check
    # narrowly so direct bridge calls cannot bypass the tool listing.
    driver_name = args.get("driver")
    request = args.get("request")
    if not isinstance(driver_name, str) or not driver_name:
        raise Denied("Unknown driver")
    try:
        driver = context.config.drivers.get(driver_name)
    except AttributeError:
        raise Denied(f"Unknown driver: {driver_name}")
    if driver is None:
        raise Denied(f"Unknown driver: {driver_name}")
    tool = getattr(driver, "tool", None)
    if tool is None:
        raise Denied(f"Driver has no callable tool: {driver_name}")
    if context.role.name not in set(getattr(tool, "roles", ())):
        raise Denied(f"Role has no grant for driver: {driver_name}")
    env = _check_command_boundary(context, driver)
    validate_request(driver, request)
    # Per-driver attempt evidence without raw arguments or trusted paths.
    try:
        context._activity_counts[f"driver:{driver_name}"] = (
            context._activity_counts.get(f"driver:{driver_name}", 0) + 1
        )
    except AttributeError:
        pass
    envelope = {
        "request": request,
        "context": {
            "project_root": str(context.project.root),
            "config_file": str(context.config.file),
            "project": context.project.name,
            "role": context.role.name,
            "run_id": context.run_dir.name,
        },
    }
    response = invoke(driver, envelope, cancel=context.tools_cancelled,
                      cwd=context.run_dir, env=env)
    validate_response(driver, response)
    return response
