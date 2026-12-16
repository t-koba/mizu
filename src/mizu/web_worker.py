"""Keep DNS, HTTP parsing and search plugins behind a killable time boundary."""
from __future__ import annotations

import dataclasses
import json
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

from .config import MAX_INCLUDE_BYTES, Sandbox as SandboxSettings
from .errors import ConfigError, Denied
from .fs import canonical
from .process import Result, environment, run
from .sandbox import Sandbox, remove_container, runtime_env
from .web import (PROBE_RESPONSE_HEADERS_MAX, PROBE_RESPONSE_NAME_MAX,
                  PROBE_RESPONSE_VALUE_MAX, Web)

# TOML strings with literal tabs/newlines can double when canonicalized; reserve
# two config budgets plus one budget for the schema-bounded escaped probe frame.
MAX_WEB_WORKER_INPUT_BYTES = 3 * MAX_INCLUDE_BYTES


def _output_limit(operation: str, max_bytes: int) -> int:
    """Finite combined stdout/stderr ceiling, including serialized receipts."""
    floor = 2 * 1024 * 1024
    if operation not in ("fetch", "probe"):
        # Search and feed observations use a finite aggregate cap, not a body envelope.
        return floor
    metadata_reserve = 64 * 1024
    if operation == "probe":
        metadata_reserve += 6 * PROBE_RESPONSE_HEADERS_MAX * (
            PROBE_RESPONSE_NAME_MAX + PROBE_RESPONSE_VALUE_MAX)
    # Six bytes per raw body byte covers JSON control escaping and UTF-8
    # replacement decoding. Generated receipt metadata has fixed bounds.
    return max(floor, 6 * max_bytes + metadata_reserve)


def sandbox_decoder(sandbox, project, run_dir, role, *, cancel=lambda: False, owner_marker=None):
    """Bind a decoder to the workspace-free OCI path and the existing web bounds."""
    def decode(command, raw, settings):
        limits = SimpleNamespace(command_seconds=settings["timeout_seconds"], output_bytes=settings["max_bytes"])
        executor = Sandbox(SimpleNamespace(sandbox=sandbox, limits=limits), project, role, run_dir, cancel=cancel)
        record = executor.execute(None, tuple(command), writable=False, input_data=raw, owner_marker=owner_marker)
        return Result(**{field.name: record[field.name] for field in dataclasses.fields(Result)})

    return decode


def bounded(config, run_dir, operation, value, cancel, role: str = "", *, project=None):
    root = Path(__file__).resolve().parents[1]
    request = {"settings": config.web, "cache": str(config.data / "web-cache"),
               "receipts": str(run_dir / "sources"), "operation": operation, "value": value,
               "role": role, "run": run_dir.name}
    marker = None
    if operation != "probe" and config.web.get("decoders"):
        marker = run_dir / "commands" / ("mizu-web-" + uuid.uuid4().hex)
        # Workspace grants are not part of the web worker's trusted input.
        request["sandbox"] = dataclasses.asdict(dataclasses.replace(
            config.sandbox, mounts=(), env={}, entrypoint_args=(), entrypoint="", network="none"))
        request["project"] = str(project if project is not None else run_dir.parent.parent)
        request["owner_marker"] = str(marker)
    # Search may fetch multiple feeds, but remains bounded by the parent run deadline.
    input_data = canonical(request)
    if len(input_data) > MAX_WEB_WORKER_INPUT_BYTES:
        raise Denied("Web worker request exceeds input byte limit")
    timeout = config.web["timeout_seconds"] * (len(config.web["feeds"]) + 1) if operation == "search" else config.web["timeout_seconds"] + 2
    try:
        result = run([sys.executable, "-m", "mizu.web_worker"], timeout=min(timeout, config.limits.run_seconds),
                     maximum=_output_limit(operation, config.web["max_bytes"]),
                     cancel=cancel, input_data=input_data,
                     env=environment(extra={"PYTHONPATH": str(root)}))
    finally:
        # The outer process runner kills/reaps the worker and its launcher
        # first. Only a launch not cleaned by Sandbox.execute leaves a marker.
        if marker is not None and marker.exists():
            message = "Web decoder container cleanup failed; operator recovery is required"
            try:
                error = remove_container(config, marker.name, runtime_env(config))
                if not error:
                    marker.unlink()
            except (ConfigError, Denied, OSError) as exc:
                raise Denied(message) from exc
            if error:
                raise Denied(message)
    if result.exit_code != 0 or result.reason != "exited":
        raise Denied(f"Web operation failed ({result.reason}): {result.stderr[-2000:]}")
    return json.loads(result.stdout)


def main():
    try:
        input_data = sys.stdin.buffer.read(MAX_WEB_WORKER_INPUT_BYTES + 1)
        if len(input_data) > MAX_WEB_WORKER_INPUT_BYTES:
            raise Denied("Web worker input exceeds byte limit")
        data = json.loads(input_data)
        receipts, role = Path(data["receipts"]), data.get("role", "")
        decoder = None
        if "sandbox" in data:
            decoder = sandbox_decoder(SandboxSettings(**data["sandbox"]), Path(data["project"]),
                                      receipts.parent, role, owner_marker=Path(data["owner_marker"]))
        web = Web(data["settings"], Path(data["cache"]), receipts, role, decoder=decoder,
                  run=data.get("run", ""))
        if data["operation"] == "fetch":
            result = web.fetch(data["value"])
        elif data["operation"] == "probe":
            result = web.probe(data["value"])
        elif data["operation"] == "feed_updates":
            result = web.feed_entries(data["value"])
        elif data["operation"] == "search":
            result = web.search(data["value"])
        else:
            raise Denied("Unknown web operation")
        sys.stdout.buffer.write(canonical(result))
        return 0
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
