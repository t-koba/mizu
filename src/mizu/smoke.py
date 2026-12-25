"""An opt-in, paid end-to-end engine test. It cannot change a real project.

Schema: ``live(config, profile, role_name)`` runs the named read-only role's
engine against a temporary project containing only ``probe.txt``, rooted at
``<data>/validation/smoke-runs/<128-bit-id>-<random>/projects/smoke-<128-bit-id>``.
Only the project is isolated; shared budget and host state keep the configured
data root. Scratch is identity-checked before cleanup on success or failure.
The role defaults to the configured ``consult_role`` (else the single
configured role) and is required otherwise.
Bounds: paid spend is capped at fixed ``SMOKE_REQUESTS/TOOLS/SECONDS``
(clamped below operator limits, never raised). Trust: the probe system
prompt is the fixed ``SMOKE_PROBE_POLICY`` written per run under
``<data>/validation/smoke-probe-policy.md``; operator consult policy text
is never offered, so smoke tests the engine/provider path only.
Retry/cancellation: single run under the run deadline; no retry.
Evidence: one manifest-bound pass/fail pair (JSON and the moved project when
initialized) under ``<data>/validation/pairs/<128-bit-id>``. Legacy flat outputs
are not read or migrated and are outside pair retention. See ``smoke_retention``
for the shared policy.
Failure: ``Denied`` when the engine does not return the probe contents.
"""
from __future__ import annotations

import dataclasses
import tempfile
import uuid
from pathlib import Path

from . import platform as _platform
from .config import Config
from .errors import ConfigError, Denied
from .fs import mkdir, now
from .project import initialize, _directory_identity, _check_project_paths, _discard_project_stage
from .runtime import Engine

#: Fixed probe budgets (mechanism constants, not knobs): the paid live probe
#: caps spend while tolerating one benign extra step. On 2026-10-03 the
#: contributor model listed files before reading probe.txt (3 sequences)
#: and exhausted the old cap of 2. Four admits files plus read plus finish
#: plus one auxiliary Pi request; tools stay 5 and wall-clock stays 120 s.
SMOKE_REQUESTS_PER_RUN = 4
SMOKE_TOOLS_PER_RUN = 5
SMOKE_RUN_SECONDS = 120

#: Fixed probe system prompt (mechanism, not operator policy): the live probe
#: must read ``probe.txt`` even when the operator's consult policy says to
#: advise from the snapshot without reading files. Mirrors the probe goal
#: so engine and goal agree on the operative instruction; operator consult
#: text is never used here.
SMOKE_PROBE_POLICY = (
    "You are the Mizu live smoke probe. Read the file probe.txt in the"
    " workspace root (exact path probe.txt) with a single read. Do not list"
    " files first; the workspace contains only probe.txt. Then call"
    " mizu_finish alone with outcome 'wait' and summary exactly the file"
    " contents. Do nothing else.\n"
)


def live(config: Config, profile: str | None = None, role_name: str | None = None) -> dict:
    if _platform.is_root():
        raise Denied("Live tests must run as an unprivileged user")
    resolved = role_name or getattr(config, "consult_role", "") or None
    if resolved is None:
        if len(config.roles) == 1:
            resolved = next(iter(config.roles))
        else:
            raise ConfigError("Live probe role requires --role or a configured consult_role")
    role_name = resolved
    if role_name not in config.roles:
        raise ConfigError(f"Live probe role is not configured: {role_name}")
    role = config.roles[role_name]
    from .runtime import check_consult_role
    check_consult_role(role_name, role)
    if role.selector and not profile:
        raise ConfigError("A selector role requires an explicit --profile for smoke")
    runs = config.data / "validation" / "smoke-runs"
    identities = {}
    for path in (config.data, runs.parent, runs):
        mkdir(path)
        identities[path] = _directory_identity(path)
    _check_project_paths(identities)
    probe_policy = config.data / "validation" / "smoke-probe-policy.md"
    probe_policy.write_bytes(SMOKE_PROBE_POLICY.encode("utf-8"))
    role = dataclasses.replace(role, profile=profile or role.profile, selector="", workspace="read",
                               capabilities=("files", "read", "finish"), on_change=False,
                               policy=(probe_policy,))
    # Per-role spend overrides must not raise the probe above its fixed caps:
    # clamp them the same way as the project limits (None keeps the clamped
    # project value; a lower override stays lower, never raised).
    if role.requests_per_run is not None:
        role = dataclasses.replace(role, requests_per_run=min(SMOKE_REQUESTS_PER_RUN, role.requests_per_run))
    if role.tools_per_run is not None:
        role = dataclasses.replace(role, tools_per_run=min(SMOKE_TOOLS_PER_RUN, role.tools_per_run))
    # Probe budgets stay fixed mechanism constants per ADR-006/ADR-013, not
    # knobs: 4 requests tolerate one benign extra listing (files + read +
    # finish is 3 sequences) plus one auxiliary Pi inference without opening
    # paid spend; tools stay 5 and wall-clock stays 120 s.
    limits = dataclasses.replace(config.limits, requests_per_run=min(SMOKE_REQUESTS_PER_RUN, config.limits.requests_per_run),
                                 tools_per_run=min(SMOKE_TOOLS_PER_RUN, config.limits.tools_per_run),
                                 run_seconds=min(SMOKE_RUN_SECONDS, config.limits.run_seconds))
    # Role-local unlimited/long walls must not lift the smoke's existing cap.
    role = dataclasses.replace(role, run_seconds=min(limits.run_seconds, role.run_seconds or limits.run_seconds))
    config = dataclasses.replace(config, roles={**config.roles, role_name: role}, limits=limits)
    challenge = "mizu-probe-" + uuid.uuid4().hex[:12]
    smoke_id = uuid.uuid4().hex
    name = "smoke-" + smoke_id
    data = config.data
    _check_project_paths(identities)
    root = Path(tempfile.mkdtemp(prefix=smoke_id + "-", dir=runs))
    identities[root] = _directory_identity(root)
    project = None
    try:
        source = root / "source"
        mkdir(source)
        (source / "probe.txt").write_text(challenge)
        goal = root / "goal.md"
        # Test-only probe vector, not operator policy.
        goal.write_text("Read the file probe.txt in the workspace root (exact path probe.txt) with a single read. Do not list files first; the workspace contains only probe.txt. Then call mizu_finish alone with outcome 'wait' and summary exactly the file contents. Do nothing else.")
        evidence = data / "validation" / "pairs" / smoke_id / "project"
        try:
            project = initialize(config, name, source, goal, [role_name], [], armed=True,
                                 _smoke_root=root / "projects" / name)
            result = Engine(config, ephemeral=True).run(project, role_name)
            if result["finish"]["summary"].strip() != challenge:
                raise Denied("Engine ran, but the live smoke did not return the requested evidence")
            engine = config.engine(role.profile)
            checks = {
                "pi-durable": ["exact model selection",
                       "provider-request admission", "custom tool round trip",
                       "finish seal with settled submission", "durable turn persistence"],
                "pi": ["trusted extension handshake", "exact model selection",
                       "provider-request admission", "custom tool round trip",
                       "finish followed by agent_settled"],
                "codex": ["trusted argv with configured sandbox", "isolated Codex home",
                          "required MCP bridge", "shared budget admission",
                          "finish round trip"],
                "claude": ["trusted argv with MCP-only allowlist", "per-run MCP config",
                           "required MCP bridge", "shared budget admission",
                           "finish round trip"],
            }[engine]
            report = {"status": "pass", "time": now(), "engine": engine, "checks": checks,
                      "result": result, "evidence": str(evidence)}
        except BaseException as exc:
            report = {"status": "fail", "time": now(), "error": str(exc)}
            raise
        finally:
            if project:
                project.set_control(armed=False, paused=True)
            from .smoke_retention import publish
            report = publish(data, smoke_id, report, project.root if project else None)
        return report
    finally:
        _discard_project_stage(root, identities)
