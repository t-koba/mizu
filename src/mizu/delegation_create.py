"""Production-owned synthetic prelaunch create, mediated by runner_effect.

This is an internal adapter, not a scheduler, tool API, runner, check-job
authority, grant, or model-visible API. It constructs no systemd/helper
service, performs no container start, cleanup, handback, release, or
settlement, and integrates with no Engine or model runner.

The adapter runs only through ``DelegationJobs.runner_effect`` phase
``create``: it supplies the trusted bounded operation internally, persists
``issued`` before any Podman call via that primitive, and never replays an
issued or completed attempt. It accepts no caller callback, no caller argv,
and never executes the fixture's stored ``CreateCommand`` or any other
command-shaped ledger input. A stored decoy ``CreateCommand`` has no
authority; the executed argv is derived solely from the validated minimal
spec plus trusted Config.

Minimal structured Mizu-owned create projection (the only create authority):
``{name, image, marker, uid}``. ``name`` is a bounded safe OCI name,
``image`` is a 64-hex digest (referenced as ``sha256:<digest>`` to avoid tag
ambiguity), ``marker`` must equal the job ``run_id`` (used as the single
recovery label value), and ``uid`` must equal the current host uid and the
persisted intent uid. No interior command, entrypoint, environment, mount,
or other command-shaped input is accepted: the container is created with the
image's own defaults and no trailing command, so there is no command
injection surface.

Namespace pin: the exact local rootless-Podman runtime/store identity is
captured with ``delegation_podman.capture`` and durably persisted into the
Mizu-owned intent via ``DelegationJobs.runner_podman_pin`` before any create
is admitted. ``runner_create`` then consumes that persisted pin (never a
local-only variable or caller value) and revalidates it immediately before
and after the single ``podman create`` call. Any capture/persist mismatch,
missing/invalid pin, or pin change fails closed with no external create; an
interruption after ``issued`` preserves the pin with no replay, leaving the
exact namespace pin for recovery. A crash before the durable pin write leaves
an unpinned intent that is unable to create.

Bounds: the single create call uses the existing configured
``sandbox.cleanup_timeout_seconds`` wall and ``limits.output_bytes`` cap;
no new literal, timeout, or output default is introduced. Resource sizing
(``--memory/--memory-swap/--cpus/--pids-limit``) and ``--network`` come from
``[sandbox]`` operator policy. Fixed safety floors (``--read-only``,
``--cap-drop=ALL``, ``--security-opt=no-new-privileges``,
``--log-driver=none``, rootless user mapping with ``--userns=keep-id`` for
Podman, ``--pull=never``, ``--remote=false``) repeat the existing sandbox
mechanism floor, not policy defaults. No ``CreateCommand``/arbitrary argv is
ever executed.

Separate adapter, shared behavior: the prelaunch ``create`` lifecycle needs a
different argv shape than the synchronous ``run`` lifecycle (single recovery
label instead of project/role/run labels, no workspace or operator mounts,
no entrypoint or interior command, no tmpfs/env/init/ulimit, prelaunch image
defaults that are never started). Reusing ``Sandbox._fixed_floor`` directly
would change synchronous ``run`` argv order and leak delegation labels into
the shared execution path, so the adapter keeps its own argv builder. The
builder shares the exact configured policy values (memory/cpus/pids/network,
timeout/maximum) and the exact fixed-floor semantics (read-only,
cap-drop, no-new-privs, log-driver, user/userns) with no hard-coded defaults;
only mechanism literals that are intrinsic to the OCI CLI are spelled here.
The configured policy is evaluated exactly once per entry point.
"""
from __future__ import annotations

import os
import re

from . import process
from .errors import Denied
from .fs import DIGEST, canonical, loads_finite
from .sandbox import _resource_floor, _rootless_user_args, runtime_base, runtime_env

#: Single recovery label owned by Mizu, not by the fixture.
CREATE_LABEL = "io.mizu.recovery.run"

_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*\Z")
_RUN_ID = re.compile(r"[0-9a-f]{32}\Z")
_SPEC_FIELDS = {"name", "image", "marker", "uid"}


def _spec(value):
    """Strictly validate the minimal Mizu-owned create projection."""
    if type(value) is not dict or set(value) != _SPEC_FIELDS:
        raise Denied("Invalid delegation create projection")
    name, image, marker, uid = (value["name"], value["image"], value["marker"], value["uid"])
    if (not isinstance(name, str) or _NAME.fullmatch(name) is None or len(name) > 128):
        raise Denied("Invalid delegation create name")
    if not isinstance(image, str) or DIGEST.fullmatch(image) is None:
        raise Denied("Invalid delegation create image digest")
    if not isinstance(marker, str) or _RUN_ID.fullmatch(marker) is None:
        raise Denied("Invalid delegation create marker")
    if type(uid) is not int or uid < 0:
        raise Denied("Invalid delegation create uid")
    if hasattr(os, "getuid") and uid != os.getuid():
        raise Denied("Delegation create uid mismatches host namespace")
    return {"name": name, "image": image, "marker": marker, "uid": uid}


def _config_policy(config):
    """Read existing configured time/output/resource policy, no literals."""
    try:
        sandbox, limits = config.sandbox, config.limits
        timeout, maximum = sandbox.cleanup_timeout_seconds, limits.output_bytes
        memory, cpus, pids = sandbox.memory_mb, sandbox.cpus, sandbox.pids
        network = sandbox.network
    except AttributeError as exc:
        raise Denied("Delegation create requires configured sandbox/limits policy") from exc
    if (type(timeout) is not int or timeout <= 0 or type(maximum) is not int or maximum <= 0):
        raise Denied("Delegation create bounds required")
    if (type(memory) is not int or memory <= 0 or type(cpus) is not int or cpus <= 0
            or type(pids) is not int or pids <= 0):
        raise Denied("Delegation create resource policy required")
    if (not isinstance(network, str) or not network
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:=-]*", network) is None):
        raise Denied("Delegation create network policy required")
    return timeout, maximum, memory, cpus, pids, network


def _argv_from_policy(config, validated, policy):
    """Build the Mizu-owned argv from an already-evaluated policy, no re-read."""
    _, _, memory, cpus, pids, network = policy
    try:
        executable = config.sandbox.executable
    except AttributeError as exc:
        raise Denied("Delegation create requires configured runtime") from exc
    base = runtime_base(config)
    argv = [*base, "--remote=false", "create", "--pull=never",
            "--name", validated["name"],
            "--label", f"{CREATE_LABEL}={validated['marker']}",
            "--network=" + network]
    argv.extend(_rootless_user_args(executable))
    argv.extend(_resource_floor(memory, cpus, pids))
    argv.extend(["--log-driver=none", f"sha256:{validated['image']}"])
    return argv


def create_argv(config, spec):
    """Build the single Mizu-owned ``podman create`` argv.

    Derived only from trusted Config policy plus the validated spec. No
    caller argv, no stored ``CreateCommand``, no interior command: the
    image's own defaults supply the (never started) payload. The configured
    policy is evaluated exactly once.
    """
    validated = _spec(loads_finite(canonical(spec)))
    policy = _config_policy(config)
    return _argv_from_policy(config, validated, policy)


def runner_create(store, config, job_id, token, intent, spec, *, authority_digest=None):
    """Execute one Mizu-owned create through ``runner_effect`` phase ``create``.

    Validates the minimal spec and exact current reservation before any Podman
    observation, refusing stale or already-issued create attempts without a
    process call. It requires the spec identity to equal the persisted intent
    container (name/image/marker/uid) and the marker to equal the job run id,
    then captures the trusted Podman identity and durably persists
    that exact pin before any create is admitted. Consumes the persisted pin
    (never a caller value or local-only variable), revalidating it immediately
    before and after the single bounded create. The stored
    ``container.config`` (including any ``CreateCommand``) is never read as
    authority. No callback, argv, or command-shaped input is accepted.
    Returns the exact 64-hex container ID persisted as the completed create
    result. Missing/invalid pin fails closed with no external create; any
    interruption leaves ``issued`` with the pin preserved and no replay, via
    ``runner_effect``.
    """
    validated = _spec(loads_finite(canonical(spec)))
    intent = loads_finite(canonical(intent))
    # Do not run even the bounded, read-only Podman info query for a stale or
    # already-issued attempt. The durable mutations below re-check these
    # facts under the store lock; this read is an early fence, not authority.
    current = store.reservation()
    if (not isinstance(current, dict) or current.get("id") != job_id
            or current.get("token") != token or current.get("intent") != intent):
        raise Denied("Stale or ambiguous delegation create intent")
    try:
        create_attempt = intent["attempts"]["create"]
    except (TypeError, KeyError) as exc:
        raise Denied("Invalid delegation create intent") from exc
    if (not isinstance(create_attempt, dict)
            or create_attempt.get("state") != "not-issued"):
        raise Denied("Fenced, stale or ambiguous delegation create; do not replay")
    try:
        container = intent["container"]
        run_id = intent["run_id"]
    except (TypeError, KeyError) as exc:
        raise Denied("Invalid delegation create intent") from exc
    if (not isinstance(container, dict)
            or container.get("name") != validated["name"]
            or container.get("image") != validated["image"]
            or container.get("marker") != validated["marker"]
            or container.get("uid") != validated["uid"]
            or validated["marker"] != run_id):
        raise Denied("Delegation create projection differs from persisted intent")
    # Single configured policy evaluation, fail closed before any external call.
    policy = _config_policy(config)
    timeout, maximum = policy[0], policy[1]
    from . import delegation_podman
    # Capture before any ledger mutation for create; failure leaves no pin and
    # no issued marker (fail closed, no external create).
    pin = delegation_podman.capture(config)
    # Durably persist the exact pin before any create is admitted. A
    # conflicting persisted pin denies here with no issued marker and no
    # external create.
    persisted = store.runner_podman_pin(job_id, token, pin, authority_digest=authority_digest)
    persisted_pin = persisted.get("podman_pin")
    if persisted_pin is None or canonical(persisted_pin) != canonical(pin):
        raise Denied("Delegation Podman pin was not durably persisted")
    # The persisted intent must still match the validated spec; runner_effect
    # will also enforce exact persisted-intent equality before issuing.
    try:
        persisted_container = persisted["container"]
        persisted_run_id = persisted["run_id"]
    except (TypeError, KeyError) as exc:
        raise Denied("Invalid delegation create intent") from exc
    if (not isinstance(persisted_container, dict)
            or persisted_container.get("name") != validated["name"]
            or persisted_container.get("image") != validated["image"]
            or persisted_container.get("marker") != validated["marker"]
            or persisted_container.get("uid") != validated["uid"]
            or validated["marker"] != persisted_run_id):
        raise Denied("Delegation create projection differs from persisted intent")
    argv = _argv_from_policy(config, validated, policy)
    env = runtime_env(config)

    def operation():
        # Consume the persisted pin: revalidate immediately before and after.
        delegation_podman.revalidate(config, persisted_pin)
        try:
            result = process.run(argv, timeout=timeout, maximum=maximum, env=env)
        finally:
            # A failed, timed-out or malformed create can still have changed the
            # pinned store; revalidate on every return path, not only success.
            delegation_podman.revalidate(config, persisted_pin)
        if (result.reason != "exited" or type(result.exit_code) is not int or result.exit_code != 0
                or result.survivors or result.stderr
                or len(result.stdout.encode("utf-8")) > maximum):
            raise Denied("Incomplete delegation create")
        candidate = result.stdout.strip()
        if DIGEST.fullmatch(candidate) is None:
            raise Denied("Invalid delegation create result")
        return candidate

    return store.runner_effect(job_id, token, persisted, "create", operation,
                               authority_digest=authority_digest)
