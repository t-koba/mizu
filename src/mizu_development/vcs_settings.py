"""Development VCS settings and shared bounds for adapter and polling policy."""
from mizu.config import TOML_INTEGER_MAX, boolean, keys, number, string, strings
from mizu.errors import ConfigError, Denied
from mizu.fs import MAX_FRAME
from mizu.kernel.queues import allows
from mizu.process import ADAPTER_DIAGNOSTIC_BYTES_DEFAULT, ADAPTER_DIAGNOSTIC_BYTES_MAX
from mizu_development.vcs import check_branch
from . import lineage
from .vcs_poll_policy import (DEFAULT_VCS_POLL_INTERVAL_SECONDS, POLL_CALL_TIMEOUT_CAP,
                              POLL_FETCH_TIMEOUT_CAP, wait_action)

#: Whole-artifact character budget; paged mode uses its own byte budget.
DEFAULT_ARTIFACT_FULL_READ_CHARS = 524288
#: Protocol-safe intrinsic ceiling for one artifact page (MAX_FRAME // 8).
#: Worst-case JSON escaping expands one UTF-8 byte to six characters, plus the
#: VCS record wrapper and the Bridge success envelope; valid pages therefore
#: always fit the Bridge frame even though tool_results bypasses generic paging
#: for artifact byte pages. Mechanism, never operator policy.
MAX_ARTIFACT_PAGE_BYTES = MAX_FRAME // 8
#: Fixed bound for explicitly added CI wake branches beyond `ci_branch`.
MAX_CI_WAKE_EXTRA_BRANCHES = 64
# CI observation retention defaults; the total per-map envelope stays fixed.
DEFAULT_CI_CACHE_MAX_BRANCHES = 128
DEFAULT_CI_CACHE_MAX_CHECKS_PER_BRANCH = 16
MAX_CI_CACHE_ROWS = 2048


def artifact_page_bytes(settings: dict) -> int:
    """Configured page budget, defaulting below the adapter JSON envelope cap
    and the protocol-safe intrinsic page ceiling."""
    default = min(MAX_ARTIFACT_PAGE_BYTES, max(1, settings.get("max_bytes", 524288) // 8))
    return settings.get("artifact_page_bytes", default)


def _branch(value, field):
    try:
        check_branch(value)
    except Denied as exc:
        raise ConfigError(f"vcs.{field} requires valid branch names") from exc
    if any(c.isspace() for c in value):
        raise ConfigError(f"vcs.{field} does not allow whitespace in branch names")


def wake_branches(settings: dict) -> tuple[str, ...]:
    """Validate the entire selection before deduplicating or using it."""
    primary = settings.get("ci_branch", "")
    extras = settings.get("ci_wake_extra_branches", ())
    if not isinstance(extras, (list, tuple)) or len(extras) > MAX_CI_WAKE_EXTRA_BRANCHES:
        raise ConfigError(f"vcs.ci_wake_extra_branches must contain at most {MAX_CI_WAKE_EXTRA_BRANCHES} branch names")
    selected = set()
    if primary != "":
        _branch(primary, "ci_branch")
        selected.add(primary)
    for branch in extras:
        _branch(branch, "ci_wake_extra_branches")
        selected.add(branch)
    return tuple(sorted(selected))


def cache_limits(settings: dict) -> tuple[int, int]:
    """Selected wake branches must fit in the bounded observation cache."""
    from .vcs_responses import MAX_CHECKS
    branches = number(settings.get("ci_cache_max_branches", DEFAULT_CI_CACHE_MAX_BRANCHES),
                      "vcs.ci_cache_max_branches", 1, MAX_CI_CACHE_ROWS)
    checks = number(settings.get("ci_cache_max_checks_per_branch", DEFAULT_CI_CACHE_MAX_CHECKS_PER_BRANCH),
                    "vcs.ci_cache_max_checks_per_branch", 1, MAX_CHECKS)
    capacity = max(branches, len(wake_branches(settings)))
    if capacity * checks > MAX_CI_CACHE_ROWS:
        raise ConfigError(f"vcs CI cache effective branches times checks per branch must not exceed {MAX_CI_CACHE_ROWS}")
    return capacity, checks


def for_tool(context) -> dict:
    """Bind the adapter and project target once for the request and its result."""
    return {**context.config.vcs, "lineage_target": lineage.project_target(context.project.settings)}


def parse(raw_vcs: dict, queues: dict, roles: dict, drivers: dict) -> dict:
    """Parse the VCS section and cross-check the queues it names."""
    from . import author_notices
    defaults = {
        "command": [], "timeout_seconds": 20,
        "artifact_full_read_chars": DEFAULT_ARTIFACT_FULL_READ_CHARS,
        "max_bytes": 524288, "diagnostic_bytes": ADAPTER_DIAGNOSTIC_BYTES_DEFAULT,
        "ci_branch": "", "default_branch": "", "ci_wake_extra_branches": [], "ci_rewake_seconds": 1800,
        "ci_retry_unresolved": False,
        "poll_enabled": False, "poll_proposals_enabled": False, "wait_driver": "",
        "observation_queue": "", "ci_wake_queue": "", "approval_queue": "",
        "change_stream_enabled": False, "ci_wait_descendants": True,
        "poll_interval_seconds": DEFAULT_VCS_POLL_INTERVAL_SECONDS, "poll_max_branches": 4, "poll_max_ci_wait_targets": 16,
        "ci_cache_max_branches": DEFAULT_CI_CACHE_MAX_BRANCHES,
        "ci_cache_max_checks_per_branch": DEFAULT_CI_CACHE_MAX_CHECKS_PER_BRANCH,
        "poll_fetch_timeout_seconds": POLL_FETCH_TIMEOUT_CAP,
        "poll_status_timeout_seconds": POLL_CALL_TIMEOUT_CAP, "retire_grant": False,
        "owned_prefixes": [], "protected_refs": [],
        "close_grant": False, "merge_grant": False,
    }
    keys(raw_vcs, set(defaults) | {"author_queues", "artifact_page_bytes"}, "vcs")
    author_notices.validate(raw_vcs.get("author_queues", {}), queues, roles, drivers)
    vcs = {**defaults, **raw_vcs}
    for key, default in defaults.items():
        if type(default) is bool:
            boolean(vcs[key], f"vcs.{key}")
    strings(vcs["command"], "vcs.command")
    if any(not s or "\n" in s for s in vcs["command"]):
        raise ConfigError("vcs.command must be a nonempty argv array without newlines")
    for k in ("timeout_seconds", "max_bytes"):
        number(vcs[k], f"vcs.{k}", 1, 16777216)
    number(vcs["artifact_full_read_chars"], "vcs.artifact_full_read_chars", 1, TOML_INTEGER_MAX)
    vcs["artifact_page_bytes"] = artifact_page_bytes(vcs)
    number(vcs["artifact_page_bytes"], "vcs.artifact_page_bytes", 1,
           min(MAX_ARTIFACT_PAGE_BYTES, max(1, vcs["max_bytes"] // 8)))
    number(vcs["diagnostic_bytes"], "vcs.diagnostic_bytes", 0, ADAPTER_DIAGNOSTIC_BYTES_MAX)
    if vcs["default_branch"] != "":
        _branch(vcs["default_branch"], "default_branch")
    vcs["ci_wake_extra_branches"] = strings(
        vcs["ci_wake_extra_branches"], "vcs.ci_wake_extra_branches")
    cache_limits(vcs)
    vcs["owned_prefixes"] = strings(vcs["owned_prefixes"], "vcs.owned_prefixes")
    vcs["protected_refs"] = strings(vcs["protected_refs"], "vcs.protected_refs")
    if vcs["owned_prefixes"] or vcs["protected_refs"]:
        from mizu_development.vcs_branches import check_namespace
        try:
            check_namespace(vcs["owned_prefixes"], vcs["protected_refs"])
        except Denied as exc:
            raise ConfigError(f"vcs.owned_prefixes or vcs.protected_refs: {exc}") from exc
    number(vcs["ci_rewake_seconds"], "vcs.ci_rewake_seconds", 60, 86400)
    vcs["wait_driver"] = string(vcs["wait_driver"], "vcs.wait_driver")
    wait_driver = wait_action(vcs, drivers)
    if vcs["wait_driver"] and wait_driver is None:
        raise ConfigError("vcs.wait_driver must name a configured host-only action driver without roles or an observation queue")
    if vcs["poll_enabled"] and vcs["command"] and not wait_driver:
        raise ConfigError("Active VCS polling requires an explicit host-only vcs.wait_driver")
    if vcs["poll_proposals_enabled"] and not (vcs["poll_enabled"] and wait_driver
                                               and vcs["observation_queue"]):
        raise ConfigError("vcs.poll_proposals_enabled requires poll_enabled, vcs.wait_driver and observation_queue")
    active_ci_wake = (vcs["poll_enabled"] and bool(vcs["command"])
                      and bool(vcs["ci_branch"] or vcs["ci_wake_extra_branches"]))
    if active_ci_wake and "ci_wake_queue" not in raw_vcs:
        raise ConfigError(
            "Active cached-CI wake policy requires an explicit vcs.ci_wake_queue; "
            "declare its queue or set vcs.ci_wake_queue = \"\" to disable it")
    for key, writer in (("observation_queue", "host"), ("ci_wake_queue", "host"), ("approval_queue", "operator")):
        vcs[key] = string(vcs[key], f"vcs.{key}")
        if vcs[key] and (vcs[key] not in queues or not allows(queues[vcs[key]].write, writer)):
            raise ConfigError(f"vcs.{key} must name a declared queue that {writer} may write")
        if key == "ci_wake_queue" and vcs[key]:
            queue = queues[vcs[key]]
            if (set(queue.write) != {"host"} or not allows(queue.read, "host")
                    or not queue.wake):
                raise ConfigError("vcs.ci_wake_queue must be host-only writable, host-readable and declare role wake readers")
            from mizu_development.ci_wake import validate_queue_schema as _validate_ci_wake_queue_schema
            _validate_ci_wake_queue_schema(queue)
            if not ({"host", "author"} & set(queue.replace)):
                raise ConfigError("vcs.ci_wake_queue must allow the host to replace its prior event")
            from mizu.prompt_sections import included as _prompt_sections_included
            for principal in queue.wake:
                role_name = principal.removeprefix("role:")
                role = roles.get(role_name)
                if role is None:
                    raise ConfigError("vcs.ci_wake_queue wake readers must name configured roles")
                if not allows(queue.read, principal):
                    raise ConfigError("vcs.ci_wake_queue wake readers must have queue read access")
                if "queues" not in _prompt_sections_included(role):
                    raise ConfigError("vcs.ci_wake_queue wake readers must include queue prompt context")
                if not role.daemon and "queue" not in role.event_wakes:
                    raise ConfigError("non-daemon vcs.ci_wake_queue readers must subscribe to queue events")
    number(vcs["poll_interval_seconds"], "vcs.poll_interval_seconds", 15, 86400)
    number(vcs["poll_max_branches"], "vcs.poll_max_branches", 1, 64)
    number(vcs["poll_max_ci_wait_targets"], "vcs.poll_max_ci_wait_targets", 1, 64)
    number(vcs["poll_fetch_timeout_seconds"], "vcs.poll_fetch_timeout_seconds", 1, 300)
    number(vcs["poll_status_timeout_seconds"], "vcs.poll_status_timeout_seconds", 1, 300)
    if wait_driver is not None and wait_driver.timeout_seconds > vcs["poll_status_timeout_seconds"]:
        raise ConfigError("vcs.wait_driver.timeout_seconds must not exceed poll_status_timeout_seconds")
    ci_wake_queue = vcs["ci_wake_queue"]
    if ci_wake_queue and (vcs["observation_queue"] == ci_wake_queue
                          or any(driver.observation_queue == ci_wake_queue
                                 for driver in drivers.values())):
        raise ConfigError("vcs.ci_wake_queue must be dedicated to cached-CI wake events")
    return vcs
