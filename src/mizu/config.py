"""Strict TOML configuration. Mechanisms interpret grants, not role prose."""
from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import os
import re
import sys
import tomllib
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Mapping
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from mizu_development.completion import (CompletionEvidence, CompletionPolicy, CompletionRule,
                                         MAX_EVIDENCE_BYTES, RULE_FIELDS, rule_error, valid_policy_id)
from . import reaction_rules
from .errors import ConfigError, Denied
from .strings import CONTROL
from .fs import ID, MAX_FRAME, READ_PAGE_CHARS, canonical, lock_policy
from .platform import LOCK_RETRY_INTERVAL_MS, LOCK_TIMEOUT, PIPE_POLL_INTERVAL_MS, pipe_poll_policy
from .process import ADAPTER_DIAGNOSTIC_BYTES_DEFAULT, ADAPTER_DIAGNOSTIC_BYTES_MAX
from .vcs_poll_policy import DEFAULT_VCS_POLL_INTERVAL_SECONDS
CAPABILITIES = frozenset({"diff", "files", "read", "exec", "experiment", "verify", "check_job", "fetch", "probe",
                          "driver_tools",
                          "search", "feed_updates", "consult", "delegate", "delegate_join",
                          "report", "finish", "review_verdict", "sync", "vcs_read", "vcs_publish",
                          "vcs_retire", "vcs_dispose", "vcs_request", "research_read", "research", "input_history",
                          "materialize", "command_evidence_read", "experiment_evidence_read",
                          "work_items_read", "work_items_create", "work_items_transition", "work_items_reopen", "work_order", "result_read",
                          "queues"})
ENGINES = ("pi", "pi-durable", "codex", "claude")
#: Binary MiB unit for configured limits converted to byte counts.
MEBIBYTE_BYTES = 1024 * 1024
#: Default web-response cache TTL; explicit ``[web].cache_seconds`` wins.
DEFAULT_WEB_CACHE_SECONDS = 1800
#: Whole-artifact character budget; paged mode uses its own byte budget.
DEFAULT_ARTIFACT_FULL_READ_CHARS = 524288
#: Protocol-safe intrinsic ceiling for one artifact page (MAX_FRAME // 8).
#: Worst-case JSON escaping expands one UTF-8 byte to six characters, plus the
#: VCS record wrapper and the Bridge success envelope; valid pages therefore
#: always fit the Bridge frame even though tool_results bypasses generic paging
#: for artifact byte pages. Mechanism, never operator policy.
MAX_ARTIFACT_PAGE_BYTES = MAX_FRAME // 8
#: Recovery-probe identity hashing uses this maximum executable size by default.
#: The operator may adjust the host I/O budget; values use the TOML integer range.
DEFAULT_PROBE_EXECUTABLE_BYTES = 256 * 1024 * 1024
#: Absolute maximum accepted for an operator-selected project goal. Snapshot
#: histories may outlive the current, smaller project_goal_bytes setting.
MAX_PROJECT_GOAL_BYTES = 1073741824
#: Shared absolute ceiling for configured check-input traversal bounds (1 TiB).
MAX_CHECK_INPUT_BOUND = 1 << 40
#: finish.state permits 32,000 Unicode characters, at most four UTF-8 bytes each.
#: This protocol-derived ceiling is independent of the configured preview budget.
MAX_PRIOR_ROLE_REPORT_PREVIEW_BYTES = 32000 * 4


#: Aggregate entry ceiling for per-project run-reference scans.
MAX_STORAGE_RUN_ENTRIES = 100_000


#: TOML signed-64-bit integer representation ceiling, not a resource budget.
TOML_INTEGER_MAX = (1 << 63) - 1
#: Fixed excerpt ceiling keeps editor search rows within the shared read-page envelope.
MAX_EDITOR_SEARCH_MATCH_CHARS = READ_PAGE_CHARS
#: subprocess selector waits use signed 32-bit milliseconds; retain the largest
#: whole-second value that fits, regardless of the host parsing this config.
MAX_SYSTEMD_VERIFY_TIMEOUT_SECONDS = 2_147_483
# Whole-second deployment policy for the check-runner fallback timer. Faster
# values remain available; one day caps the configured fallback cadence.
MIN_CHECK_RECOVERY_INTERVAL_SECONDS = 1
MAX_CHECK_RECOVERY_INTERVAL_SECONDS = 86400
#: Report/diagnostic counts flow through Python collection indexes. Usage scans
#: reserve one index for the extra candidate that detects a truncated window.
MAX_USAGE_POLICY_COUNT = min(TOML_INTEGER_MAX, sys.maxsize)
MAX_USAGE_RUNS_SCANNED = MAX_USAGE_POLICY_COUNT - 1
#: Absolute recovery metadata ceiling; the active per-project work budget is
#: configurable below this value. A synthetic 4,096-entry scan remained below
#: 3.5 MiB of Python allocations on the measured host.
#: Run-local contended-admission observations are an operator-selected
#: evidence sample. The row ceiling is an upper bound; runtime also trims the
#: sample to the started.json retained-read cap (64 KiB or lower `file_bytes`),
#: counting every dropped row in `omitted` instead of growing the record.
DEFAULT_QUEUE_OBSERVATIONS = 8
MAX_QUEUE_OBSERVATIONS = 100

#: Shared smoke-retention scan budgets. A bounded synthetic scan measured
#: ~0.6 ms per project root and per metadata record, and ~4.8 KiB retained
#: per record in the parsed-record cache, so the project/record
#: dimensions are host/history policy. The defaults preserve the former
#: module literals; ranges use the TOML signed-64-bit format bound.
DEFAULT_SMOKE_RETENTION_PROJECTS = 5000
DEFAULT_SMOKE_RETENTION_PAIRS = 5000
DEFAULT_SMOKE_RETENTION_REFS = 20000
DEFAULT_SMOKE_RETENTION_ENTRIES = 100000
DEFAULT_SMOKE_RETENTION_METADATA_BYTES = 64 * 1024 * 1024
#: Aggregate report payload per shared sweep; the former implicit bound was
#: the default pair count times the 16 MiB per-report safety cap. A measured
#: sweep read 16 MiB reports at about 11.5 s/GiB, so this default preserves
#: the existing ~15-minute worst case while letting the operator lower it.
DEFAULT_SMOKE_RETENTION_REPORT_BYTES = 5000 * 16 * 1024 * 1024

MAX_RESOURCES = 64
#: Fixed bound for explicitly added CI wake branches beyond `ci_branch`.
MAX_CI_WAKE_EXTRA_BRANCHES = 64
# CI observation retention defaults; the total per-map envelope stays fixed.
DEFAULT_CI_CACHE_MAX_BRANCHES = 128
DEFAULT_CI_CACHE_MAX_CHECKS_PER_BRANCH = 16
MAX_CI_CACHE_ROWS = 2048
#: Protocol wait bound mirrored in protocol.finish.wait_seconds; keep both at 86400.
MAX_WAIT_SECONDS = 86400
MAX_NO_PROGRESS_BACKOFF_SECONDS = MAX_WAIT_SECONDS
#: Safety ceiling for configured doctor probe wall bounds; a probe that does
#: not answer within this bound is reported as bounded, never as a missing
#: capability.
DOCTOR_TIMEOUT_MAX_SECONDS = 86400
#: Free-text state changes are supported as an explicit progress signal but
#: do not qualify by default because paraphrasing alone is not substantive work.
DEFAULT_PROGRESS_SIGNALS = ("tool", "code", "message", "input")
#: Snapshot/cursor outcome values that may count as progress for daemon
#: readiness; configuration may narrow the set per project or role.
DEFAULT_PROGRESS_OUTCOMES = ("continue", "bounded", "wait")
#: Default role vocabulary; deployments may use any bounded ID.
FINISH_OUTCOMES = ("continue", "wait", "blocked", "done")
#: Wire outcome written by the harness along with a bound reason.
BOUND_OUTCOME = "bounded"
DEFAULT_OUTCOME_EFFECTS = {
    "progress": DEFAULT_PROGRESS_OUTCOMES,
    "no_progress": ("continue", "bounded", "wait", "blocked"),
    "continuation": ("continue", "bounded"),
    "idle": ("wait", "continue"),
    "waiting": ("wait",),
    "terminal": ("done",),
}


@dataclasses.dataclass(frozen=True)
class OutcomeEffects:
    """Positive outcome names for each effect, resolved from configuration."""

    progress: tuple[str, ...] = DEFAULT_PROGRESS_OUTCOMES
    no_progress: tuple[str, ...] = DEFAULT_OUTCOME_EFFECTS["no_progress"]
    continuation: tuple[str, ...] = DEFAULT_OUTCOME_EFFECTS["continuation"]
    idle: tuple[str, ...] = DEFAULT_OUTCOME_EFFECTS["idle"]
    waiting: tuple[str, ...] = DEFAULT_OUTCOME_EFFECTS["waiting"]
    terminal: tuple[str, ...] = DEFAULT_OUTCOME_EFFECTS["terminal"]

    def pin(self, outcome: str) -> dict:
        """Bind the resolved effects to the actual seal, including a host bound."""
        return {"outcome": outcome, **{key: outcome in getattr(self, key) for key in FINISH_EFFECT_NAMES}}


NONTERMINAL_EFFECTS = ("progress", "no_progress", "continuation", "idle", "waiting")
FINISH_EFFECT_NAMES = (*NONTERMINAL_EFFECTS, "terminal")


def recorded_finish_effects(record: dict) -> dict:
    """A missing pin is not evidence of a nonterminal finish."""
    outcome, value = record.get("outcome"), record.get("finish_effects")
    if (not is_outcome_name(outcome) or not isinstance(value, dict)
            or len(value) != len(FINISH_EFFECT_NAMES) + 1 or value.get("outcome") != outcome
            or any(type(value.get(key)) is not bool for key in FINISH_EFFECT_NAMES)
            or (value["terminal"] and any(value[key] for key in NONTERMINAL_EFFECTS))):
        raise Denied("Invalid or missing pinned finish effects; rewrite externally")
    return value


#: Shared-fragment `include` bounds (fixed mechanism, not knobs per ADR-006).
MAX_INCLUDE_DEPTH = 8
MAX_INCLUDE_FILES = 32
MAX_INCLUDE_BYTES = 1048576
MAX_INCLUDE_ENTRIES = 32
#: Composed role-policy bounds (fixed mechanism, not knobs): at most 16
#: Markdown parts, each at most 64 KiB, 256 KiB total composed text.
MAX_ROLE_POLICY_PARTS = 16
MAX_ROLE_POLICY_BYTES = 65536
MAX_ROLE_POLICY_TOTAL = 262144
#: Bounded event-only recovery poll cadence (Task Scheduler minimum/bounds):
#: an unscheduled watched role rechecks pending event inputs this often when
#: edge triggers are coalesced or lost. Fixed default; per-role override only.
EVENT_POLL_SECONDS_DEFAULT = 60
EVENT_POLL_SECONDS_MIN = 60
EVENT_POLL_SECONDS_MAX = 31 * 86400


def wait_writer_roles(config: Config, names=None) -> frozenset[str]:
    """Writers with independent dispatch routes for wait-liveness authority.

    Delegated-only writers run under their holder, not as external releasers.
    An empty event subscription alone does not exclude scheduled writers.
    ``names`` scopes authority to the roles assigned to one project; a role
    configured but never assigned there cannot release its waits.
    """
    return frozenset(name for name, role in _independent_wait_roles(config, names)
                     if role.workspace == "write")


def wait_ci_request_roles(config: Config, names) -> frozenset[str]:
    """Independently dispatched project roles with the real CI request grant."""
    driver = config.drivers.get("ci_dispatch")
    if (driver is None or driver.observation_queue is None or driver.roles):
        return frozenset()
    return frozenset(name for name, role in _independent_wait_roles(config, names)
                     if "vcs_request" in role.capabilities)


def _independent_wait_roles(config: Config, names):
    items = (config.roles.items() if names is None
             else ((name, config.roles[name]) for name in names if name in config.roles))
    return ((name, role) for name, role in items
            if role.event_wakes or role.daemon or role.interval_seconds or role.calendar)


def artifact_page_bytes(settings: dict) -> int:
    """Configured page budget, defaulting below the adapter JSON envelope cap
    and the protocol-safe intrinsic page ceiling."""
    default = min(524288, max(1, settings.get("max_bytes", 524288) // 8))
    default = min(MAX_ARTIFACT_PAGE_BYTES, default)
    return settings.get("artifact_page_bytes", default)


def _tz_database_missing() -> bool:
    try:
        ZoneInfo("UTC")
    except ZoneInfoNotFoundError:
        return True
    return False


def resolve_timezone(name: str):
    """Return tzinfo for a configured zone name.

    UTC is unambiguous without a database (zero offset, no DST), so it stays
    valid where the platform ships none (Windows without tzdata). Any other
    name requires the database; a missing database is reported as such
    instead of blaming the key, and unknown keys are still refused.
    """
    if name == "local":
        from datetime import datetime
        return datetime.now().astimezone().tzinfo
    from datetime import timezone as _utc
    try:
        return ZoneInfo(name)
    except ZoneInfoNotFoundError as exc:
        if _tz_database_missing():
            if name == "UTC":
                return _utc.utc
            raise ConfigError("No timezone database on this platform; only UTC is "
                              "available (install tzdata for other zones)") from exc
        raise ConfigError(f"Unknown timezone: {name}") from exc


def keys(data: dict, allowed: set[str] | frozenset[str], where: str) -> None:
    if not isinstance(data, dict):
        raise ConfigError(f"{where} must be a table")
    unknown = set(data) - allowed
    if unknown:
        raise ConfigError(f"Unknown keys in {where}: {', '.join(sorted(unknown))}")


def number(value: Any, name: str, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ConfigError(f"{name} must be an integer in [{low}, {high}]")
    return value


def _prompt_statement(value: Any, name: str, minimum: int) -> str:
    if (not isinstance(value, str) or not minimum <= len(value) <= 1024
            or CONTROL.search(value)):
        raise ConfigError(f"{name} must be a string of {minimum}–1024 characters without controls")
    return value


def string(value: Any, name: str) -> str:
    if not isinstance(value, str) or "\x00" in value:
        raise ConfigError(f"{name} must be a string without NUL")
    return value


def strings(value: Any, name: str) -> tuple[str, ...]:
    if not isinstance(value, list) or any(not isinstance(x, str) or "\x00" in x for x in value):
        raise ConfigError(f"{name} must be an array of strings")
    return tuple(value)


def _vcs_prefix(value, name):
    """Validate one owned-branch namespace prefix (literal, no wildcards)."""
    if (not isinstance(value, str) or not value or len(value) > 256
            or value.startswith("/") or any(c.isspace() or c in "\x00\\:" for c in value)):
        raise ConfigError(f"{name} must hold nonempty prefixes without whitespace (at most 256 chars)")
    parts = value.split("/")
    if any(part in (".", "..") for part in parts):
        raise ConfigError(f"{name} must not hold dot or dot-dot components")
    if any(part == "" for part in parts[:-1]):
        raise ConfigError(f"{name} must not hold empty components except one trailing slash")


def _lineage_target(value, name):
    """Validate the optional expected promotion-target descriptor."""
    from .lineage import check_target
    if not isinstance(value, dict):
        raise ConfigError(f"{name} must be a table")
    allowed = {"repository", "remote", "target_ref", "version"}
    unknown = set(value) - allowed
    if unknown:
        raise ConfigError(f"Unknown keys in {name}: {', '.join(sorted(unknown))}")
    missing = allowed - set(value)
    if missing:
        raise ConfigError(f"Missing keys in {name}: {', '.join(sorted(missing))}")
    if check_target(value) is None:
        raise ConfigError(f"{name} must hold a 64-hex repository, a safe remote name, a valid full refs/heads/<branch> ref and a version in [1, 1073741824]; no implicit origin/main")
    return {"repository": value["repository"], "remote": value["remote"], "target_ref": value["target_ref"], "version": value["version"]}


def boolean(value: Any, name: str) -> bool:
    if type(value) is not bool:
        raise ConfigError(f"{name} must be boolean")
    return value


def expand(value: str) -> str:
    env = dict(os.environ)
    def replace(match: re.Match) -> str:
        name = match.group(1)
        if name not in env or not env[name]:
            raise ConfigError(f"Required environment variable is unset: {name}")
        return env[name]
    return re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", replace, value)


def path_value(value: str, base: Path) -> Path:
    path = Path(os.path.expanduser(expand(value)))
    return (base / path).resolve() if not path.is_absolute() else path.resolve()


def _read_toml_bounded(path: Path, budget: list[int]) -> dict:
    """Read one TOML file against the shared include byte budget."""
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise ConfigError(f"Cannot load configuration: {exc}") from exc
    budget[0] += len(raw)
    if budget[0] > MAX_INCLUDE_BYTES:
        raise ConfigError(f"Included configuration exceeds {MAX_INCLUDE_BYTES} bytes")
    try:
        data = tomllib.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise ConfigError(f"Cannot load configuration: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError("Configuration root must be a table")
    return data


def _include_target(includer: Path, entry: str) -> Path:
    """Resolve one include entry relative to its includer without symlink escape."""
    if not isinstance(entry, str) or not entry or len(entry) > 4096:
        raise ConfigError("include entries must be nonempty paths of at most 4096 chars")
    if "\x00" in entry or "\n" in entry:
        raise ConfigError("include entries must not contain NUL or newlines")
    if entry.startswith("~") or "${" in entry:
        raise ConfigError("include entries are literal relative paths without ~ or ${VAR}")
    candidate = Path(entry)
    if candidate.anchor or PureWindowsPath(entry).anchor:
        raise ConfigError("include entries must be relative to the including file")
    if not entry.endswith(".toml"):
        raise ConfigError("include entries must reference .toml files")
    joined = includer.parent / candidate
    # Refuse symlink escapes: no symlink in the written path at or below
    # the includer directory, nor in the final target. Ancestors above the
    # includer directory (e.g. platform temp symlinks) are out of scope;
    # non-existent prefixes cannot be symlinks and are skipped.
    try:
        stack = list(includer.parent.parts)
        for part in candidate.parts:
            if part in ("", "."):
                continue
            if part == "..":
                if len(stack) > 1:
                    stack.pop()
                continue
            stack.append(part)
            if Path(*stack).is_symlink():
                raise ConfigError(f"include target escapes via symlink: {entry}")
        if joined.is_symlink():
            raise ConfigError(f"include target escapes via symlink: {entry}")
        if not joined.is_file():
            raise ConfigError(f"Included file not found: {entry}")
    except OSError as exc:
        raise ConfigError(f"Cannot load configuration: {exc}") from exc
    return joined.resolve()


def _merge_into(base: dict, fragment: dict, origin: Path, origins: dict[str, Path]) -> None:
    """Deep-merge fragment into base; duplicate leaf paths name both files."""
    def walk(dst: dict, src: dict, prefix: str) -> None:
        for key, value in src.items():
            dotted = f"{prefix}.{key}" if prefix else str(key)
            if key in dst:
                current = dst[key]
                if isinstance(current, dict) and isinstance(value, dict):
                    walk(current, value, dotted)
                else:
                    first = origins.get(dotted, origin)
                    raise ConfigError(
                        f"Duplicate configuration key '{dotted}' defined in "
                        f"{first} and {origin}")
            else:
                dst[key] = value
                if not isinstance(value, dict):
                    origins[dotted] = origin
                else:
                    def mark(node: dict, path: str) -> None:
                        for sub, val in node.items():
                            sub_path = f"{path}.{sub}" if path else str(sub)
                            if isinstance(val, dict):
                                mark(val, sub_path)
                            elif sub_path not in origins:
                                origins[sub_path] = origin
                    mark(value, dotted)
    walk(base, fragment, "")


#: Root keys accepted at the document level.
ROOT_KEYS = frozenset({
    "data_dir", "engines", "timezone", "limits", "sandbox", "profiles", "roles",
    "services", "editor", "reaction_rules",
    "consult_role", "delegate_role", "web", "vcs", "materialize", "tool_effects", "work_tools", "exclude",
    "selectors", "include",
    "record_kinds", "usage", "scheduler_evidence",
    "dispatch_evidence", "ci_requests", "publication_evidence", "publication",
    "project_import", "doctor", "completion_evidence", "queues", "queue_consumers", "drivers", "smoke_ownership", "persistent"})


def _load_merged(top: Path) -> tuple[dict, tuple[Path, ...]]:
    """Load the top file plus its transitive `include` graph.

    Returns the merged dict and the sorted, resolved set of files actually read
    (the root plus every transitive include visited within the fixed bounds).
    """
    budget = [0]
    merged: dict = {}
    origins: dict[str, Path] = {}
    visited: set[Path] = set()

    def visit(path: Path, depth: int, chain: tuple[Path, ...]) -> None:
        resolved = path.resolve()
        if resolved in chain:
            raise ConfigError(f"Include cycle detected: {' -> '.join(str(p) for p in (*chain, resolved))}")
        if resolved in visited:
            return
        if len(visited) >= MAX_INCLUDE_FILES:
            raise ConfigError(f"Too many included files (max {MAX_INCLUDE_FILES})")
        if depth > MAX_INCLUDE_DEPTH:
            raise ConfigError(f"Include depth exceeds {MAX_INCLUDE_DEPTH}")
        visited.add(resolved)
        data = _read_toml_bounded(resolved, budget)
        raw_include = data.pop("include", [])
        if not isinstance(raw_include, list) or any(not isinstance(x, str) for x in raw_include):
            raise ConfigError("include must be an array of strings")
        if len(raw_include) > MAX_INCLUDE_ENTRIES:
            raise ConfigError(f"Too many include entries (max {MAX_INCLUDE_ENTRIES})")
        for entry in raw_include:
            # Literal entries only: no ${VAR} or ~ expansion (expand() unchanged).
            target = _include_target(resolved, entry)
            visit(target, depth + 1, (*chain, resolved))
        # Unknown root keys still fail here per fragment so the error names
        # the fragment, then the final merged load re-checks the whole.
        allowed = ROOT_KEYS
        unknown = set(data) - allowed
        if unknown:
            raise ConfigError(f"Unknown keys in {resolved}: {', '.join(sorted(unknown))}")
        _merge_into(merged, data, resolved, origins)

    # Depth-first so shared fragments merge before the files that include
    # them; the top file merges last and any duplicate leaf names its pair.
    # Implemented by visiting includes first (above) then merging self.
    visit(top, 0, ())
    return merged, tuple(sorted(visited))


def trusted_command(data: dict, key: str, default: str) -> tuple[str, ...]:
    """Operator-owned argv array (never a shell string)."""
    command = strings(data.get(key, [default]), key)
    if not command or any(not s or "\n" in s for s in command):
        raise ConfigError(f"{key} must be a nonempty argv array")
    return command


def is_outcome_name(value) -> bool:
    """Whether a finish outcome name is a bounded deployment vocabulary word."""
    return isinstance(value, str) and ID.fullmatch(value) is not None


def outcome_effects_table(value, name: str) -> dict[str, tuple[str, ...]]:
    """Validate a configured table of positive outcome effects at load."""
    if not isinstance(value, dict):
        raise ConfigError(f"{name} must be a table of outcome lists")
    result = {}
    for effect, raw in value.items():
        if effect not in DEFAULT_OUTCOME_EFFECTS:
            raise ConfigError(f"{name} names an unsupported effect")
        if effect == "progress":
            raise ConfigError(f"{name}.progress is configured through progress_outcomes")
        result[effect] = _outcome_names(raw, f"{name}.{effect}")
    return result


def _outcome_names(value, name: str, *, required=False) -> tuple[str, ...]:
    names = _outcome_list(strings(value, name))
    if names is None or (required and not names):
        raise ConfigError(f"{name} must contain unique bounded outcome names" +
                          (" and cannot be empty" if required else ""))
    return names


@dataclasses.dataclass(frozen=True)
class Limits:
    #: Operator-selected selector timer ceiling; TOML integer range, not a timestamp.
    selection_max_interval_seconds: int = 31536000
    #: Seconds per blocking local/kernel lock acquire; 0 probes immediately.
    #: Host/load policy, shared by all projects in one execution (0–86400).
    lock_timeout_seconds: int = LOCK_TIMEOUT
    #: Milliseconds between kernel probes, clipped to the acquisition deadline.
    lock_retry_interval_ms: int = LOCK_RETRY_INTERVAL_MS
    #: POSIX pipe idle-wait policy; readiness remains immediate (1–500 ms).
    pipe_poll_interval_ms: int = PIPE_POLL_INTERVAL_MS
    #: Maximum local executable size hashed to bind a recovery-probe target identity.
    #: Host I/O policy; the 256 MiB default preserves the previous refusal bound.
    probe_executable_bytes: int = DEFAULT_PROBE_EXECUTABLE_BYTES
    lock_diagnostics: bool = False
    daily_requests: int = 0
    shared_daily_requests: int = 0
    budget_day_file_bytes: int = 4 * 1024 * 1024
    requests_per_run: int = 24
    tools_per_run: int = 64
    #: Total wrap-up allowance granted when a per-run spend bound is hit
    #: (extra model requests / wrap-up tool calls to seal a clean `bounded`
    #: end). Project defaults; a role may override per role.
    wrap_up_requests: int = 3
    wrap_up_tools: int = 5
    # Aggregate share of the run wrap-up allowance usable by delegated
    # children; the root retains at least one request and one wrap-up tool.
    delegate_wrap_up_requests: int = 2
    delegate_wrap_up_tools: int = 4
    run_seconds: int = 1200
    model_request_seconds: int = 1200
    command_seconds: int = 300
    idle_seconds: int = 15
    cooldown_seconds: int = 5
    progress_signals: tuple[str, ...] = DEFAULT_PROGRESS_SIGNALS
    progress_outcomes: tuple[str, ...] = DEFAULT_PROGRESS_OUTCOMES
    #: Per-effect positive outcome lists; unset keeps the built-in effects.
    outcome_effects: dict[str, tuple[str, ...]] | None = None
    no_progress_continuations: int = 0
    no_progress_recovery_after: int = 2
    no_progress_backoff_seconds: int = 0
    default_wait_seconds: int = 1800
    maximum_wait_seconds: int = 86400
    #: Consecutive failures before the configured failure reaction (0 disables).
    max_failures: int = 3
    #: Scope of the automatic failure-reaction pause: none, role or project.
    failure_pause_scope: str = "none"
    #: Bounded wall-clock seconds for a recorded failure-reaction pause (1-86400).
    failure_pause_seconds: int = 300
    #: Spacing before a self-observed failing role is admitted for a retry
    #: while its pause record stays until its end condition (0 disables).
    failure_pause_retry_seconds: int = 0
    #: Optional observer role whose success fact can end a role-scoped pause early.
    failure_pause_end_role: str = ""
    parallel_checks: int = 2
    check_pending: int = 32
    #: Retained records including subscriptions; only safe acknowledged jobs evict.
    #: UTF-8 bytes per prior-role continuation summary/state preview; 0 disables text.
    prior_role_report_preview_bytes: int = 4000
    #: Contended-admission observations retained in started.json, additionally
    #: trimmed to its retained-read cap (64 KiB or lower `file_bytes`); discarded
    #: observations increment `omitted` without changing scheduling.
    queue_observations: int = DEFAULT_QUEUE_OBSERVATIONS
    #: Active execution slots, independent of pending FIFO capacity.
    parallel_runs: int = 4
    #: Pending FIFO tickets; fixed default independent of active slots.
    admission_queue_capacity: int = 16
    parallel_consults: int = 2
    #: Operator-selected one-shot execution admission wait; 0 waits until
    #: dispatch or cancellation. Non-waiting callers still fail fast.
    admission_wait_seconds: int = 0
    #: Separate timed provider-selection recovery window; 0 disables it.
    busy_retry_seconds: int = 300
    #: Explicit drain yields persistent, non-ephemeral units at safe request boundaries.
    drain_yield: bool = True
    #: Completed Claude query/Codex turn units between safe-yield opportunities;
    #: 0 keeps cooperative preemption unavailable. Units remain adapter-specific.
    safe_point_yield_quantum: int = 0
    #: Bounded continuations after a normal engine return without a seal; full
    #: work grant only until the first tool call, then finish-only.
    missing_finish_followups: int = 1
    #: Whether exhausting those turns increments the consecutive-failure counter.
    missing_finish_counts_as_failure: bool = True
    output_bytes: int = 262144
    #: Operator-selected maximum UTF-8 bytes in a project goal file.
    project_goal_bytes: int = 65536
    file_bytes: int = 8388608
    snapshot_bytes: int = 268435456
    snapshot_files: int = 20000
    history_index: int = 128
    prompt_snapshots: int = 6
    #: Maximum canonical JSON bytes of a new replacement role-owned
    #: current research state record (1 KiB-64 KiB; default 4 KiB).
    #: Existing records remain readable up to the supported 65,536-byte
    #: ceiling, even when this write bound is lowered.
    role_state_bytes: int = 4096
    #: Maximum bytes of a role's own research state injected into its
    #: prompt (1-64 KiB; default 4 KiB). Records over the bound inject
    #: status/generation/sizes only, never partial content.
    role_state_prompt_bytes: int = 4096
    #: Canonical-JSON bytes of one model-facing tool response; larger results page.
    tool_response_bytes: int = 32768
    free_disk_mb: int = 1024
    #: Operator-selected retention window (days) for budget day-files.
    #: 0 disables time-based reaping;
    #: this clock never expires runs, snapshots or permanent audit records.
    retention_days: int = 31
    #: Completed, unreferenced run components; 0 retains indefinitely (0–3650).
    run_retention_days: int = 31
    #: Physical-run retention scan budget, independent of usage reports (1–100000).
    run_retention_scan_runs: int = 5000
    #: Host SharedRecords entries read for snapshot references; reaching the
    #: budget makes the audit incomplete and refuses snapshot reclamation.
    host_record_reference_scan_entries: int = 5000
    #: Unreferenced snapshot/history retention; 0 disables automatic GC (0–3650).
    snapshot_retention_days: int = 31
    #: Opt-out cadence (seconds) for automatic application of the configured
    #: run/snapshot retention at safe execution boundaries; 0 disables both automatic
    #: passes while manual ``mizu prune`` and ``mizu storage`` stay available (0–2678400; default 86400).
    automatic_prune_interval_seconds: int = 86400
    #: Opt-out cadence (seconds) for automatic application of the shared
    #: smoke retention at safe execution boundaries; 0 disables automatic
    #: sweeps while manual ``mizu smoke-retention`` stays available
    #: (0–2678400; default 86400). Per-project state must not drive
    #: this global sweep; cadence lives under ``data_dir``.
    automatic_smoke_retention_interval_seconds: int = 86400
    #: Shared smoke-retention scan budgets. The scan traverses the
    #: machine-wide data dir, so its project, pair, reference, entry,
    #: metadata-byte and report-byte ceilings are host/history policy, not
    #: format limits.
    #: Defaults preserve the former literals; 1 is the smallest budget.
    smoke_retention_projects: int = DEFAULT_SMOKE_RETENTION_PROJECTS
    smoke_retention_pairs: int = DEFAULT_SMOKE_RETENTION_PAIRS
    smoke_retention_refs: int = DEFAULT_SMOKE_RETENTION_REFS
    smoke_retention_entries: int = DEFAULT_SMOKE_RETENTION_ENTRIES
    smoke_retention_metadata_bytes: int = DEFAULT_SMOKE_RETENTION_METADATA_BYTES
    smoke_retention_report_bytes: int = DEFAULT_SMOKE_RETENTION_REPORT_BYTES
    #: Operator-selected retention (days) for per-run diagnostics and dispatch
    #: measurements (``*-events.jsonl``, ``diagnostics.txt``, and
    #: ``dispatch-attempts.json``). Files older than
    #: ``event_log_compress_days`` gzip to ``.gz``; raw and compressed logs
    #: older than ``event_log_retention_days`` are dropped. 0 disables that
    #: stage. Lifecycle records use run_retention_days, not these clocks.
    event_log_compress_days: int = 7
    event_log_retention_days: int = 31
    #: Operator-selected aggregate retention (bytes) for one run's engine
    #: event stream (``*-events.jsonl``). Bytes past this budget are dropped
    #: from the retained file with an explicit ``*-events-truncated.json``
    #: marker; parsing and the run continue, so diagnostic volume can never
    #: discard already-sealed publishable work. The per-record transport
    #: bound stays fixed mechanism, never policy.
    event_stream_bytes: int = 4 * 1024 * 1024
    #: Oldest due undelivered messages stated per readable queue (0-64;
    #: default 3). The count of due messages is always stated.
    queue_opening_messages: int = 3
    #: Aggregate JSON bytes of unique referenced message bodies added to one
    #: unit opening (0-16 MiB; default 64 KiB). 0 disables that context;
    #: omitted bodies remain available by exact id.
    queue_opening_ref_bytes: int = 65536
    #: Maximum open work-item rows offered in each full or delta prompt.
    work_items_prompt: int = 20
    #: Bulky unchanged row details in resumed persistent-session deltas.
    session_delta_details: str = "elide"
    #: Operator-selected batch of CI wait events per dispatch (1-100;
    #: default 10). The 100-row delivery ceiling stays mechanism.
    wait_events_limit: int = 10
    #: Operator-selected persistent-session rotation bounds. A resumed
    #: persistent session restarts with a fresh session key once cumulative
    #: usage or wall-clock conversation lifetime reaches a bound, carrying the
    #: published snapshot and composed policy forward. 0 disables that bound;
    #: unset preserves the previous never-rotate behaviour.
    session_max_tokens: int = 0
    session_max_cost_usd: float = 0
    session_max_age_seconds: int = 0


# Meta-bounds on policy values so a config cannot request unbounded
# memory/files/prompts. Every numeric Limits field has an explicit range
# here except session_max_cost_usd, which uses the finite-cost validator.
# daily_requests 0 disables (fail-closed); max_failures 0 disables the
# configured failure reaction only (budgets/deadlines still bound spend).
_LIMIT_RANGES = {"selection_max_interval_seconds": (1, TOML_INTEGER_MAX),
                 "lock_timeout_seconds": (0, MAX_WAIT_SECONDS),
                 "lock_retry_interval_ms": (1, MAX_WAIT_SECONDS * 1000),
                 "pipe_poll_interval_ms": (1, 500),
                 "probe_executable_bytes": (1, TOML_INTEGER_MAX),
                 "parallel_checks": (1, 64), "check_pending": (1, 1024),
                 "prior_role_report_preview_bytes": (0, MAX_PRIOR_ROLE_REPORT_PREVIEW_BYTES),
                 "queue_observations": (0, MAX_QUEUE_OBSERVATIONS),
                 "history_index": (8, 1000000), "prompt_snapshots": (1, 64),
                 "delegate_wrap_up_requests": (0, 2),
                 "delegate_wrap_up_tools": (0, 4),
                 "run_retention_scan_runs": (1, MAX_STORAGE_RUN_ENTRIES),
                 "host_record_reference_scan_entries": (1, TOML_INTEGER_MAX),
                 "retention_days": (0, 3650), "run_retention_days": (0, 3650), "snapshot_retention_days": (0, 3650), "automatic_prune_interval_seconds": (0, 2678400), "automatic_smoke_retention_interval_seconds": (0, 2678400),
                 "smoke_retention_projects": (1, TOML_INTEGER_MAX),
                 "smoke_retention_pairs": (1, TOML_INTEGER_MAX),
                 "smoke_retention_refs": (1, TOML_INTEGER_MAX),
                 "smoke_retention_entries": (1, TOML_INTEGER_MAX),
                 "smoke_retention_metadata_bytes": (1, TOML_INTEGER_MAX),
                 "smoke_retention_report_bytes": (1, TOML_INTEGER_MAX),
                 "queue_opening_messages": (0, 64),
                 "queue_opening_ref_bytes": (0, 16777216),
                 "work_items_prompt": (1, 100),
                 "wait_events_limit": (1, 100),
                 "event_log_compress_days": (0, 3650), "event_log_retention_days": (0, 3650),
                 "event_stream_bytes": (1048576, 268435456),
                 "role_state_bytes": (1024, 65536),
                 "role_state_prompt_bytes": (1, 65536),
                 "tool_response_bytes": (4096, 1048576),
                 "session_max_tokens": (0, 1073741824), "session_max_age_seconds": (0, 31536000),
                 "default_wait_seconds": (1, MAX_WAIT_SECONDS),
                 "maximum_wait_seconds": (1, MAX_WAIT_SECONDS),
                 "daily_requests": (0, 100000), "shared_daily_requests": (0, 100000), "max_failures": (0, 1073741824),
                 "failure_pause_seconds": (1, 86400),
                 "failure_pause_retry_seconds": (0, 86400),
                 "budget_day_file_bytes": (1, MAX_USAGE_POLICY_COUNT),
                 "busy_retry_seconds": (0, 86400),
                 "admission_wait_seconds": (0, 86400),
                 "no_progress_continuations": (0, 100),
                 "no_progress_recovery_after": (1, 100),
                 "no_progress_backoff_seconds": (0, MAX_NO_PROGRESS_BACKOFF_SECONDS),
                 "missing_finish_followups": (0, 3),
                 "safe_point_yield_quantum": (0, 1000),
                 "free_disk_mb": (0, 1073741824),
                 "requests_per_run": (1, 1073741824),
                 "tools_per_run": (1, 1073741824),
                 "wrap_up_requests": (1, 1073741824),
                 "wrap_up_tools": (1, 1073741824),
                 "run_seconds": (1, 1073741824),
                 "model_request_seconds": (1, 1073741824),
                 "command_seconds": (1, 1073741824),
                 "idle_seconds": (1, 1073741824),
                 "cooldown_seconds": (1, 1073741824),
                 "parallel_runs": (1, 1073741824),
                 "admission_queue_capacity": (1, 1073741824),
                 "parallel_consults": (1, 1073741824),
                 "output_bytes": (1, 1073741824),
                 "project_goal_bytes": (1, MAX_PROJECT_GOAL_BYTES),
                 "file_bytes": (1, 1073741824),
                 "snapshot_bytes": (1, 1073741824),
                 "snapshot_files": (1, 1073741824)}


def failure_reaction(config) -> dict:
    """Resolve the operator-declared automatic failure reaction.

    ``[limits] max_failures`` supplies ``after``; the pause scope, wall-clock
    bound, optional observer role and self-admission spacing come from the
    sibling failure-pause settings. Trust: configuration validated at load.
    Failure: never raises; missing or malformed values fail closed to no
    reaction.
    """
    inert = {"scope": "none", "after": 0, "seconds": 0, "end_role": "",
             "retry_seconds": 0}
    try:
        limits = getattr(config, "limits")
        scope = getattr(limits, "failure_pause_scope")
        if scope not in ("none", "role", "project"):
            return dict(inert)
        after = getattr(limits, "max_failures")
        low, high = _LIMIT_RANGES["max_failures"]
        if type(after) is not int or not low <= after <= high:
            return dict(inert)
        seconds = getattr(limits, "failure_pause_seconds")
        low, high = _LIMIT_RANGES["failure_pause_seconds"]
        if type(seconds) is not int or not low <= seconds <= high:
            return dict(inert)
        retry = getattr(limits, "failure_pause_retry_seconds")
        low, high = _LIMIT_RANGES["failure_pause_retry_seconds"]
        if type(retry) is not int or not low <= retry <= high:
            return dict(inert)
        end_role = getattr(limits, "failure_pause_end_role")
        if (not isinstance(end_role, str)
                or (end_role and not ID.fullmatch(end_role))):
            return dict(inert)
        return {"scope": scope, "after": after, "seconds": seconds,
                "end_role": end_role, "retry_seconds": retry}
    except Exception:
        return dict(inert)


@dataclasses.dataclass(frozen=True)
class Sandbox:
    executable: str = "podman"
    image: str = ""
    memory_mb: int = 2048
    cpus: int = 2
    pids: int = 256
    check_cache_paths: tuple[str, ...] = ()
    check_reuse: bool = False
    check_input_files: int = 250000
    check_input_bytes: int = 8589934592
    temporary_mb: int = 256
    file_mb: int = 128
    #: Host/runtime-dependent OCI CLI walls. The per-call cleanup timeout
    #: also bounds delegation identity reads; bulk cleanup has its own wall.
    cleanup_timeout_seconds: int = 15
    bulk_cleanup_timeout_seconds: int = 30
    #: Host/runtime-dependent wall for the checkpoint-image preflight inspect.
    checkpoint_inspect_timeout_seconds: int = 15
    selinux_label: bool = True
    #: Container network selected by policy. `none` preserves the previous
    #: behavior. Any other value is passed to the runtime as `--network=<value>`
    #: (e.g. a managed bridge); enabling it accepts exfiltration risk, so it
    #: is an explicit operator choice, never a default. Privilege, read-only
    #: root, user mapping and seccomp floors stay fixed regardless of this knob.
    network: str = "none"
    #: Container entrypoint selected by policy (the image must provide it).
    entrypoint: str = "/bin/sh"
    #: Ordered runner arguments appended after the image and before the
    #: harness-managed `-c` script arguments. Each entry is one argv item
    #: (never shell-split); empty by default so the effective command is
    #: unchanged. Example `["-o", "pipefail"]` with `/bin/bash` keeps the
    #: option out of child shells (unlike exported `SHELLOPTS`).
    entrypoint_args: tuple[str, ...] = ()
    #: Extra read-only host mounts selected by policy. Model code can read but
    #: never write the host through these; system and harness paths are refused.
    mounts: tuple = ()
    #: Extra container environment selected by policy. Runtime vars and secret
    #: names are refused; values are recorded by key only, never by content.
    env: dict = dataclasses.field(default_factory=dict)
    mode: str = "rootless"
    namespace_helper: tuple[str, ...] = ()
    podman_root: str = ""
    podman_runroot: str = ""
    podman_tmpdir: str = ""
    storage_driver: str = ""
    storage_options: tuple[str, ...] = ()
    cgroup_manager: str = ""
    cgroup_parent: str = ""


@dataclasses.dataclass(frozen=True)
class Doctor:
    #: Host-command wall bounds for `mizu doctor` probes. These depend on the
    #: host, not the product; defaults preserve the previous literals.
    runtime_version_seconds: int = 20
    namespace_helper_seconds: int = 10
    image_inspect_seconds: int = 15
    node_capability_seconds: int = 10
    sandbox_smoke_seconds: int = 30


@dataclasses.dataclass(frozen=True)
class ServiceSettings:
    #: Systemd deployment and validation policy; defaults preserve current behavior.
    systemd_restart_delay_seconds: int = 15
    systemd_stop_timeout_seconds: int = 45
    systemd_verify_timeout_seconds: int = 60
    #: Recovery fallback for unfinished sandbox checks; the path unit remains primary.
    check_recovery_interval_seconds: int = 30


#: Wake kinds that may admit a standalone ``mizu run --event`` dispatch of a
#: role; ``roles.<name>.event_wakes`` selects a subset.
EVENT_WAKE_KINDS = ("queue", "wait", "operator", "ready_work",
                    "code", "unit_failure", "held_fact")
#: The failure-fact wake is opt-in: a deployment must name it to receive routed
#: failure events. Held verdict facts are on by default and can be refused per
#: role with ``held_fact_wake = false``.
DEFAULT_EVENT_WAKE_KINDS = tuple(k for k in EVENT_WAKE_KINDS if k != "unit_failure")



@dataclasses.dataclass(frozen=True)
class Role:
    name: str
    profile: str
    policy: tuple
    workspace: str
    capabilities: tuple[str, ...]
    engine_tools: tuple[str, ...] = ()
    on_change: bool = False
    interval_seconds: int = 0
    calendar: tuple[str, ...] = ()
    daemon: bool = False
    selector: str = ""
    attributes: dict = dataclasses.field(default_factory=dict)
    #: Independent exact retained-evidence read sources; grants remain explicit.
    command_evidence_sources: str = "own"
    experiment_evidence_sources: str = "own"
    fetch_receipt_sources: str = "own"
    #: Policy for a bare wait with known role-actionable work.
    ready_work_bare_wait: str = "refuse"
    #: Allowed work-item wait kinds this role may register on
    #: ``work_items_transition`` (subset of the supported wait kinds).
    #: None (absent) allows every supported kind; an explicit list narrows
    #: both the listed tool schema and invocation admission. Unknown or
    #: empty lists fail at load.
    allowed_wait_kinds: tuple[str, ...] | None = None
    #: Whether a red operator-selected ``ci_branch`` wakes this role.
    #: Default true for writable roles (the writer keeps its sticky-red wake),
    #: false otherwise, so event-only/read roles never spend runs on CI they
    #: never subscribed to unless the operator opts them in.
    ci_wake: bool = False
    #: One automatic dispatch per owned terminal result; inert without check_job.
    check_result_wake: bool = True
    #: Whether a recorded review verdict wakes the author of the reviewed
    #: snapshot. This is a wake subscription, never review or publish authority.
    held_fact_wake: bool = True
    #: Direct exec shell state is confined to one role unit; never acceptance.
    persistent_exec: bool = False
    #: Per-role per-run spend overrides. None keeps the project `[limits]`
    #: value as default; a set value must lie in the same range as the
    #: project bound. Storage,
    #: transport, budgets, slots and rotation stay project/host policy.
    requests_per_run: int | None = None
    tools_per_run: int | None = None
    #: Per-role wrap-up allowance overrides. None keeps the project `[limits]`
    #: value as default; a set value must lie in the same range as the
    #: project bound.
    wrap_up_requests: int | None = None
    wrap_up_tools: int | None = None
    #: None inherits the project wall deadline; 0 disables only this wall.
    run_seconds: int | None = None
    #: Per-role no-progress timer-wake override. None inherits the project
    #: `[limits]` value; a set value must lie in 0-86400 like the project
    #: bound. Only this wake timer is per role; allowance, recovery and
    #: progress-record semantics stay project-wide.
    no_progress_backoff_seconds: int | None = None
    #: Per-role writer-daemon cooldown override. None inherits the project
    #: `[limits]` value; a set value must lie in 1-1073741824 like the
    #: project bound. Only the writable daemon cooldown and its deferred
    #: re-evaluation use it; read-only cadence stays on `idle_seconds` and
    #: read-only deferrals stay on the project `cooldown_seconds`.
    cooldown_seconds: int | None = None
    #: Per-role progress-signal override. None inherits the project
    #: `[limits]` value; a set value (including empty, which disables
    #: qualification for that role) must hold unique supported signal
    #: names like the project bound.
    progress_signals: tuple[str, ...] | None = None
    #: Per-role progress-outcome override. None inherits the project
    #: `[limits]` value; a set value (including empty, which disables all
    #: progress self-admission for that role) must hold unique supported
    #: outcome names like the project bound.
    progress_outcomes: tuple[str, ...] | None = None
    #: Per-effect positive outcome list overrides. None inherits the project
    #: `[limits] outcome_effects` values; named effects must be supported and
    #: hold unique outcome names like the project bound.
    outcome_effects: dict[str, tuple[str, ...]] | None = None
    #: Per-role event recovery poll override. None keeps the fixed 60-second
    #: default; a set value must lie in 60-2678400. Used for unscheduled watched
    #: service recovery and only as a degraded fixed-path daemon fallback when
    #: native watching is unavailable or incomplete; healthy native waits stay
    #: tick-free.
    event_poll_seconds: int | None = None
    #: Opt-in periodic event trigger for watched non-daemon roles, including
    #: scheduled roles. None preserves file triggers/recovery defaults; set
    #: values replace immediate file triggers, not ordinary schedules.
    event_batch_seconds: int | None = None
    #: Wake kinds that may admit a standalone ``--event`` dispatch of this
    #: role (subset of EVENT_WAKE_KINDS). Default is every kind except the
    #: opt-in unit_failure; an empty tuple means only schedules, daemons and
    #: continuations start the role.
    event_wakes: tuple[str, ...] = DEFAULT_EVENT_WAKE_KINDS
    #: Generic wake rules over recorded facts (``mizu.wake_rules``), additive
    #: beside the fixed trigger menu: empty changes nothing, and a firing
    #: rule wakes through the same gates as every other wake.
    wake_rules: tuple = ()
    #: Explicit daemon scheduling policy: ``signals`` consults the
    #: role-aware ``should_run`` readiness gate, ``periodic`` runs at the
    #: ordinary cadence while the project is armed and neither paused nor
    #: draining. Load resolves an omitted value from the workspace
    #: (``write`` keeps ``signals``, ``read``/``none`` keep ``periodic``)
    #: so the daemon loop consumes this policy, never ``workspace``.
    daemon_policy: str = "periodic"
    #: Optional ordinary daemon spacing override in seconds (1-1073741824).
    #: None keeps the policy default: ``signals`` uses the effective
    #: ``cooldown_seconds``, ``periodic`` uses ``idle_seconds``. It affects
    #: ordinary daemon spacing only, never deferred re-evaluation or the
    #: ``cooldown_seconds`` retry policy.
    daemon_spacing_seconds: int | None = None
    #: Optional context sections restored/removed against the capability
    #: default (see prompt_sections); validated at load.
    context_include: tuple[str, ...] = ()
    context_exclude: tuple[str, ...] = ()
    compaction_summary_instructions: str | None = None
    finish_outcomes: tuple[str, ...] = FINISH_OUTCOMES
    unit_opening: str = ""


def role_requests_per_run(config: "Config", role: "Role") -> int:
    """Effective per-run provider-request bound for one role.

    Schema: role override when set, else project `[limits] requests_per_run`.
    Trust: configuration. Failure: never raises; malformed overrides read as
    the project value (load already refuses them fail-closed).
    """
    try:
        value = getattr(role, "requests_per_run", None)
    except Exception:
        value = None
    if type(value) is int and value >= 1:
        return value
    return config.limits.requests_per_run


def role_tools_per_run(config: "Config", role: "Role") -> int:
    """Effective per-run tool-call bound for one role (project default)."""
    try:
        value = getattr(role, "tools_per_run", None)
    except Exception:
        value = None
    if type(value) is int and value >= 1:
        return value
    return config.limits.tools_per_run


def role_wrap_up_requests(config: "Config", role: "Role") -> int:
    """Effective wrap-up request allowance for one role (project default)."""
    try:
        value = getattr(role, "wrap_up_requests", None)
    except Exception:
        value = None
    if type(value) is int and value >= 1:
        return value
    return config.limits.wrap_up_requests


def role_wrap_up_tools(config: "Config", role: "Role") -> int:
    """Effective wrap-up tool allowance for one role (project default)."""
    try:
        value = getattr(role, "wrap_up_tools", None)
    except Exception:
        value = None
    if type(value) is int and value >= 1:
        return value
    return config.limits.wrap_up_tools


def role_run_seconds(config: "Config", role: "Role") -> int:
    """Resolve the role's wall policy once when its Context is created."""
    return config.limits.run_seconds if role.run_seconds is None else role.run_seconds


def role_no_progress_backoff_seconds(config: "Config", role: "Role") -> int:
    """Effective no-progress timer for a read-only on-change role.

    Schema: role override when set, otherwise `[limits].no_progress_backoff_seconds`.
    Writer self-continuations use the independent declared daemon-spacing bound.
    Trust: configuration. Failure: never raises; malformed overrides read as
    the project value (load already refuses them fail-closed).
    """
    try:
        value = getattr(role, "no_progress_backoff_seconds", None)
    except Exception:
        value = None
    if type(value) is int and 0 <= value <= 86400:
        return value
    return config.limits.no_progress_backoff_seconds


def role_cooldown_seconds(config: "Config", role: "Role") -> int:
    """Effective writer-daemon cooldown for one role for one dispatch.

    Schema: role override when set, else project `[limits]`
    cooldown_seconds. Trust: configuration. Failure: never raises;
    malformed overrides read as the project value (load already refuses
    them fail-closed).
    """
    try:
        value = getattr(role, "cooldown_seconds", None)
    except Exception:
        value = None
    if type(value) is int and 1 <= value <= 1073741824:
        return value
    return config.limits.cooldown_seconds


#: Explicit daemon scheduling policies for ``roles.<name>.daemon_policy``.
DAEMON_POLICIES = frozenset({"signals", "periodic"})


def role_daemon_spacing_seconds(config: "Config", role: "Role") -> int:
    """Effective ordinary daemon spacing for one role for one dispatch.

    Schema: explicit ``daemon_spacing_seconds`` when set, else the policy
    default (``signals`` uses the effective ``cooldown_seconds``,
    ``periodic`` uses ``idle_seconds``). Trust: configuration. Failure:
    never raises; malformed overrides read as the policy default (load
    already refuses them fail-closed). Deferred re-evaluation keeps its own
    ``next_evaluation_at``/``idle_seconds``/``cooldown_seconds`` policy.
    """
    try:
        policy = getattr(role, "daemon_policy", None)
    except Exception:
        policy = None
    if policy not in DAEMON_POLICIES:
        raise ConfigError("Invalid daemon_policy; reload validated configuration")
    try:
        explicit = getattr(role, "daemon_spacing_seconds", None)
    except Exception:
        explicit = None
    if type(explicit) is int and 1 <= explicit <= 1073741824:
        return explicit
    if policy == "signals":
        return role_cooldown_seconds(config, role)
    return config.limits.idle_seconds


#: Supported progress-signal names shared by project and per-role lists.
ALLOWED_PROGRESS_SIGNALS = frozenset({"tool", "code", "state", "message", "input"})


def role_progress_signals(config, role):
    """Effective progress-signal list for one role for one dispatch.

    Schema: role override when set (including empty, which disables
    qualification for that role), else project `[limits]`
    progress_signals. Trust: configuration. Failure: never raises;
    malformed overrides read as the project value (load already refuses
    them fail-closed).
    """
    try:
        value = getattr(role, "progress_signals", None)
    except Exception:
        value = None
    if value is None:
        try:
            return tuple(config.limits.progress_signals)
        except Exception:
            return DEFAULT_PROGRESS_SIGNALS
    if isinstance(value, (tuple, list)) and all(isinstance(v, str) for v in value):
        if len(value) == len(set(value)) and all(v in ALLOWED_PROGRESS_SIGNALS for v in value):
            return tuple(value)
    try:
        return tuple(config.limits.progress_signals)
    except Exception:
        return DEFAULT_PROGRESS_SIGNALS


def _outcome_list(value) -> tuple[str, ...] | None:
    if (isinstance(value, (tuple, list))
            and all(is_outcome_name(v) for v in value)
            and len(value) == len(set(value))):
        return tuple(value)
    return None


def outcome_effects(config, role=None) -> OutcomeEffects:
    """Resolve defaults, limits and role overrides, in that order."""
    limits = getattr(config, "limits", None)
    values = dict(DEFAULT_OUTCOME_EFFECTS)
    sources = (getattr(limits, "outcome_effects", None),
               getattr(role, "outcome_effects", None))
    for source in sources:
        if source is None:
            continue
        if not isinstance(source, dict):
            values = dict(DEFAULT_OUTCOME_EFFECTS)
            break
        for effect, value in source.items():
            if effect in values:
                valid = _outcome_list(value)
                values[effect] = DEFAULT_OUTCOME_EFFECTS[effect] if valid is None else valid
    progress = getattr(role, "progress_outcomes", None)
    if progress is None:
        progress = getattr(limits, "progress_outcomes", None)
    valid = _outcome_list(progress)
    values["progress"] = DEFAULT_PROGRESS_OUTCOMES if valid is None else valid
    return OutcomeEffects(**values)


def role_progress_outcomes(config, role):
    """Effective positive daemon-progress outcomes for one role's check."""
    return outcome_effects(config, role).progress


def role_event_poll_seconds(role: "Role") -> int:
    """Effective event-recovery poll for service and degraded daemon waits.

    Schema: role override when set, else the fixed 60-second default. The
    bounds are 60-2678400 seconds. It governs unscheduled watched-service
    recovery and bounds fixed-path polling only when a daemon's native watcher
    is unavailable or incomplete; healthy native waits remain tick-free.
    Trust: configuration. Failure: never raises; malformed overrides read as
    the default (load already refuses them fail-closed).
    """
    try:
        value = getattr(role, "event_poll_seconds", None)
    except Exception:
        value = None
    if type(value) is int and EVENT_POLL_SECONDS_MIN <= value <= EVENT_POLL_SECONDS_MAX:
        return value
    return EVENT_POLL_SECONDS_DEFAULT


def role_policy_parts(role: "Role") -> list[str]:
    """Exact independent policy sources, read as UTF-8 in order.

    Schema: tuple of policy paths on the role. Bounds: parts validated at
    config load (each at most 64 KiB, 16 parts, 256 KiB total). Trust:
    operator-owned Markdown under the config directory, never model input.
    Retry/cancellation: n/a (read at dispatch). Failure: ConfigError on
    missing/unreadable/non-UTF-8 content (fail closed, never partial text).
    """
    texts: list[str] = []
    for part in role.policy:
        try:
            raw = part.read_bytes()
        except OSError as exc:
            raise ConfigError(f"Policy file not found: {part}") from exc
        if len(raw) > MAX_ROLE_POLICY_BYTES:
            raise ConfigError(f"Policy file exceeds 64 KiB: {part}")
        try:
            texts.append(raw.decode("utf-8"))
        except UnicodeDecodeError as exc:
            raise ConfigError(f"Policy file is not UTF-8: {part}") from exc
    if not texts:
        raise ConfigError("Role policy requires at least one file")
    total = sum(len(x.encode("utf-8")) for x in texts)
    if total > MAX_ROLE_POLICY_TOTAL:
        raise ConfigError("Composed role policy exceeds 256 KiB")
    return texts


def role_policy_text(role: "Role") -> str:
    """Composed policy; retain the historical newline normalization and bounds."""
    return "\n".join(piece.rstrip("\n") for piece in role_policy_parts(role)) + "\n"


def system_context_text(role: "Role", goal: str) -> str:
    """Stable engine instructions: ordered role policy, then the pinned charter.

    ``goal`` is the exact operator-supplied Context.goal, already pinned by
    the caller; never discover a charter in the managed workspace. Preserve
    its bytes (including whitespace) after the section heading. Policy reads
    retain role_policy_text's bounds and fail-closed behavior.
    """
    return role_policy_text(role) + "\n# Project charter\n\n" + goal


def role_policy_bytes(role: "Role") -> bytes:
    """Composed policy bytes for digests and engine prompts."""
    return role_policy_text(role).encode("utf-8")


@dataclasses.dataclass(frozen=True)
class Usage:
    runs_scanned: int = 5000
    finish_rate_runs_scanned: int = 512
    recent_entries: int = 200
    cache_affinity_runs: int = 200
    cache_affinity_rows: int = 200
    unknown_keys: int = 20


def usage_policy(raw: dict) -> Usage:
    fields = dataclasses.fields(Usage)
    keys(raw, {field.name for field in fields}, "usage")
    return Usage(**{
        field.name: number(
            raw.get(field.name, field.default), f"usage.{field.name}",
            1 if field.name in ("runs_scanned", "finish_rate_runs_scanned", "recent_entries") else 0,
            MAX_USAGE_RUNS_SCANNED if field.name in ("runs_scanned", "finish_rate_runs_scanned")
            else MAX_USAGE_POLICY_COUNT)
        for field in fields
    })


#: Collection indexes and TOML integers, not resource budgets.
MAX_DISPATCH_EVIDENCE_COUNT = min(TOML_INTEGER_MAX, sys.maxsize)
#: safe_read reserves one byte to detect growth beyond the file budget.
MAX_DISPATCH_EVIDENCE_BYTES = min(TOML_INTEGER_MAX, sys.maxsize - 1)
#: Enough to persist an empty schema-2 envelope with a representable drop count.
MIN_DISPATCH_EVIDENCE_BYTES = len(canonical({
    "schema": 2, "dropped_attempts": TOML_INTEGER_MAX, "attempts": []}))


@dataclasses.dataclass(frozen=True)
class DispatchEvidence:
    max_attempts: int = 64
    max_bytes: int = 262144
    max_models: int = 16
    unknown_keys: int = 20


def dispatch_evidence_policy(raw: dict) -> DispatchEvidence:
    fields = dataclasses.fields(DispatchEvidence)
    keys(raw, {field.name for field in fields}, "dispatch_evidence")
    return DispatchEvidence(**{
        field.name: number(
            raw.get(field.name, field.default), f"dispatch_evidence.{field.name}",
            MIN_DISPATCH_EVIDENCE_BYTES if field.name == "max_bytes" else
            1 if field.name == "max_attempts" else 0,
            MAX_DISPATCH_EVIDENCE_BYTES if field.name == "max_bytes" else MAX_DISPATCH_EVIDENCE_COUNT)
        for field in fields
    })


@dataclasses.dataclass(frozen=True)
class CiRequestEvidence:
    name_processing_limit: int = 10000
    record_limit: int = 1000


def ci_request_evidence_policy(raw: dict) -> CiRequestEvidence:
    fields = dataclasses.fields(CiRequestEvidence)
    keys(raw, {field.name for field in fields}, "ci_requests")
    return CiRequestEvidence(**{
        field.name: number(
            raw.get(field.name, field.default), f"ci_requests.{field.name}",
            1, MAX_USAGE_POLICY_COUNT)
        for field in fields
    })


@dataclasses.dataclass(frozen=True)
class PublicationPolicy:
    source_commit_timeout_seconds: int = 5
    reviewer_role: str = ""
    reviewers: tuple[str, ...] = ()
    required_approvals: int = 0


def publication_policy(raw: dict) -> PublicationPolicy:
    keys(raw, {"source_commit_timeout_seconds", "reviewer_role", "reviewers",
               "required_approvals"}, "publication")
    reviewers = strings(raw.get("reviewers", []), "publication.reviewers")
    if any(not name for name in reviewers) or len(set(reviewers)) != len(reviewers):
        raise ConfigError("publication.reviewers must contain nonempty, distinct role names")
    reviewer_role = string(raw.get("reviewer_role", ""), "publication.reviewer_role")
    required = raw.get("required_approvals", 0)
    if type(required) is not int:
        raise ConfigError("publication.required_approvals must be an integer")
    if not reviewers and required != 0:
        raise ConfigError("publication.required_approvals requires publication.reviewers")
    if reviewers and reviewer_role:
        raise ConfigError("publication.reviewers cannot be combined with publication.reviewer_role")
    if reviewers and not 1 <= required <= len(reviewers):
        raise ConfigError("publication.required_approvals must be between 1 and the number of reviewers")
    return PublicationPolicy(source_commit_timeout_seconds=number(
        raw.get("source_commit_timeout_seconds", PublicationPolicy.source_commit_timeout_seconds),
        "publication.source_commit_timeout_seconds", 1, TOML_INTEGER_MAX),
        reviewer_role=reviewer_role, reviewers=reviewers, required_approvals=required)


def _kernel_queues(raw):
    from .kernel import parse_queues
    from mizu_development.work_history import HISTORY_QUEUE, _history_decl
    queues = parse_queues(raw)
    if HISTORY_QUEUE in queues:
        try:
            _history_decl(queues)
        except Denied as exc:
            raise ConfigError(str(exc)) from exc
    return queues


def _kernel_persistent(raw):
    from .kernel import parse_persistent
    return parse_persistent(raw)


def _smoke_ownership(raw):
    from .kernel.drivers import COMMAND_KEYS, parse_command
    if not isinstance(raw, dict):
        raise ConfigError("smoke_ownership must be a table")
    commands = {}
    for name, spec in raw.items():
        where = f"smoke_ownership.{name}"
        if not ID.fullmatch(name):
            raise ConfigError(f"{where} must be a lowercase identifier")
        keys(spec, COMMAND_KEYS, where)
        driver = parse_command(name, spec, where)
        if not Path(driver.command[0]).is_absolute():
            raise ConfigError(f"{where}.command[0] must be an absolute executable path")
        commands[name] = driver
    return commands


def _kernel_drivers(raw, queues, role_names=None):
    from .kernel import parse_drivers
    return parse_drivers(raw, queues, role_names)


def publication_review_requirement(policy: PublicationPolicy) -> tuple[tuple[str, ...], int]:
    if policy.reviewers:
        return policy.reviewers, policy.required_approvals
    if policy.reviewer_role:
        return (policy.reviewer_role,), 1
    return (), 0


@dataclasses.dataclass(frozen=True)
class ProjectImport:
    """Host-cost bounds for the local git-tree import used by ``mizu init``.

    These are operator choices about how long a host may take to inspect, clone
    and configure a source tree, not properties of the tree. The defaults
    preserve the former inline values; the range is 1 through TOML's
    signed-64-bit ceiling.
    """

    status_timeout_seconds: int = 30
    clone_timeout_seconds: int = 300
    local_timeout_seconds: int = 15


def project_import_policy(raw: dict) -> ProjectImport:
    fields = dataclasses.fields(ProjectImport)
    keys(raw, {field.name for field in fields}, "project_import")
    return ProjectImport(**{
        field.name: number(raw.get(field.name, field.default),
                           f"project_import.{field.name}", 1, TOML_INTEGER_MAX)
        for field in fields
    })


@dataclasses.dataclass(frozen=True)
class PublicationEvidence:
    name_processing_limit: int = 10000
    record_limit: int = 1000


def publication_evidence_policy(raw: dict) -> PublicationEvidence:
    fields = dataclasses.fields(PublicationEvidence)
    keys(raw, {field.name for field in fields}, "publication_evidence")
    return PublicationEvidence(**{
        field.name: number(
            raw.get(field.name, field.default), f"publication_evidence.{field.name}",
            1, MAX_USAGE_POLICY_COUNT)
        for field in fields
    })


@dataclasses.dataclass(frozen=True)
class SchedulerEvidence:
    candidate_entries: int = 5000
    files: int = 200
    scan_seconds: int = 2


def scheduler_evidence_policy(raw: dict) -> SchedulerEvidence:
    fields = dataclasses.fields(SchedulerEvidence)
    keys(raw, {field.name for field in fields}, "scheduler_evidence")
    return SchedulerEvidence(**{
        field.name: number(
            raw.get(field.name, field.default), f"scheduler_evidence.{field.name}", 1,
            TOML_INTEGER_MAX if field.name == "scan_seconds" else MAX_USAGE_POLICY_COUNT)
        for field in fields
    })

def doctor_policy(raw: dict) -> Doctor:
    fields = dataclasses.fields(Doctor)
    keys(raw, {field.name for field in fields}, "doctor")
    return Doctor(**{
        field.name: number(raw.get(field.name, field.default),
                            f"doctor.{field.name}", 1, DOCTOR_TIMEOUT_MAX_SECONDS)
        for field in fields
    })


def service_settings(raw: dict) -> ServiceSettings:
    fields = dataclasses.fields(ServiceSettings)
    keys(raw, {field.name for field in fields}, "services")
    return ServiceSettings(**{
        field.name: number(
            raw.get(field.name, field.default), f"services.{field.name}",
            MIN_CHECK_RECOVERY_INTERVAL_SECONDS
            if field.name == "check_recovery_interval_seconds" else 1,
            (MAX_CHECK_RECOVERY_INTERVAL_SECONDS
             if field.name == "check_recovery_interval_seconds" else
             MAX_SYSTEMD_VERIFY_TIMEOUT_SECONDS
             if field.name == "systemd_verify_timeout_seconds" else TOML_INTEGER_MAX))
        for field in fields
    })


@dataclasses.dataclass(frozen=True)
class Editor:
    search_max_bytes: int = 8 * 1024 * 1024
    search_max_matches: int = 50
    search_match_chars: int = 1000
    #: Declared queue that Editor outbox messages are appended to by the
    #: host principal; empty leaves the outbox unread.
    queue: str = ""


def editor_settings(raw: dict, queues=None) -> Editor:
    fields = [field for field in dataclasses.fields(Editor) if field.name != "queue"]
    keys(raw, {field.name for field in fields} | {"queue"}, "editor")
    queue = string(raw.get("queue", ""), "editor.queue")
    if queue:
        from .kernel.queues import allows
        if queues is None or queue not in queues or not allows(queues[queue].write, "host"):
            raise ConfigError("editor.queue must name a declared queue that host may write")
    return Editor(**{
        field.name: number(raw.get(field.name, field.default), f"editor.{field.name}", 1,
                           MAX_EDITOR_SEARCH_MATCH_CHARS
                           if field.name == "search_match_chars" else TOML_INTEGER_MAX)
        for field in fields
    }, queue=queue)


def _completion_rule(raw, where) -> CompletionRule:
    keys(raw, RULE_FIELDS, where)
    if error := rule_error(raw):
        raise ConfigError(where + error)
    if raw["require_retained"] and not raw["require_snapshot"]:
        raise ConfigError(where + ".require_retained requires require_snapshot")
    return CompletionRule(**dict(raw, required_keys=tuple(raw["required_keys"])))


def completion_evidence_policy(raw, roles) -> CompletionEvidence:
    keys(raw, {"default", "maximum_evidence_bytes", "by_role", "reopen_roles", "policies"},
         "completion_evidence")
    default = raw.get("default", "")
    maximum = raw.get("maximum_evidence_bytes", CompletionEvidence.maximum_evidence_bytes)
    overrides = raw.get("by_role", {})
    raw_policies = raw.get("policies", {})
    reopen_roles = raw.get("reopen_roles", [])
    if not isinstance(overrides, dict) or any(role not in roles for role in overrides):
        raise ConfigError("completion_evidence.by_role must map configured roles to policies")
    if not isinstance(raw_policies, dict) or not raw_policies:
        raise ConfigError("completion_evidence.policies must declare at least one policy")
    policies: dict[str, CompletionPolicy] = {}
    for policy_id, table in raw_policies.items():
        where = f"completion_evidence.policies.{policy_id}"
        if not valid_policy_id(policy_id):
            raise ConfigError(f"{where} must be a valid policy identifier")
        keys(table, {"ordinary", "dropped"}, where)
        if set(table) != {"ordinary", "dropped"}:
            raise ConfigError(f"{where} must declare ordinary and dropped rules")
        ordinary = _completion_rule(table["ordinary"], f"{where}.ordinary")
        dropped = _completion_rule(table["dropped"], f"{where}.dropped")
        policies[policy_id] = CompletionPolicy(ordinary=ordinary, dropped=dropped)
    for policy in (default, *overrides.values()):
        if not isinstance(policy, str) or policy not in policies:
            raise ConfigError("completion_evidence requires a declared policy identifier")
    number(maximum, "completion_evidence.maximum_evidence_bytes",
           1, MAX_EVIDENCE_BYTES)
    if (not isinstance(reopen_roles, list)
            or any(not isinstance(role, str) or role not in roles for role in reopen_roles)
            or len(set(reopen_roles)) != len(reopen_roles)):
        raise ConfigError("completion_evidence.reopen_roles must list unique configured roles")
    return CompletionEvidence(default=default, maximum_evidence_bytes=maximum,
                              by_role=dict(overrides), reopen_roles=tuple(reopen_roles),
                              policies=policies)


@dataclasses.dataclass(frozen=True)
class Config:
    file: Path
    data: Path
    engines: dict[str, dict]
    limits: Limits
    sandbox: Sandbox
    doctor: Doctor
    profiles: dict[str, dict]
    roles: dict[str, Role]
    #: Default consulted role when the caller names none.
    #: Empty (unset) fails closed: consultation then requires an explicit role.
    consult_role: str
    delegate_role: str
    timezone: str
    web: dict
    vcs: dict
    materialize: dict
    exclude: tuple[str, ...]
    reaction_rules: tuple[dict, ...]
    selectors: dict = dataclasses.field(default_factory=dict)
    tzinfo: dt.tzinfo | None = None


    #: Declared host publisher record kinds (publication results).
    record_kinds: dict = dataclasses.field(default_factory=dict)
    #: Kernel message queues declared by the deployment (docs/kernel.md).
    queues: dict = dataclasses.field(default_factory=dict)
    #: Installed userland producers keyed by destination queue.
    queue_consumers: Mapping = dataclasses.field(default_factory=dict)
    #: Kernel persistent directory declarations (docs/kernel.md).
    persistent: Mapping = dataclasses.field(default_factory=dict)
    #: Kernel observation drivers declared by the deployment (docs/kernel.md).
    drivers: Mapping = dataclasses.field(default_factory=dict)
    smoke_ownership: Mapping = dataclasses.field(default_factory=dict)
    usage: Usage = dataclasses.field(default_factory=Usage)
    dispatch_evidence: DispatchEvidence = dataclasses.field(default_factory=DispatchEvidence)
    ci_requests: CiRequestEvidence = dataclasses.field(default_factory=CiRequestEvidence)
    publication: PublicationPolicy = dataclasses.field(default_factory=PublicationPolicy)
    project_import: ProjectImport = dataclasses.field(default_factory=ProjectImport)
    publication_evidence: PublicationEvidence = dataclasses.field(default_factory=PublicationEvidence)
    scheduler_evidence: SchedulerEvidence = dataclasses.field(default_factory=SchedulerEvidence)
    services: ServiceSettings = dataclasses.field(default_factory=ServiceSettings)
    editor: Editor = dataclasses.field(default_factory=Editor)
    completion_evidence: CompletionEvidence = dataclasses.field(default_factory=CompletionEvidence)
    work_tools: tuple[tuple[str, str, str], ...] = ()
    tool_effects: dict[str, str] = dataclasses.field(default_factory=dict)
    #: Bounded authoritative config input set: the root file plus every
    #: transitive `include` actually loaded. The daemon watches all of it.
    input_files: tuple[Path, ...] = ()

    def __post_init__(self):
        object.__setattr__(self, "tzinfo", resolve_timezone(self.timezone))

    def lock_policy(self):
        """Scope this config's lock deadline and retry cadence.

        Loading/deriving configs has no side effects.

        runtime_policy() includes this scope at execution/thread boundaries.
        Embedders doing lower-level operations bind it around their execution.
        """
        seconds = self.limits.lock_timeout_seconds
        if type(seconds) is not int or not 0 <= seconds <= MAX_WAIT_SECONDS:
            raise ConfigError(f"limits.lock_timeout_seconds must be an integer in [0, {MAX_WAIT_SECONDS}]")
        interval = self.limits.lock_retry_interval_ms
        low, high = _LIMIT_RANGES["lock_retry_interval_ms"]
        if type(interval) is not int or not low <= interval <= high:
            raise ConfigError(f"limits.lock_retry_interval_ms must be an integer in [{low}, {high}]")
        return lock_policy(seconds, retry_interval_ms=interval)

    @contextlib.contextmanager
    def runtime_policy(self):
        """Bind lock and pipe policy for this execution, without global mutation.

        CLI/Engine and worker-thread entry points own this scope. Low-level
        embedders bind it explicitly; pipe readers capture its value at start.
        """
        interval = self.limits.pipe_poll_interval_ms
        low, high = _LIMIT_RANGES["pipe_poll_interval_ms"]
        if type(interval) is not int or not low <= interval <= high:
            raise ConfigError(f"limits.pipe_poll_interval_ms must be an integer in [{low}, {high}]")
        with self.lock_policy(), pipe_poll_policy(interval):
            yield

    def _raw_profile(self, profile: str) -> dict:
        try:
            return self.profiles[profile]
        except KeyError:
            raise ConfigError(f"Unknown model profile: {profile}") from None

    def engine(self, profile: str) -> str:
        raw = self._raw_profile(profile)
        engine = raw["engine"]
        if engine not in ENGINES:
            raise ConfigError(f"Unknown inference engine for profile '{profile}'")
        return engine

    def model(self, profile: str) -> dict[str, str]:
        raw = self._raw_profile(profile)
        result = {key: expand(raw[key]) for key in ("provider", "model")}
        if not result["provider"] or not result["model"]:
            raise ConfigError(f"Configure provider and model for profile '{profile}'")
        return result

    def command(self, engine: str) -> tuple[str, ...]:
        if engine not in self.engines:
            raise ConfigError(f"Unknown engine environment: {engine}")
        return self.engines[engine]["command"]

    def agent_dir(self, engine: str) -> Path:
        return self.engines[engine]["directory"]

    def options(self, profile: str) -> dict:
        return self._raw_profile(profile)["options"]


def _validate_review_capabilities(name, workspace, capabilities):
    if "review_verdict" in capabilities and (
            workspace != "read" or "finish" not in capabilities
            or "delegate" in capabilities or "vcs_publish" in capabilities):
        raise ConfigError(
            f"Role {name}: review_verdict requires an independent read-only role "
            "with finish and without delegate or vcs_publish (publication.reviewer_role)")


def _reaction_rule_config(value: Any) -> tuple[dict, ...]:
    if value is None:  # TOML has no null; only omission uses the default.
        value = [{"name": "missing_finish_rotation", "fact": "consecutive_missing_finish",
                  "at_least": 2, "action": {"kind": "rotate"}},
                 {"name": "finish_only_rotation", "fact": "consecutive_finish_only",
                  "at_least": 2, "action": {"kind": "rotate"}}]
    if not isinstance(value, list) or len(value) > reaction_rules.MAX_RULES:
        raise ConfigError(f"reaction_rules must be an array of at most {reaction_rules.MAX_RULES} rules")
    names = set()
    for index, rule in enumerate(value):
        if not reaction_rules.valid_rule(rule):
            raise ConfigError(f"Invalid or oversized reaction_rules[{index}]; "
                              "expected name, fact, at_least and action")
        if rule["name"] in names:
            raise ConfigError(f"Duplicate name in reaction_rules[{index}]: {rule['name']!r}")
        names.add(rule["name"])
    return tuple(value)


def _environments(data: dict, file: Path) -> dict:
    """Validate engine environments and resolve their directories."""
    engines = data.get("engines", {})
    keys(engines, set(ENGINES), "engines")
    environments = {}
    for name, settings in engines.items():
        keys(settings, {"command", "directory"}, f"engines.{name}")
        environments[name] = {"command": trusted_command(settings, "command", name),
                              "directory": path_value(string(settings.get("directory", name), "directory"), file.parent)}
    return environments


def _limits(data: dict) -> Limits:
    """Parse and validate the limits section."""
    lim = data.get("limits", {})
    keys(lim, {f.name for f in dataclasses.fields(Limits)}, "limits")
    allowed_progress_signals = ALLOWED_PROGRESS_SIGNALS
    for k, v in lim.items():
        if k == "session_delta_details":
            if not isinstance(v, str) or v not in ("full", "elide"):
                raise ConfigError("limits.session_delta_details must be full or elide")
            continue
        if k == "progress_signals":
            values = strings(v, "limits.progress_signals")
            if len(values) != len(set(values)) or any(value not in allowed_progress_signals for value in values):
                raise ConfigError("limits.progress_signals must contain unique supported signal names")
            lim[k] = values
            continue
        if k == "progress_outcomes":
            lim[k] = _outcome_names(v, "limits.progress_outcomes")
            continue
        if k == "outcome_effects":
            lim[k] = outcome_effects_table(v, "limits.outcome_effects")
            continue
        if k in ("missing_finish_counts_as_failure", "drain_yield", "lock_diagnostics"):
            boolean(v, f"limits.{k}")
            continue
        if k == "session_max_cost_usd":
            import math
            if type(v) not in (int, float) or isinstance(v, bool) or not math.isfinite(float(v)) \
                    or not 0 <= float(v) <= 1000000:
                raise ConfigError("limits.session_max_cost_usd must be a number in [0, 1000000]")
            continue
        if k == "failure_pause_scope":
            if not isinstance(v, str) or v not in ("none", "role", "project"):
                raise ConfigError("limits.failure_pause_scope must be none, role or project")
            continue
        if k == "failure_pause_end_role":
            name = string(v, "limits.failure_pause_end_role")
            if name and not ID.fullmatch(name):
                raise ConfigError(
                    "limits.failure_pause_end_role must be empty or a role identifier")
            continue
        low, high = _LIMIT_RANGES[k]
        number(v, f"limits.{k}", low, high)
    limits = Limits(**lim)
    if limits.default_wait_seconds > limits.maximum_wait_seconds:
        raise ConfigError("default wait exceeds maximum wait")
    return limits


def _sandbox(data: dict) -> Sandbox:
    """Parse and validate the sandbox section."""
    sb = data.get("sandbox", {})
    keys(sb, {f.name for f in dataclasses.fields(Sandbox)}, "sandbox")
    for k in ("memory_mb", "cpus", "pids", "temporary_mb", "file_mb"):
        if k in sb:
            number(sb[k], f"sandbox.{k}", 1, 1048576)
    for k in ("cleanup_timeout_seconds", "bulk_cleanup_timeout_seconds",
              "checkpoint_inspect_timeout_seconds"):
        if k in sb:
            number(sb[k], f"sandbox.{k}", 1, TOML_INTEGER_MAX)
    for k in ("executable", "image"):
        if k in sb:
            string(sb[k], f"sandbox.{k}")
    network = string(sb.get("network", "none"), "sandbox.network")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:=-]*", network):
        raise ConfigError("sandbox.network must be a runtime network name (default none)")
    sb["network"] = network
    entrypoint = string(sb.get("entrypoint", "/bin/sh"), "sandbox.entrypoint")
    if not entrypoint.startswith("/") or re.search(r"\s", entrypoint) or "\x00" in entrypoint:
        raise ConfigError("sandbox.entrypoint must be an absolute container path without whitespace")
    sb["entrypoint"] = entrypoint
    entrypoint_args = strings(sb.get("entrypoint_args", []), "sandbox.entrypoint_args")
    if len(entrypoint_args) > 32:
        raise ConfigError("sandbox.entrypoint_args permits at most 32 arguments")
    for arg in entrypoint_args:
        if not arg or len(arg) > 4096 or "\n" in arg:
            raise ConfigError("sandbox.entrypoint_args entries must be nonempty single-line strings of at most 4096 chars")
    sb["entrypoint_args"] = entrypoint_args
    for key in ("check_input_files", "check_input_bytes"):
        if key in sb:
            number(sb[key], "sandbox." + key, 1, MAX_CHECK_INPUT_BOUND)
    sb["check_reuse"] = boolean(sb.get("check_reuse", False), "sandbox.check_reuse")
    cache_paths = strings(sb.get("check_cache_paths", []), "sandbox.check_cache_paths")
    if any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", p) for p in cache_paths) or len(set(cache_paths)) != len(cache_paths):
        raise ConfigError("sandbox.check_cache_paths must be unique top-level artifact directories")
    sb["check_cache_paths"] = cache_paths
    raw_mounts = sb.get("mounts", [])
    if not isinstance(raw_mounts, list):
        raise ConfigError("sandbox.mounts must be an array of tables")
    mounts = []
    for index, entry in enumerate(raw_mounts):
        where = f"sandbox.mounts[{index}]"
        if not isinstance(entry, dict):
            raise ConfigError(f"{where} must be a table")
        keys(entry, {"source", "target"}, where)
        source = string(entry.get("source", ""), f"{where}.source")
        target = string(entry.get("target", ""), f"{where}.target")
        if not Path(source).is_absolute() or any(c in source for c in ("\x00", "\n", ",")):
            raise ConfigError(f"{where}.source must be an absolute host path without delimiters")
        if not target.startswith("/") or any(c in target for c in ("\x00", "\n", ",", "\\")) or ".." in PurePosixPath(target).parts:
            raise ConfigError(f"{where}.target must be an absolute POSIX path without parent references")
        normalized = "/" + "/".join(part for part in PurePosixPath(target).parts if part not in ("/", "//"))
        reserved = ("/workspace", "/work", "/tmp", "/root", "/proc", "/sys", "/dev", "/run",
                    "/bin", "/sbin", "/usr", "/lib", "/lib64", "/etc")
        if normalized == "/" or any(normalized == p or normalized.startswith(p + "/") for p in reserved):
            raise ConfigError(f"{where}.target must not overlay system or harness paths: {target}")
        if any(normalized == m["target"] or normalized.startswith(m["target"] + "/") or
               m["target"].startswith(normalized + "/") for m in mounts):
            raise ConfigError(f"{where}.target overlaps another configured mount")
        mounts.append({"source": source, "target": normalized})
    sb["mounts"] = tuple(mounts)
    raw_env = sb.get("env", {})
    if not isinstance(raw_env, dict):
        raise ConfigError("sandbox.env must be a table")
    env = {}
    for key, value in raw_env.items():
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            raise ConfigError(f"sandbox.env keys must look like ENV_VAR: {key}")
        # Token-boundary match: KEY/SECRET/TOKEN as a full _-separated token.
        # MONKEY_PATH, TOKENIZERS_* and KEYCLOAK_* stay allowed; HF_TOKEN and
        # PUBLIC_KEY_PATH stay refused. Values are never inspected.
        # Process-startup hijack vars (NODE_OPTIONS/LD_PRELOAD/LD_LIBRARY_PATH/
        # PYTHONPATH/BASH_ENV) would make every node/python/sh child in the
        # container load workspace-controlled code, including the containerized
        # stdio MCP servers that share sandbox.env. The interior is always
        # Linux, so exact-name deny is sufficient; legitimate tuning belongs
        # in the image build, not per-run env. Aligned with the pi/codex
        # credential denylists and the OpenClaw MCP-env fix (GHSA-mj59-h3q9-ghfh).
        if key in ("HOME", "TMPDIR", "PATH", "PYTHONDONTWRITEBYTECODE", "PYTHONPYCACHEPREFIX",
                   "NODE_OPTIONS", "LD_PRELOAD",
                   "LD_LIBRARY_PATH", "PYTHONPATH", "BASH_ENV") or re.search(r"(^|_)(KEY|SECRET|TOKEN)(_|$)", key):
            raise ConfigError(f"sandbox.env must not shadow runtime vars or carry secrets: {key}. "
                              "Keep credentials out of container environments.")
        if not isinstance(value, str) or "\x00" in value or "\n" in value:
            raise ConfigError(f"sandbox.env values must be single-line strings: {key}")
        env[key] = value
    sb["env"] = env
    if "selinux_label" in sb:
        boolean(sb["selinux_label"], "sandbox.selinux_label")
    if sb.get("mode", "rootless") not in ("rootless", "single"):
        raise ConfigError("sandbox.mode must be rootless or single")
    if "namespace_helper" in sb:
        sb["namespace_helper"] = strings(sb["namespace_helper"], "sandbox.namespace_helper")
        for entry in sb["namespace_helper"]:
            if not entry or "\n" in entry or "\x00" in entry:
                raise ConfigError("sandbox.namespace_helper entries must be absolute paths without newlines")
            expanded = Path(expand(entry)).expanduser()
            if not expanded.is_absolute():
                raise ConfigError("sandbox.namespace_helper entries must be absolute paths without newlines")
    else:
        sb["namespace_helper"] = ()
    for k in ("podman_root", "podman_runroot", "podman_tmpdir"):
        if k in sb and ("\x00" in sb[k] or "\n" in sb[k]):
            raise ConfigError(f"sandbox.{k} must be a string without NUL or newline")
    if sb.get("storage_driver", "") not in ("", "overlay", "vfs"):
        raise ConfigError("sandbox.storage_driver must be overlay or vfs")
    sb["storage_options"] = strings(sb.get("storage_options", []), "sandbox.storage_options")
    for opt in sb["storage_options"]:
        name, sep, _ = opt.partition("=")
        if not sep or not re.fullmatch(r"[A-Za-z0-9_.-]+", name):
            raise ConfigError("sandbox.storage_options entries must look like name=value")
    if sb.get("cgroup_manager", "") not in ("", "cgroupfs", "systemd"):
        raise ConfigError("sandbox.cgroup_manager must be cgroupfs or systemd")
    parent = string(sb.get("cgroup_parent", ""), "sandbox.cgroup_parent")
    if parent and parent.rstrip("/").rsplit("/", 1)[-1].endswith(".slice"):
        raise ConfigError("sandbox.cgroup_parent must not end in .slice (rejected by cgroupfs)")
    sandbox = Sandbox(**sb)
    if sandbox.mode == "single":
        if not sandbox.namespace_helper:
            raise ConfigError("sandbox.namespace_helper is required in single mode")
        for k in ("podman_root", "podman_runroot", "podman_tmpdir", "cgroup_parent"):
            if not getattr(sandbox, k):
                raise ConfigError(f"sandbox.{k} is required in single mode")
        if sandbox.cgroup_manager != "cgroupfs":
            raise ConfigError("sandbox.cgroup_manager must be cgroupfs in single mode")
    else:
        stale = [k for k in ("namespace_helper", "podman_root", "podman_runroot", "podman_tmpdir",
                             "storage_driver", "storage_options", "cgroup_manager", "cgroup_parent")
                 if getattr(sandbox, k)]
        if stale:
            raise ConfigError("Single-mode sandbox keys are set while mode is rootless: " + ", ".join(sorted(stale)))
    if sandbox.image and not (re.fullmatch(r"sha256:[0-9a-f]{64}", sandbox.image)
                              or re.fullmatch(r"[^\s]+@sha256:[0-9a-f]{64}", sandbox.image)):
        raise ConfigError("sandbox.image must be a local sha256 image ID or a digest-pinned reference")
    return sandbox


def _profiles(data: dict, environments: dict, file: Path) -> dict:
    """Parse model profiles and their resources."""
    profiles = data.get("profiles", {})
    if not isinstance(profiles, dict) or not profiles:
        raise ConfigError("At least one model profile is required")
    for name, model in profiles.items():
        if not ID.fullmatch(name):
            raise ConfigError("Invalid profile name")
        keys(model, {"provider", "model", "engine", "session", "options", "resources", "mcp_servers"}, f"profiles.{name}")
        for key in ("provider", "model", "engine", "session"):
            value = string(model.get(key, ""), f"profiles.{name}.{key}")
            if "\n" in value:
                raise ConfigError(f"Profile values must not contain newlines: {name}")
        if model.get("engine") not in environments:
            raise ConfigError(f"Configure the engine environment for {name}")
        if model.get("session") not in ("ephemeral", "persistent"):
            raise ConfigError(f"profiles.{name}.session must be ephemeral or persistent")
        for key in ("options", "mcp_servers"):
            value = model.setdefault(key, {})
            if not isinstance(value, dict):
                raise ConfigError(f"profiles.{name}.{key} must be a table")
            from .fs import canonical
            if len(canonical(value)) > 262144:
                raise ConfigError(f"profiles.{name}.{key} exceeds byte bound")
        if "mizu" in model["mcp_servers"]:
            raise ConfigError("mcp_servers.mizu is owned by the runtime")
        if len(model['mcp_servers']) > 64:
            raise ConfigError('mcp_servers accepts at most 64 explicit servers')
        resources = model.setdefault("resources", [])
        if not isinstance(resources, list) or len(resources) > MAX_RESOURCES:
            raise ConfigError(f"resources must be an array of at most {MAX_RESOURCES} entries")
        seen = set()
        for entry in resources:
            keys(entry, {"kind", "path", "sha256"}, "resource")
            string(entry.get("kind", ""), "resource.kind")
            raw_path = string(entry.get("path", ""), "resource.path")
            joined = Path(os.path.expanduser(expand(raw_path)))
            joined = joined if joined.is_absolute() else file.parent / joined
            if joined.is_symlink() or not (joined.is_file() or joined.is_dir()):
                raise ConfigError("Resource must be local content without symlinks")
            entry["path"] = str(joined.resolve())
            sha = string(entry.get("sha256", ""), "resource.sha256")
            if not re.fullmatch(r"[0-9a-f]{64}", sha) or entry["path"] in seen:
                raise ConfigError("Resource requires a unique path and SHA-256 digest")
            seen.add(entry["path"])
    return profiles


def _web(data: dict) -> dict:
    """Parse and validate the web section."""
    web = data.get("web", {})
    keys(web, {"hosts", "feeds", "cache_seconds", "timeout_seconds", "max_bytes", "diagnostic_bytes",
               "search_feed_item_limit", "search_command", "destination_command", "intranet",
               "probe_hosts", "probe_methods", "decoders"}, "web")
    web = {"hosts": [], "feeds": [], "cache_seconds": DEFAULT_WEB_CACHE_SECONDS, "timeout_seconds": 20,
           "max_bytes": 524288, "diagnostic_bytes": ADAPTER_DIAGNOSTIC_BYTES_DEFAULT,
           "search_feed_item_limit": 200,
           "search_command": [], "destination_command": [], "intranet": False,
           "probe_hosts": [], "probe_methods": [], "decoders": {}, **web}
    for k in ("hosts", "feeds", "search_command", "destination_command", "probe_hosts", "probe_methods"):
        strings(web[k], f"web.{k}")
    if web["destination_command"] and any(not s or "\n" in s for s in web["destination_command"]):
        raise ConfigError("web.destination_command must be a nonempty argv array without newlines")
    if not isinstance(web["decoders"], dict):
        raise ConfigError("web.decoders must be a table of media types mapped to argv arrays")
    for media, command in web["decoders"].items():
        if not isinstance(media, str) or not media or any(c in media for c in "\x00\r\n"):
            raise ConfigError("web.decoders media types must be nonempty strings without newlines")
        strings(command, f"web.decoders.{media}")
        if not command or any(not s or "\n" in s or "\r" in s for s in command):
            raise ConfigError("web.decoders commands must be nonempty argv arrays without newlines")
    import re as _re_probe
    for _m in web["probe_methods"]:
        if not _re_probe.fullmatch(r"[A-Z]{1,16}", _m):
            raise ConfigError("web.probe_methods entries must be uppercase HTTP tokens (1-16 chars)")
    if len(set(web["probe_methods"])) != len(web["probe_methods"]):
        raise ConfigError("web.probe_methods must not contain duplicates")
    for k in ("cache_seconds", "timeout_seconds", "max_bytes"):
        number(web[k], f"web.{k}", 1, 16777216)
    number(web["diagnostic_bytes"], "web.diagnostic_bytes", 0, ADAPTER_DIAGNOSTIC_BYTES_MAX)
    number(web["search_feed_item_limit"], "web.search_feed_item_limit", 1, 1000)
    web["intranet"] = boolean(web["intranet"], "web.intranet")
    return web


def _materialize(data: dict) -> dict:
    """Parse and validate the materialize section."""
    mat = data.get("materialize", {})
    keys(mat, {"command", "timeout_seconds", "max_bytes", "diagnostic_bytes"},
         "materialize")
    mat = {"command": [], "timeout_seconds": 20, "max_bytes": 524288,
           "diagnostic_bytes": ADAPTER_DIAGNOSTIC_BYTES_DEFAULT, **mat}
    strings(mat["command"], "materialize.command")
    if mat["command"] and any(not s or "\n" in s for s in mat["command"]):
        raise ConfigError("materialize.command must be a nonempty argv array without newlines")
    for k in ("timeout_seconds", "max_bytes"):
        number(mat[k], f"materialize.{k}", 1, 16777216)
    number(mat["diagnostic_bytes"], "materialize.diagnostic_bytes", 0, ADAPTER_DIAGNOSTIC_BYTES_MAX)
    return mat


def _tool_effects(data: dict) -> dict:
    """Validate the tool effect statements."""
    tool_effects = data.get("tool_effects", {})
    # Validate the table shape before enumerating keys: set(tool_effects) is
    # evaluated first and a scalar or array of tables otherwise raises
    # TypeError instead of the intended ConfigError.
    if not isinstance(tool_effects, dict):
        raise ConfigError("tool_effects must be a table")
    keys(tool_effects, set(tool_effects), "tool_effects")
    for name, statement in tool_effects.items():
        if not isinstance(name, str) or not name:
            raise ConfigError("tool_effects keys must be nonempty strings")
        _prompt_statement(statement, f"tool_effects[{name!r}]", 1)
    return tool_effects


def _role_policies(name: str, role: dict, file: Path) -> tuple[Path, ...]:
    """Validate the declared role policy files and resolve their paths."""
    raw_policy = role.get("policy", "")
    if isinstance(raw_policy, str):
        entries = [raw_policy]
    elif isinstance(raw_policy, list) and all(isinstance(x, str) for x in raw_policy):
        entries = list(raw_policy)
    else:
        raise ConfigError(f"roles.{name}.policy must be a path string or an array of path strings")
    if not entries or len(entries) > MAX_ROLE_POLICY_PARTS:
        raise ConfigError(f"roles.{name}.policy must list 1-{MAX_ROLE_POLICY_PARTS} files")
    if len(set(entries)) != len(entries):
        raise ConfigError(f"roles.{name}.policy lists a duplicate file")
    policies: list[Path] = []
    for entry in entries:
        candidate = path_value(string(entry, "policy"), file.parent)
        if not candidate.is_file():
            raise ConfigError(f"Policy file not found: {candidate}")
        try:
            size = candidate.stat().st_size
        except OSError as exc:
            raise ConfigError(f"Policy file not found: {candidate}") from exc
        if size > MAX_ROLE_POLICY_BYTES:
            raise ConfigError(f"Policy file exceeds 64 KiB: {candidate}")
        policies.append(candidate)
    try:
        total = sum(len(part.read_bytes()) for part in policies)
    except OSError as exc:
        raise ConfigError(f"Policy file not found: {exc}") from exc
    if total > MAX_ROLE_POLICY_TOTAL:
        raise ConfigError(f"Composed role policy exceeds 256 KiB: {name}")
    return tuple(policies)


def _role(name: str, role: dict, profiles: dict, selectors: dict, file: Path) -> Role:
    """Validate one role declaration and build its policy object."""
    from .engine_config import validate_compaction_summary_instructions
    from .wake_rules import parse_wake_rules
    from .selection import attributes
    if not ID.fullmatch(name):
        raise ConfigError("Invalid role name")
    keys(role, {"profile", "policy", "workspace", "capabilities", "engine_tools", "on_change",
                "compaction_summary_instructions",
                "finish_outcomes", "interval_seconds", "calendar", "daemon", "selector", "attributes",
                "command_evidence_sources", "experiment_evidence_sources", "fetch_receipt_sources", "ready_work_bare_wait", "allowed_wait_kinds", "ci_wake", "check_result_wake", "held_fact_wake", "persistent_exec", "requests_per_run", "tools_per_run", "wrap_up_requests", "wrap_up_tools", "run_seconds", "no_progress_backoff_seconds", "cooldown_seconds", "progress_signals", "progress_outcomes", "outcome_effects", "event_poll_seconds", "event_batch_seconds", "event_wakes", "wake_rules", "daemon_policy", "daemon_spacing_seconds", "context_sections", "unit_opening"}, f"roles.{name}")
    profile = string(role.get("profile", ""), f"roles.{name}.profile")
    selector = string(role.get("selector", ""), f"roles.{name}.selector")
    if ("profile" in role) == ("selector" in role):
        raise ConfigError(f"Role {name} requires exactly one of profile or selector")
    if selector and selector not in selectors or not selector and profile not in profiles:
        raise ConfigError(f"Unknown profile or selector for role {name}")
    attrs = attributes(role.get("attributes", {}))
    workspace = role.get("workspace", "read")
    if workspace not in ("write", "read", "none"):
        raise ConfigError("workspace must be write, read, or none")
    caps = strings(role.get("capabilities", []), "capabilities")
    if set(caps) - CAPABILITIES or len(set(caps)) != len(caps):
        raise ConfigError(f"Invalid or duplicate capability in role {name}")
    # The one continuation tool for oversized results (tool_results) goes to
    # every role that holds any tool a result can come from.
    if set(caps) - {"finish", "result_read"} and "result_read" not in caps:
        caps = type(caps)((*caps, "result_read"))
    engine_tools = strings(role.get("engine_tools", []), "engine_tools")
    if len(engine_tools) > 128 or len(set(engine_tools)) != len(engine_tools) or any(not tool or len(tool) > 256 for tool in engine_tools):
        raise ConfigError("engine_tools must contain at most 128 unique bounded names")
    if set(engine_tools) & {"bash", "powershell", "edit", "write", "read", "Bash", "Read", "Edit", "Write", "NotebookEdit", "Computer", "Glob", "Grep"}:
        raise ConfigError("Native host tools bypass the OCI bridge; grant mizu operations instead")
    _validate_review_capabilities(name, workspace, caps)
    if "finish" not in caps:
        raise ConfigError(f"Role {name} requires the finish capability")
    if "verify" in caps and workspace != "write":
        raise ConfigError("verify requires a writable workspace")
    if "sync" in caps and workspace != "write":
        raise ConfigError("sync requires a writable workspace")
    if "vcs_publish" in caps and workspace != "write":
        raise ConfigError("vcs_publish requires a writable workspace")
    if "vcs_retire" in caps and workspace == "none":
        raise ConfigError("vcs_retire requires a visible workspace")
    if "vcs_dispose" in caps and workspace == "none":
        raise ConfigError("vcs_dispose requires a visible workspace")
    if workspace == "write" and "verify" not in caps:
        raise ConfigError(f"Writable role {name} requires the verify capability so "
                          "completion can be bound to acceptance commands")
    policy = _role_policies(name, role, file)
    interval = number(role.get("interval_seconds", 0), "interval_seconds", 0, 31536000)
    calendar = strings(role.get("calendar", []), "calendar")
    if any(not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", t) for t in calendar):
        raise ConfigError("calendar entries must be HH:MM")
    daemon = boolean(role.get("daemon", False), "daemon")
    if sum((bool(interval), bool(calendar), daemon)) > 1:
        raise ConfigError("Choose one scheduling method per role")
    ci_wake = boolean(role.get("ci_wake", workspace == "write"), f"roles.{name}.ci_wake")
    check_result_wake = boolean(role.get("check_result_wake", True),
                                f"roles.{name}.check_result_wake")
    held_fact_wake = boolean(role.get("held_fact_wake", True),
                             f"roles.{name}.held_fact_wake")
    finish_outcomes = _outcome_names(role.get("finish_outcomes", list(FINISH_OUTCOMES)),
                                     f"roles.{name}.finish_outcomes", required=True)
    persistent_exec = boolean(role.get("persistent_exec", False), f"roles.{name}.persistent_exec")
    if persistent_exec and "exec" not in caps:
        raise ConfigError(f"roles.{name}.persistent_exec requires the exec capability")
    run_limits = {}
    for field, low in (("requests_per_run", 1), ("tools_per_run", 1),
                       ("wrap_up_requests", 1), ("wrap_up_tools", 1),
                       ("run_seconds", 0), ("cooldown_seconds", 1)):
        run_limits[field] = role.get(field)
        if run_limits[field] is not None:
            number(run_limits[field], f"roles.{name}.{field}", low, 1073741824)
    role_backoff = role.get("no_progress_backoff_seconds")
    if role_backoff is not None:
        if workspace == "write":
            raise ConfigError(
                f"roles.{name}.no_progress_backoff_seconds applies only to read-only roles")
        number(role_backoff, f"roles.{name}.no_progress_backoff_seconds",
               0, MAX_NO_PROGRESS_BACKOFF_SECONDS)
    role_progress = role.get("progress_signals")
    if role_progress is not None:
        values = strings(role_progress, f"roles.{name}.progress_signals")
        if len(values) != len(set(values)) or any(value not in ALLOWED_PROGRESS_SIGNALS for value in values):
            raise ConfigError(f"roles.{name}.progress_signals must contain unique supported signal names")
        role_progress = values
    else:
        role_progress = None
    role_outcomes = role.get("progress_outcomes")
    if role_outcomes is not None:
        role_outcomes = _outcome_names(role_outcomes, f"roles.{name}.progress_outcomes")
    role_effects = role.get("outcome_effects")
    if role_effects is not None:
        role_effects = outcome_effects_table(role_effects, f"roles.{name}.outcome_effects")
    role_event_poll = role.get("event_poll_seconds")
    if role_event_poll is not None:
        number(role_event_poll, f"roles.{name}.event_poll_seconds",
               EVENT_POLL_SECONDS_MIN, EVENT_POLL_SECONDS_MAX)
    role_event_batch = role.get("event_batch_seconds")
    if role_event_batch is not None:
        # Same cross-platform repetition bounds as event recovery polling.
        number(role_event_batch, f"roles.{name}.event_batch_seconds",
               EVENT_POLL_SECONDS_MIN, EVENT_POLL_SECONDS_MAX)
        if daemon:
            raise ConfigError(f"roles.{name}.event_batch_seconds cannot be used with daemon")
    raw_event_wakes = role.get("event_wakes")
    if raw_event_wakes is None:
        event_wakes = DEFAULT_EVENT_WAKE_KINDS
    else:
        event_wakes = tuple(strings(raw_event_wakes, f"roles.{name}.event_wakes"))
        if len(set(event_wakes)) != len(event_wakes) or any(w not in EVENT_WAKE_KINDS for w in event_wakes):
            raise ConfigError(f"roles.{name}.event_wakes must contain unique supported wake kinds")
    wake_rules = parse_wake_rules(role.get("wake_rules"), name, event_kinds=event_wakes)
    raw_daemon_policy = role.get("daemon_policy")
    if raw_daemon_policy is None:
        daemon_policy = "signals" if workspace == "write" else "periodic"
    else:
        if type(raw_daemon_policy) is not str or raw_daemon_policy not in ("signals", "periodic"):
            raise ConfigError(f"roles.{name}.daemon_policy must be signals or periodic")
        daemon_policy = raw_daemon_policy
    role_daemon_spacing = role.get("daemon_spacing_seconds")
    if role_daemon_spacing is not None:
        number(role_daemon_spacing, f"roles.{name}.daemon_spacing_seconds", 1, 1073741824)
    evidence_sources = {}
    for field in ("command_evidence_sources", "experiment_evidence_sources",
                      "fetch_receipt_sources"):
        value = string(role.get(field, "own"), f"roles.{name}.{field}")
        if value not in ("own", "any"):
            raise ConfigError(f"roles.{name}.{field} must be own or any")
        evidence_sources[field] = value
    ready_work_bare_wait = string(role.get("ready_work_bare_wait", "refuse"),
                                  f"roles.{name}.ready_work_bare_wait")
    if ready_work_bare_wait not in ("refuse", "allow"):
        raise ConfigError(f"roles.{name}.ready_work_bare_wait must be refuse or allow")
    from mizu_development.waits import KINDS as _WAIT_KINDS
    raw_allowed_waits = role.get("allowed_wait_kinds")
    if raw_allowed_waits is None:
        allowed_wait_kinds = None
    else:
        allowed_wait_kinds = tuple(strings(raw_allowed_waits,
                                           f"roles.{name}.allowed_wait_kinds"))
        if (len(set(allowed_wait_kinds)) != len(allowed_wait_kinds)
                or any(kind not in _WAIT_KINDS for kind in allowed_wait_kinds)):
            raise ConfigError(f"roles.{name}.allowed_wait_kinds must contain unique supported wait kinds")
        if not allowed_wait_kinds:
            raise ConfigError(f"roles.{name}.allowed_wait_kinds cannot be empty")
    from .prompt_sections import validate as _validate_sections
    context_include, context_exclude = _validate_sections(name, role.get("context_sections", {}))
    return Role(name, profile, policy, workspace, caps,
                       strings(role.get("engine_tools", []), "engine_tools"),
                       boolean(role.get("on_change", False), "on_change"), interval, calendar, daemon, selector, attrs,
                       ci_wake=ci_wake,
                       check_result_wake=check_result_wake, held_fact_wake=held_fact_wake,
                       finish_outcomes=finish_outcomes,
                       persistent_exec=persistent_exec,
                       no_progress_backoff_seconds=role_backoff,
                       **run_limits,
                       progress_signals=role_progress,
                       progress_outcomes=role_outcomes,
                       outcome_effects=role_effects,
                       event_poll_seconds=role_event_poll,
                       event_batch_seconds=role_event_batch,
                       event_wakes=event_wakes,
                       wake_rules=wake_rules,
                       daemon_policy=daemon_policy,
                       daemon_spacing_seconds=role_daemon_spacing,
                       unit_opening=_prompt_statement(role.get("unit_opening", ""),
                                                      f"roles.{name}.unit_opening", 0),
                       compaction_summary_instructions=(validate_compaction_summary_instructions(
                           role["compaction_summary_instructions"])
                           if "compaction_summary_instructions" in role else None),
                       context_include=context_include,
                       context_exclude=context_exclude,
                       ready_work_bare_wait=ready_work_bare_wait,
                       allowed_wait_kinds=allowed_wait_kinds,
                       **evidence_sources)


def _review_policy(data: dict, roles: dict) -> PublicationPolicy:
    """Parse the publication review policy and wire it onto the declared roles."""
    review_policy = publication_policy(data.get("publication", {}))
    if review_policy.reviewer_role:
        name = review_policy.reviewer_role
        if name not in roles:
            raise ConfigError("publication.reviewer_role must name an existing role eligible for review_verdict")
        roles[name] = dataclasses.replace(
            roles[name], capabilities=tuple(dict.fromkeys((*roles[name].capabilities, "review_verdict"))))
    for name in review_policy.reviewers:
        role = roles.get(name)
        if role is None or "review_verdict" not in role.capabilities:
            raise ConfigError("publication.reviewers must name existing roles granted review_verdict")
        _validate_review_capabilities(name, role.workspace, role.capabilities)
    for name, role in roles.items():
        _validate_review_capabilities(name, role.workspace, role.capabilities)
    return review_policy



def _validate_effects(config: Config, roles: dict) -> None:
    """Refuse a terminal outcome that is also a nonterminal effect."""
    for role in (None, *roles.values()):
        effects = outcome_effects(config, role)
        for effect in NONTERMINAL_EFFECTS:
            overlap = set(effects.terminal).intersection(getattr(effects, effect))
            if overlap:
                scope = f"roles.{role.name}" if role else "limits"
                raise ConfigError(f"{scope}.outcome_effects.terminal conflicts with {effect}: {sorted(overlap)}")



def _vcs(data: dict, queues: dict, roles: dict, drivers: dict) -> dict:
    """Parse the VCS section and cross-check the queues it names."""
    vcs = data.get("vcs", {})
    keys(vcs, {"artifact_full_read_chars", "artifact_page_bytes", "command", "timeout_seconds",
               "max_bytes", "diagnostic_bytes", "ci_branch", "default_branch", "ci_wake_extra_branches", "ci_rewake_seconds",
               "poll_enabled", "poll_proposals_enabled", "wait_driver", "observation_queue", "ci_wake_queue", "approval_queue", "change_stream_enabled", "ci_wait_descendants",
               "poll_interval_seconds", "poll_max_branches", "poll_max_ci_wait_targets",
               "ci_cache_max_branches", "ci_cache_max_checks_per_branch",
               "poll_fetch_timeout_seconds", "poll_status_timeout_seconds",
               "retire_grant", "owned_prefixes", "protected_refs",
               "close_grant", "merge_grant"}, "vcs")
    raw_vcs = vcs
    vcs = {"command": [], "timeout_seconds": 20,
           "artifact_full_read_chars": DEFAULT_ARTIFACT_FULL_READ_CHARS,
           "max_bytes": 524288, "diagnostic_bytes": ADAPTER_DIAGNOSTIC_BYTES_DEFAULT,
           "ci_branch": "", "default_branch": "", "ci_wake_extra_branches": [], "ci_rewake_seconds": 1800,
           "poll_enabled": False, "poll_proposals_enabled": False, "wait_driver": "", "observation_queue": "", "ci_wake_queue": "", "approval_queue": "",
           "change_stream_enabled": False, "ci_wait_descendants": True,
           "poll_interval_seconds": DEFAULT_VCS_POLL_INTERVAL_SECONDS, "poll_max_branches": 4, "poll_max_ci_wait_targets": 16,
           "ci_cache_max_branches": DEFAULT_CI_CACHE_MAX_BRANCHES,
           "ci_cache_max_checks_per_branch": DEFAULT_CI_CACHE_MAX_CHECKS_PER_BRANCH,
           "poll_fetch_timeout_seconds": 30,
           "poll_status_timeout_seconds": 15, "retire_grant": False,
           "owned_prefixes": [], "protected_refs": [],
           "close_grant": False, "merge_grant": False, **vcs}
    vcs["change_stream_enabled"] = boolean(vcs["change_stream_enabled"], "vcs.change_stream_enabled")
    strings(vcs["command"], "vcs.command")
    if vcs["command"] and any(not s or "\n" in s for s in vcs["command"]):
        raise ConfigError("vcs.command must be a nonempty argv array without newlines")
    for k in ("timeout_seconds", "max_bytes"):
        number(vcs[k], f"vcs.{k}", 1, 16777216)
    number(vcs["artifact_full_read_chars"], "vcs.artifact_full_read_chars", 1, TOML_INTEGER_MAX)
    vcs["artifact_page_bytes"] = artifact_page_bytes(vcs)
    number(vcs["artifact_page_bytes"], "vcs.artifact_page_bytes", 1,
           min(MAX_ARTIFACT_PAGE_BYTES, max(1, vcs["max_bytes"] // 8)))
    number(vcs["diagnostic_bytes"], "vcs.diagnostic_bytes", 0, ADAPTER_DIAGNOSTIC_BYTES_MAX)
    vcs["ci_branch"] = string(vcs["ci_branch"], "vcs.ci_branch")
    if vcs["ci_branch"] and (len(vcs["ci_branch"]) > 256 or any(c.isspace() for c in vcs["ci_branch"])):
        raise ConfigError("vcs.ci_branch must be empty or a branch name without whitespace (at most 256 chars)")
    vcs["default_branch"] = string(vcs["default_branch"], "vcs.default_branch")
    if vcs["default_branch"] and (len(vcs["default_branch"]) > 256
                                  or any(c.isspace() for c in vcs["default_branch"])):
        raise ConfigError("vcs.default_branch must be empty or a branch name without whitespace (at most 256 chars)")
    vcs["ci_wake_extra_branches"] = strings(
        vcs["ci_wake_extra_branches"], "vcs.ci_wake_extra_branches")
    if len(vcs["ci_wake_extra_branches"]) > MAX_CI_WAKE_EXTRA_BRANCHES:
        raise ConfigError("vcs.ci_wake_extra_branches must contain at most 64 branch names")
    from .vcs import check_branch as _check_vcs_branch
    for branch in vcs["ci_wake_extra_branches"]:
        try:
            _check_vcs_branch(branch)
            if any(character.isspace() for character in branch):
                raise ValueError("whitespace in branch name")
        except Exception as exc:
            raise ConfigError(
                "vcs.ci_wake_extra_branches must contain valid branch names") from exc
    from mizu_development.vcs_responses import MAX_CHECKS
    number(vcs["ci_cache_max_branches"], "vcs.ci_cache_max_branches", 1, MAX_CI_CACHE_ROWS)
    number(vcs["ci_cache_max_checks_per_branch"], "vcs.ci_cache_max_checks_per_branch",
           1, MAX_CHECKS)
    selected = set(vcs["ci_wake_extra_branches"])
    if vcs["ci_branch"]:
        selected.add(vcs["ci_branch"])
    capacity = max(vcs["ci_cache_max_branches"], len(selected), 1)
    if capacity * vcs["ci_cache_max_checks_per_branch"] > MAX_CI_CACHE_ROWS:
        raise ConfigError("vcs CI cache effective branches times checks per branch must not exceed 2048")
    vcs["retire_grant"] = boolean(vcs["retire_grant"], "vcs.retire_grant")
    vcs["close_grant"] = boolean(vcs["close_grant"], "vcs.close_grant")
    vcs["merge_grant"] = boolean(vcs["merge_grant"], "vcs.merge_grant")
    vcs["owned_prefixes"] = strings(vcs["owned_prefixes"], "vcs.owned_prefixes")
    for prefix in vcs["owned_prefixes"]:
        _vcs_prefix(prefix, "vcs.owned_prefixes")
    vcs["protected_refs"] = strings(vcs["protected_refs"], "vcs.protected_refs")
    for ref in vcs["protected_refs"]:
        if len(ref) > 256 or not ref or any(c.isspace() for c in ref):
            raise ConfigError("vcs.protected_refs must hold branch names without whitespace (at most 256 chars)")
    number(vcs["ci_rewake_seconds"], "vcs.ci_rewake_seconds", 60, 86400)
    vcs["ci_wait_descendants"] = boolean(vcs["ci_wait_descendants"], "vcs.ci_wait_descendants")
    vcs["poll_enabled"] = boolean(vcs["poll_enabled"], "vcs.poll_enabled")
    vcs["poll_proposals_enabled"] = boolean(vcs["poll_proposals_enabled"], "vcs.poll_proposals_enabled")
    vcs["wait_driver"] = string(vcs["wait_driver"], "vcs.wait_driver")
    wait_driver = drivers.get(vcs["wait_driver"]) if vcs["wait_driver"] else None
    if vcs["wait_driver"] and (wait_driver is None or wait_driver.roles
                                or wait_driver.observation_queue is not None):
        raise ConfigError("vcs.wait_driver must name a configured host-only action driver without roles or an observation queue")
    if vcs["poll_enabled"] and vcs["command"] and not wait_driver:
        raise ConfigError("Active VCS polling requires an explicit host-only vcs.wait_driver")
    if vcs["poll_proposals_enabled"] and not (vcs["poll_enabled"] and wait_driver
                                               and vcs["observation_queue"]):
        raise ConfigError("vcs.poll_proposals_enabled requires poll_enabled, vcs.wait_driver and observation_queue")
    active_ci_wake = (vcs["poll_enabled"] and bool(vcs["command"])
                      and bool(vcs["ci_branch"] or vcs["ci_wake_extra_branches"])
                      and any(role.ci_wake for role in roles.values()))
    if active_ci_wake and "ci_wake_queue" not in raw_vcs:
        raise ConfigError(
            "Active cached-CI wake policy requires an explicit vcs.ci_wake_queue; "
            "declare its queue or set vcs.ci_wake_queue = \"\" to disable it")
    from .kernel.queues import allows as _queue_allows
    for key, writer in (("observation_queue", "host"), ("ci_wake_queue", "host"), ("approval_queue", "operator")):
        vcs[key] = string(vcs[key], f"vcs.{key}")
        if vcs[key] and (vcs[key] not in queues or not _queue_allows(queues[vcs[key]].write, writer)):
            raise ConfigError(f"vcs.{key} must name a declared queue that {writer} may write")
        if key == "ci_wake_queue" and vcs[key]:
            queue = queues[vcs[key]]
            if (set(queue.write) != {"host"} or not _queue_allows(queue.read, "host")
                    or not queue.wake):
                raise ConfigError("vcs.ci_wake_queue must be host-only writable, host-readable and declare role wake readers")
            event_fields = {
                "driver": ("string", "ci_wake"),
                "kind": ("string", "failure"),
                "summary": ("string", "Selected CI failure facts changed or are due for re-wake"),
                "observed_at": ("instant", None),
                "digest": ("digest", None),
                "snapshot": ("string", None),
            }
            for field, (kind, value) in event_fields.items():
                spec = queue.fields.get(field)
                if spec is None or spec.type != kind:
                    raise ConfigError("vcs.ci_wake_queue schema must accept the bounded CI wake event")
                if kind == "string":
                    minimum = 64 if field == "snapshot" else len(value)
                    if ((spec.max is not None and spec.max < minimum)
                            or (value is not None and spec.values and value not in spec.values)):
                        raise ConfigError("vcs.ci_wake_queue schema cannot accept the poller's event values")
            if any(spec.required and field not in event_fields
                   for field, spec in queue.fields.items()):
                raise ConfigError("vcs.ci_wake_queue schema cannot require fields the poller does not write")
            if not ({"host", "author"} & set(queue.replace)):
                raise ConfigError("vcs.ci_wake_queue must allow the host to replace its prior event")
            from .prompt_sections import included as _prompt_sections_included
            for principal in queue.wake:
                role_name = principal.removeprefix("role:")
                role = roles.get(role_name)
                if role is None or not role.ci_wake:
                    raise ConfigError("vcs.ci_wake_queue wake readers must be configured CI-wake roles")
                if not _queue_allows(queue.read, principal):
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
    return vcs


def load(file: Path) -> Config:
    file = file.expanduser().resolve()
    data, input_files = _load_merged(file)
    keys(data, ROOT_KEYS, "root")
    data.pop("include", None)
    from .host_records import configuration as kind_configuration
    kinds = kind_configuration(data.get("record_kinds", {}))
    environments = _environments(data, file)
    limits = _limits(data)
    sandbox = _sandbox(data)
    profiles = _profiles(data, environments, file)
    from .selection import validate_selectors
    selectors = validate_selectors(data.get("selectors", {}), profiles, file.parent,
                                   limits.selection_max_interval_seconds)
    roles: dict[str, Role] = {}
    role_tables = data.get("roles", {})
    if not isinstance(role_tables, dict):
        raise ConfigError("roles must be a table")
    for name, role in role_tables.items():
        roles[name] = _role(name, role, profiles, selectors, file)
    if not roles:
        raise ConfigError("At least one role is required")
    consult_role = string(data.get("consult_role", ""), "consult_role")
    if consult_role:
        if not ID.fullmatch(consult_role):
            raise ConfigError("Invalid consult_role name")
        if consult_role not in roles:
            raise ConfigError(f"consult_role is not a configured role: {consult_role}")
    delegate_role = string(data.get("delegate_role", ""), "delegate_role")
    if delegate_role:
        if not ID.fullmatch(delegate_role):
            raise ConfigError("Invalid delegate_role name")
        if delegate_role not in roles:
            raise ConfigError(f"delegate_role is not a configured role: {delegate_role}")
    timezone = string(data.get("timezone", "UTC"), "timezone")
    web = _web(data)
    review_policy = _review_policy(data, roles)
    from mizu_development import consumers, work_protocol
    queues = _kernel_queues(data.get("queues", {}))
    from .kernel.queues import allows as _queue_allows
    for _role_name, _role_obj in roles.items():
        for _rule in _role_obj.wake_rules:
            if _rule.queue is None:
                continue
            if _rule.queue not in queues:
                raise ConfigError(f"roles.{_role_name}.wake_rules names undeclared queue {_rule.queue}")
            if not _queue_allows(queues[_rule.queue].read, f"role:{_role_name}"):
                raise ConfigError(f"roles.{_role_name}.wake_rules requires read access to queue {_rule.queue}")
    persistent = _kernel_persistent(data.get("persistent", {}))
    drivers = _kernel_drivers(data.get("drivers", {}), queues, set(roles))
    vcs = _vcs(data, queues, roles, drivers)
    ci_wake_queue = vcs["ci_wake_queue"]
    if ci_wake_queue and (vcs["observation_queue"] == ci_wake_queue
                          or any(driver.observation_queue == ci_wake_queue
                                 for driver in drivers.values())):
        raise ConfigError("vcs.ci_wake_queue must be dedicated to cached-CI wake events")
    mat = _materialize(data)
    tool_effects = _tool_effects(data)
    config = Config(file, path_value(string(data.get("data_dir", "~/.local/state/mizu"), "data_dir"), file.parent),
                  environments, limits, sandbox, doctor_policy(data.get("doctor", {})),
                  profiles, roles, consult_role, delegate_role, timezone, web, vcs, mat,
                  strings(data.get("exclude", [".git", ".pi", ".env", ".env.*", ".venv",
                                                "node_modules", "__pycache__", "*.pyc", "*.pyo", ".pytest_cache"]), "exclude"),
                  reaction_rules=_reaction_rule_config(data.get("reaction_rules")), selectors=selectors,
                  record_kinds=kinds,
                  queues=queues,
                  queue_consumers=consumers.parse(data.get("queue_consumers", {}), queues, roles),
                  persistent=persistent,
                  drivers=drivers,
                  smoke_ownership=_smoke_ownership(data.get("smoke_ownership", {})),
                  usage=usage_policy(data.get("usage", {})),
                  dispatch_evidence=dispatch_evidence_policy(data.get("dispatch_evidence", {})),
                  ci_requests=ci_request_evidence_policy(data.get("ci_requests", {})),
                  publication=review_policy,
                  project_import=project_import_policy(data.get("project_import", {})),
                  publication_evidence=publication_evidence_policy(data.get("publication_evidence", {})),
                  scheduler_evidence=scheduler_evidence_policy(data.get("scheduler_evidence", {})),
                  services=service_settings(data.get("services", {})),
                  editor=editor_settings(data.get("editor", {}), queues),
                  completion_evidence=(completion_evidence_policy(data["completion_evidence"], roles)
                                       if "completion_evidence" in data else CompletionEvidence()),
                  work_tools=work_protocol.contracts(data, queues),
                  tool_effects=tool_effects,
                  input_files=input_files)
    _validate_effects(config, roles)
    return config
