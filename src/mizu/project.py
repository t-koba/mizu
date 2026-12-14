"""Project lifecycle and operator-owned control files, separate from workspaces."""
from __future__ import annotations

import contextlib
import json
import os
import shutil
import stat
import tempfile
import tomllib
import uuid
from pathlib import Path

from mizu_development import consumers, published_waits, wait_resolutions
from .budget import Budget
from .config import (Config, ProjectImport, _lineage_target, keys, outcome_effects, strings,
                     wait_ci_request_roles, wait_writer_roles)
from .errors import ConfigError, Denied, LimitExceeded, MizuError
from .fs import ID, SCRIPT_MAX, atomic_write, identifier, lock, mkdir, now, read_json, safe_read, sync_dir, write_json
from .check_job_index import CHECK_JOBS, CheckJobSource
from .kernel import QueueStore
from .kernel.queues import allows
from .process import environment, run, stop_note
from .snapshot import (no_progress_recovery_due, open_store,
                       progress_disposition, progress_projection, validate_progress)
from .ledger import Ledger
from .work_items import WorkItems




def session_persistence_scope(config: Config, role_name: str | None) -> str:
    """Classify whether every, some, or no role profile can retain a session.

    Selector profiles are considered statically; mixed choices remain
    conditional rather than presenting a rotation as certainly actionable.
    """
    role = config.roles.get(role_name) if isinstance(role_name, str) else None
    if role is None:
        return "unknown"
    if role.selector:
        spec = config.selectors.get(role.selector)
        if not isinstance(spec, dict):
            return "unknown"
        profiles = {candidate.get("profile")
                    for rule in spec.get("rules", ()) if isinstance(rule, dict)
                    for candidate in rule.get("candidates", ()) if isinstance(candidate, dict)}
    else:
        profiles = {role.profile}
    if not profiles:
        return "unknown"
    sessions = set()
    for profile in profiles:
        raw = config.profiles.get(profile) if isinstance(profile, str) else None
        session = raw.get("session") if isinstance(raw, dict) else None
        if session not in ("ephemeral", "persistent"):
            return "unknown"
        sessions.add(session)
    if sessions == {"persistent"}:
        return "persistent"
    if sessions == {"ephemeral"}:
        return "ephemeral"
    return "conditional"


def idle_with_open_work(snapshot: dict, config=None, role_name: str | None = None) -> dict:
    """Project the recorded idle-with-open-work diagnostic from durable facts.

    The published snapshot carries the outcome and progress record. Current
    writer records (schema 8) derive ``ready_work`` from the bounded full
    role-scoped finish inventory: True for nonempty, False for empty, and None
    for unknown. Legacy schemas 2 and 3 also carry the existence observation,
    historically from a one-row probe or a validated nonempty parking inventory
    if the probe was unreadable. No live ledger read happens here, so later work
    creation, drops, or due transitions cannot retroactively mark the old run
    idle. The diagnostic includes no work-item ids, titles or descriptions.

    Malformed or missing facts fail closed with a naming reason. Schema-1
    progress is readable but predates the observation. Only the configured
    ``idle`` effect (built-in fallback ``wait``/``continue``) can mark idle;
    ``done`` is never positive. This is diagnostic only and cannot affect
    FIFO ordering, locks, transitions, recovery or publication.
    """
    snapshot_id = snapshot.get("id") if isinstance(snapshot, dict) else None
    outcome = snapshot.get("outcome") if isinstance(snapshot, dict) else None
    progress = snapshot.get("progress") if isinstance(snapshot, dict) else None
    if not isinstance(snapshot_id, str):
        snapshot_id = None
    if not isinstance(outcome, str):
        outcome = None

    def result(reason, role=None, has_progress=None, ready_work=None):
        return {"active": reason == "no_progress_with_ready_work", "reason": reason,
                "snapshot": snapshot_id, "outcome": outcome,
                "role": role, "has_progress": has_progress,
                "ready_work": ready_work}

    if progress is None:
        return result("legacy_no_progress_record")
    if not isinstance(progress, dict):
        return result("invalid_progress_record")
    try:
        validate_progress(progress)
    except Denied:
        role = progress.get("role")
        return result("invalid_progress_record", role if isinstance(role, str) else None)

    role, has_progress = progress["role"], progress["has_progress"]
    if progress["schema"] == 1:
        return result("legacy_no_progress_record", role, has_progress)
    ready_work = progress["ready_work"]
    roles = getattr(config, "roles", None)
    role_config = roles.get(role_name or role) if isinstance(roles, dict) else None
    if outcome not in outcome_effects(config, role_config).idle:
        return result("outcome_not_applicable", role, has_progress, ready_work)
    if has_progress:
        return result("has_progress", role, has_progress, ready_work)
    if ready_work is None:
        return result("unreadable_work_state", role, has_progress, None)
    if not ready_work:
        return result("no_ready_work", role, has_progress, False)
    return result("no_progress_with_ready_work", role, has_progress, True)


class ProjectSettings:
    """Validated project identity and settings without record stores or indexes."""

    def __init__(self, config: Config, name: str, *, _read_only: bool = True,
                 _smoke_root: Path | None = None):
        self.config, self.name = config, identifier(name)
        self.root = _project_root(config, name, _smoke_root)
        if _smoke_root is not None:
            _directory_identity(self.root.parent)
            _directory_identity(self.root)
        self.workspace = self.root / "workspace"
        self._settings_read_only = _read_only
        self.refresh_settings()

    def _clear_settings(self) -> None:
        """Disable stale project authority after a settings read or validation failure."""
        self.settings = {}
        self.roles = []
        self.verify = ()
        self.recorded_batches = {}
        self.lineage_target = None
        self._queue_preparers = {}
        self._consumer_wakes = {}

    def refresh_settings(self) -> None:
        """Reload and validate mutable project.toml without rebuilding stores.

        Daemons retain expensive process-local history caches across polls, but
        project.toml controls role admission, verification, and trusted VCS
        targets. A failed refresh clears those settings before raising so stale
        authority cannot be used after a caller handles the error.
        """
        self._queue_preparers = {}
        self._consumer_wakes = {}
        try:
            if self._settings_read_only:
                raw_settings = safe_read(self.root, "project.toml", 65536)
                settings = tomllib.loads(raw_settings.decode("utf-8"))
            else:
                settings = tomllib.loads((self.root / "project.toml").read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError, Denied, LimitExceeded) as exc:
            self._clear_settings()
            complaint = ("Cannot read bounded project settings" if self._settings_read_only
                         else f"Project is not initialized: {self.name}")
            raise ConfigError(complaint) from exc
        try:
            roles, verify, recorded_batches, lineage_target = check_project_settings(settings)
            if not roles or any(role not in self.config.roles for role in roles):
                raise ConfigError("Project roles must refer to configured roles")
            published_waits.apply_defaults(settings)
            self._queue_preparers, self._consumer_wakes = consumers.bind(
                self.config, settings, roles, read_only=self._settings_read_only)
        except ConfigError:
            self._clear_settings()
            raise
        self.settings = settings
        self.roles = roles
        self.verify = verify
        self.recorded_batches = recorded_batches
        self.lineage_target = lineage_target

    def vcs_settings(self, config: Config | None = None) -> dict:
        """Shared adapter policy with this project's trusted target, if configured."""
        return {**(config or self.config).vcs, "lineage_target": self.lineage_target}


class Project(ProjectSettings):
    def __init__(self, config: Config, name: str, *, read_only: bool = False,
                 _smoke_root: Path | None = None):
        super().__init__(config, name, _read_only=read_only, _smoke_root=_smoke_root)
        # The queue store is project-local and built on first use.
        self._kernel_queues = None
        self.snapshots = open_store(self.root, config, create_dirs=not read_only)
        #: Current-state index shared by the project's record stores.
        self.ledger = Ledger(self.root)
        self.work_items = WorkItems(self.root, self.snapshots, self.ledger, vcs=config.vcs,
                                    queues=config.queues, roles=config.roles,
                                    completion_evidence=config.completion_evidence,
                                    writer_roles_lookup=lambda: wait_writer_roles(self.config, self.roles),
                                    wait_settings=lambda: self.settings,
                                    ci_wait_settings=self.vcs_settings,
                                    ci_request_roles=lambda: wait_ci_request_roles(self.config, self.roles),
                                    record_kinds=config.record_kinds,
                                    publication_evidence=config.publication_evidence,
                                    effective_verification_projection=self.effective_verification_projection)
        self.ledger.attach(CHECK_JOBS, CheckJobSource(self))
        if not read_only:
            from . import work_notices
            work_notices.recover(self.work_items)
        from .role_state import RoleStateStore
        self.role_state = RoleStateStore(self.root / "role-state",
                                         max_bytes=config.limits.role_state_bytes)

    def prepare_queues(self, role_name, config=None, *, role=None):
        prepare = self._queue_preparers.get(role_name)
        if prepare is not None:
            return prepare(self, role_name, config or self.config, role=role)

    def consumer_wake(self, role_name, role, record, effective, *, allowed=None) -> str:
        """Check the event mask before observing a subscribed source."""
        consumer = self._consumer_wakes.get(role_name)
        if consumer is None or (allowed is not None and not allowed(consumer.wake_label)):
            return ""
        return consumer.wake_label if consumer.changed(self, effective, role_name, role, record) else ""

    @property
    def kernel_queues(self) -> QueueStore:
        """Declared queues for this project; constructed on first use."""
        if self._kernel_queues is None:
            self._kernel_queues = QueueStore(self.root, self.config.queues)
        return self._kernel_queues

    @property
    def goal(self) -> str:
        maximum_bytes = self.config.limits.project_goal_bytes
        return read_goal(
            self.root / "PROJECT.md",
            "PROJECT.md must contain a nonempty goal within {max_bytes} bytes",
            maximum_bytes)

    def control(self) -> dict:
        return read_json(self.root / "control.json", {"armed": False, "paused": True, "wake_generation": "", "draining": False})

    def set_control(self, **updates) -> dict:
        """Merge control updates, owning the ``pause_cause`` lifecycle.

        ``pause_cause`` holds bounded operator-supplied policy data for a
        control pause. The automatic failure reaction records a separate
        scoped pause instead and never writes this field. Any explicit
        ``paused`` update without a new ``pause_cause`` clears a prior field,
        so a manual pause and a resume never retain a stale cause; unrelated
        control updates preserve it. A true-to-false ``draining`` transition
        also advances the
        wake generation unless the same update explicitly supplies one.
        """
        with lock(self.root / "locks" / "control.lock"):
            previous = self.control()
            value = {**previous, **updates, "updated_at": now()}
            supplied_generation = updates.get("wake_generation")
            if (previous.get("draining") is True and updates.get("draining") is False
                    and (not isinstance(supplied_generation, str)
                         or supplied_generation == previous.get("wake_generation"))):
                value["wake_generation"] = uuid.uuid4().hex
            if "paused" in updates and "pause_cause" not in updates:
                value.pop("pause_cause", None)
            write_json(self.root / "control.json", value)
            return value

    def reset_health(self) -> dict:
        """Reset per-role consecutive failure counters (resume rebase).

        Both the failure brake and the consecutive-missing-finish rotation
        streak reset to zero.

        Schema: returns ``{role: 0}`` for each reset record. Bounds: health
        dir only, ``*.json`` regular files. Trust: local operator state.
        Retry: best-effort per file, never raises. Evidence: rewritten health
        records keep ``last_run`` and note the reset. Failure: never raises;
        unreadable files are skipped.
        """
        reset: dict = {}
        try:
            paths = list((self.root / "health").glob("*.json"))
        except OSError:
            return reset
        for path in paths:
            try:
                if path.is_symlink():
                    continue
                record = read_json(path, {})
                if not isinstance(record, dict):
                    continue
                record = {**record, "consecutive_failures": 0,
                          "consecutive_missing_finish": 0,
                          "updated_at": now(), "resumed": True}
                write_json(path, record)
                reset[path.stem] = 0
            except (OSError, ValueError, TypeError):
                continue
        return reset

    def effective_verification_projection(self, snapshot):
        from .acceptance import effective_projection
        return effective_projection(self, snapshot)

    def effective_verification(self, snapshot):
        return self.effective_verification_projection(snapshot)[0]

    def queue_identity_migration_status(self) -> dict:
        """Read-only, fail-closed progress for the per-project identity migration."""
        try:
            return self.kernel_queues.identity_migration_status()
        except (MizuError, OSError, ValueError, TypeError, RecursionError) as exc:
            reason = str(exc) if isinstance(exc, MizuError) else type(exc).__name__
            return {"status": "unavailable", "reason": reason[:256] or type(exc).__name__}

    def queue_status(self, migration: dict | None = None) -> dict:
        """Per declared queue sequence and due facts; never acknowledges."""
        store = self.kernel_queues
        migration = self.queue_identity_migration_status() if migration is None else migration
        migration_status = migration.get("status")
        result = {}
        for name, queue in self.config.queues.items():
            row = {"head": store._head(name)}
            if allows(queue.read, "operator"):
                if migration_status == "pending":
                    row.update(operator_due=None, operator_due_more=None,
                               operator_due_status="migration_pending")
                elif migration_status == "unavailable":
                    row.update(operator_due=None, operator_due_more=None,
                               operator_due_status="unavailable")
                else:
                    try:
                        facts = store.pending(name, "operator", newest=0)
                        row.update(operator_due=facts["count"], operator_due_more=facts["more"],
                                   operator_due_status="current")
                    except (MizuError, OSError, ValueError, TypeError) as exc:
                        detail = str(exc) if isinstance(exc, MizuError) else type(exc).__name__
                        row.update(operator_due=None, operator_due_more=None,
                                   operator_due_status="unavailable",
                                   operator_due_error=detail[:256] or type(exc).__name__)
            result[name] = row
        return result

    def work_order_status(self) -> dict:
        """Operator-readable freshness for the writer's explicit order.

        Never writes or refreshes the work-order plan, or changes scheduling.
        Fresh source projections retain their existing lock, recovery and
        pruning behavior. ``absent`` means no plan, ``current`` means the
        stored generation equals the present writer inputs, ``review_due``
        means inputs moved, and ``unavailable`` means corrupt/unsafe state or
        an uncomputable present (fail closed, never empty/current).
        """
        try:
            from . import work_order as _plan
            return _plan.status_for_project(self)
        except Exception:
            return {"status": "unavailable", "rev": None, "generation": None}

    def status(self) -> dict:
        from .admission import waiting as admission_waiting
        from .check_jobs import deferrals, outstanding
        from .selection import project_status
        from .run_health import finish_only_rates, observed_facts
        from . import scoped_pause as _scoped_pause
        snapshot = self.snapshots.get()
        from .acceptance import retained_projection
        retained = retained_projection(self, snapshot)
        budget = Budget(self.config.data / "budget", self.config.limits.daily_requests,
                        self.config.limits.retention_days,
                        self.config.limits.shared_daily_requests, self.config.timezone,
                        day_file_bytes=self.config.limits.budget_day_file_bytes).usage(self.name)
        progress = snapshot.get("progress")
        progress_count = progress.get("no_progress_count", 0) if isinstance(progress, dict) else 0
        progress_role = progress.get("role") if isinstance(progress, dict) else None
        recovery_threshold_due = no_progress_recovery_due(
            progress, snapshot["outcome"], self.config, progress_role)
        session_scope = session_persistence_scope(self.config, progress_role)
        recovery_status = ("not_due" if not recovery_threshold_due else
                           "due" if session_scope == "persistent" else
                           "not_applicable" if session_scope == "ephemeral" else
                           "conditional" if session_scope == "conditional" else "unknown")
        progress_disposition_value = progress_disposition(
            progress, snapshot["outcome"], self.config, progress_role)
        # Recorded-at-finish diagnostic: no live ledger read, so later work
        # creation, drops, or due transitions cannot retroactively mark the
        # old run idle. The observation was bound into the progress record
        # when this snapshot was created.
        idle_diagnostic = idle_with_open_work(snapshot, self.config, progress_role)
        try:
            self.work_items.require_native_writer()
        except Denied:
            # Even an unsafe marker freezes native work. Do not present it as current.
            work_status = {
                "native_source": {"status": "frozen"},
                "blocked_work": {"items": [], "total": None, "counts": None,
                                 "overflow_count": None, "truncated": None,
                                 "coverage_complete": False, "diagnostic": "native_frozen"},
                "work_order": {"status": "unavailable", "rev": None, "generation": None}}
        else:
            open_state = self.work_items.open_state_readonly(
                writer_roles=wait_writer_roles(self.config, self.roles))
            work_status = {"blocked_work": open_state["blocked_work"], "work_order": self.work_order_status()}
        try:
            scoped_pauses = [
                {**record, "ended": _scoped_pause.pause_ended(
                    record, current_time=now(), facts=observed_facts(self))}
                for record in _scoped_pause.read_pauses(self)]
            scoped_pause_unreadable = False
        except _scoped_pause.UnreadablePauseState:
            scoped_pauses = []
            scoped_pause_unreadable = True
        queue_migration = self.queue_identity_migration_status()
        return {"project": self.name, "control": self.control(), "snapshot": snapshot["id"],
                "code_digest": snapshot["code_digest"], "created_at": snapshot["created_at"],
                "outcome": snapshot["outcome"], "summary": snapshot["summary"],
                "verification": snapshot["verification"],
                "retained_verification": retained,
                "effective_verification": None,
                "effective_verification_diagnostic": {"status": "unassessed",
                                                     "reason": "read_only_status"},
                "state": snapshot["state"],
                "progress": {"status": "current" if progress is not None else "legacy",
                             "record": progress_projection(progress),
                             "disposition": progress_disposition_value,
                             "recovery": {"status": recovery_status,
                                          "threshold_due": recovery_threshold_due,
                                          "pending_work": recovery_threshold_due,
                                          "session_scope": session_scope,
                                          "no_progress_count": progress_count,
                                          "after": self.config.limits.no_progress_recovery_after}},
                "idle_with_open_work": idle_diagnostic,
                "finish_only_unit_rate": finish_only_rates(self),
                "goal_digest": snapshot.get("goal_digest"), "wake_at": snapshot.get("wake_at"),
                # A role the check queue holds now, with the bound that ends it.
                "check_waits": deferrals(self),
                "check_results": outstanding(self),
                # Active scoped pauses gate runs without touching control.paused,
                # so expose them with their opaque cause and end condition.
                "scoped_pause_unreadable": scoped_pause_unreadable,
                "scoped_pauses": scoped_pauses,
                # The roles waiting for an execution slot now, so a waiter is
                # distinguishable from a running role and from one that was
                # never admitted.
                "admission": admission_waiting(self.config, self.name),
                "selection": project_status(self.config, self),
                "health": {p.stem: read_json(p) for p in (self.root / "health").glob("*.json") if not p.is_symlink()},
                "active": {p.stem: read_json(p) for p in (self.root / "active").glob("*.json") if not p.is_symlink()},
                "queue_identity_migration": queue_migration,
                "queues": self.queue_status(migration=queue_migration),
                **work_status,
                "budget": {"used_requests": budget["used"], "limit_requests": budget["limit"],
                           "shared_used_requests": budget["shared_used"],
                           "shared_limit_requests": budget["shared_limit"],
                           "day": budget["day"], "bytes": budget["bytes"],
                           "reaped": budget["reaped"]}}


#: Maximum operator acceptance commands per project (each spawns a container).
MAX_VERIFY_COMMANDS = 32


def check_verify(value) -> tuple[str, ...]:
    """Validate acceptance commands: typed, counted, and TOML-safe."""
    commands = strings(value, "project.verify")
    if len(commands) > MAX_VERIFY_COMMANDS:
        raise ConfigError("project.verify holds too many commands")
    if any("\x00" in command or "\n" in command for command in commands):
        raise ConfigError("project.verify commands must not contain NUL or newlines")
    return commands


#: Maximum named recorded batches per project (operator-owned reusable batch definitions).
MAX_RECORDED_BATCHES = 32

#: Maximum commands per named recorded batch (matches the ordered-batch bound).
MAX_RECORDED_BATCH_COMMANDS = 32


def check_recorded_batches(value) -> dict[str, tuple[str, ...]]:
    """Validate operator-owned named custom batches: typed, counted, TOML-safe.

    The table maps lowercase identifiers (the existing ``ID`` convention) to
    nonempty ordered lists of 1-32 shell commands. Each command is nonblank,
    NUL-free, valid UTF-8 and at most ``SCRIPT_MAX`` UTF-8 bytes. Missing
    (``None``) means no named batches. Anything malformed fails closed with
    ``ConfigError``; the ``project.toml`` 64 KiB size bound is unchanged.
    """
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ConfigError("project.recorded_batches must be a table")
    if len(value) > MAX_RECORDED_BATCHES:
        raise ConfigError("project.recorded_batches holds too many definitions")
    batches: dict[str, tuple[str, ...]] = {}
    for name, commands in value.items():
        if not isinstance(name, str) or ID.fullmatch(name) is None:
            raise ConfigError("project.recorded_batches names must be lowercase identifiers")
        if not isinstance(commands, list) or not 1 <= len(commands) <= MAX_RECORDED_BATCH_COMMANDS:
            raise ConfigError(f"project.recorded_batches[{name}] must list 1-32 commands")
        normalized: list[str] = []
        for entry in commands:
            if not isinstance(entry, str):
                raise ConfigError(f"project.recorded_batches[{name}] commands must be strings")
            try:
                encoded = entry.encode("utf-8")
            except UnicodeEncodeError as exc:
                raise ConfigError(f"project.recorded_batches[{name}] commands must be valid UTF-8") from exc
            if "\x00" in entry or not entry.strip() or len(encoded) > SCRIPT_MAX:
                raise ConfigError(f"project.recorded_batches[{name}] commands must be nonblank within 64 KiB")
            normalized.append(entry)
        batches[name] = tuple(normalized)
    return batches


def check_project_settings(
        settings) -> tuple[list[str], tuple[str, ...], dict[str, tuple[str, ...]], dict | None]:
    """Validate the complete operator-owned project.toml schema in one place."""
    keys(settings, {"roles", "verify", "attributes", "recorded_batches", "vcs",
                    "ci_acceptance", "acceptance", *wait_resolutions.PROJECT_KEYS}, "project")
    from .selection import attributes
    attributes(settings.get("attributes", {}))
    roles = strings(settings.get("roles", []), "project.roles")
    wait_resolutions.validate(settings, roles)
    verify = check_verify(settings.get("verify", []))
    acceptance = settings.get("acceptance", {})
    keys(acceptance, {"allow_nonempty_cache"}, "project.acceptance")
    if type(acceptance.get("allow_nonempty_cache", False)) is not bool:
        raise ConfigError("project.acceptance.allow_nonempty_cache must be boolean")
    from .ci_acceptance import configured
    configured(settings, verify)
    recorded_batches = check_recorded_batches(settings.get("recorded_batches"))
    project_vcs = settings.get("vcs", {})
    keys(project_vcs, {"lineage_target"}, "project.vcs")
    lineage_target = (_lineage_target(project_vcs["lineage_target"], "project.vcs.lineage_target")
                      if "lineage_target" in project_vcs else None)
    return roles, verify, recorded_batches, lineage_target


def read_goal(path: Path, complaint: str, max_bytes: int) -> str:
    """Read a bounded operator goal file before validating its UTF-8 content."""
    message = complaint.format(max_bytes=max_bytes)
    try:
        oversized = path.stat().st_size > max_bytes
    except OSError:
        oversized = False
    if oversized:
        raise ConfigError(message)
    value = path.read_text(encoding="utf-8")
    if not value.strip() or len(value.encode("utf-8")) > max_bytes:
        raise ConfigError(message)
    return value


def git_env() -> dict[str, str]:
    # Refuse nested bare-repo discovery (GHSA-9ccr-r5hg-74gf): only
    # explicitly allowlisted bare repos are used. Highest precedence
    # over all config-file sources via GIT_CONFIG_* env.
    return environment(extra={"GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
                              "GIT_TERMINAL_PROMPT": "0",
                              "GIT_CONFIG_COUNT": "1",
                              "GIT_CONFIG_KEY_0": "safe.bareRepository",
                              "GIT_CONFIG_VALUE_0": "explicit"})


def _stopped_import(result, bound: int, label: str) -> str:
    """Describe a stopped local command without treating it as content."""
    if result.reason == "timeout":
        detail = (f"{label} stopped at the {bound}s time bound after "
                  f"{result.seconds:.1f}s (timeout)")
    else:
        detail = f"{label} stopped after {result.seconds:.1f}s ({result.reason})"
    note = stop_note(result)
    return detail + (f"; {note}" if note else "")


def _git_error(result, fallback: str) -> str:
    """Keep a bounded local-git detail for a real nonzero exit."""
    text = (result.stderr or result.stdout).strip()
    return text[-512:] if text else fallback


def config_managed_repo(workspace: Path, env: dict[str, str], policy: ProjectImport) -> None:
    for key, value in (("user.name", "Mizu"), ("user.email", "automation@localhost"),
                       ("core.hooksPath", os.devnull)):
        configured = run(["git", "-C", str(workspace), "config", key, value],
                         timeout=policy.local_timeout_seconds, maximum=8192, env=env)
        if configured.reason != "exited":
            raise Denied("Cannot configure managed repository: "
                         + _stopped_import(configured, policy.local_timeout_seconds, "git config"))
        if configured.exit_code != 0:
            raise Denied("Cannot configure managed repository: "
                         + _git_error(configured, f"git exited {configured.exit_code}"))


def _import_git_tree(source: Path, workspace: Path, env: dict[str, str],
                     policy: ProjectImport) -> None:
    """Clone a clean git tree without history leakage. Loud failure only."""
    if not shutil.which("git"):
        raise Denied("Git is required for git-tree import; make a separate plain-directory export first")
    status = run(["git", "-c", "safe.bareRepository=explicit", "-c", "core.fsmonitor=false",
                  "-c", f"core.hooksPath={os.devnull}",
                  "-C", str(source), "status", "--porcelain", "--untracked-files=all"],
                 # Only emptiness matters; truncation preserves truthiness.
                 timeout=policy.status_timeout_seconds, maximum=65536, env=env)
    if status.reason != "exited":
        # A stopped status check says nothing about the tree's content.
        raise Denied("Git import could not check the source tree: "
                     + _stopped_import(status, policy.status_timeout_seconds, "status check"))
    if status.exit_code != 0:
        # A real exit failure keeps the git diagnostic, not the dirty-tree text.
        raise Denied("Git import status check failed: "
                     + _git_error(status, f"git exited {status.exit_code}"))
    if status.stdout.strip():
        # An incomplete status output cannot prove the tree is clean.
        raise Denied("Git import requires a clean source tree; commit or make a separate plain-directory export first")
    result = run(["git", "-c", "safe.bareRepository=explicit", "-c", "core.fsmonitor=false",
                  "-c", f"core.hooksPath={os.devnull}",
                  "clone", "--no-local",
                  "--no-hardlinks", "--", str(source), str(workspace)],
                 timeout=policy.clone_timeout_seconds, maximum=1048576, env=env)
    if result.reason != "exited":
        raise Denied("Repository import stopped: "
                     + _stopped_import(result, policy.clone_timeout_seconds, "clone"))
    if result.exit_code != 0:
        raise Denied("Repository import failed: "
                     + _git_error(result, f"git exited {result.exit_code}"))
    removed = run(["git", "-C", str(workspace), "remote", "remove", "origin"],
                  timeout=policy.local_timeout_seconds, maximum=8192, env=env)
    if removed.reason != "exited":
        raise Denied("Cannot remove the imported origin remote: "
                     + _stopped_import(removed, policy.local_timeout_seconds, "remote removal"))
    if removed.exit_code != 0:
        raise Denied("Cannot remove the imported origin remote: "
                     + _git_error(removed, f"git exited {removed.exit_code}"))
    config_managed_repo(workspace, env, policy)


def _import_plain_directory(source: Path, workspace: Path, stage: Path, config: Config,
                            *, exclude_dirs: tuple[str, ...] = ()) -> None:
    """Copy only the visible snapshot, not caches or secrets."""
    temporary_store = open_store(stage, config)
    captured = temporary_store.capture_files(source, exclude_dirs=exclude_dirs)
    if captured["skipped"]:
        raise Denied("Plain-directory import contains unsupported links or special files: " + ", ".join(captured["skipped"][:10]))
    if captured.get("reserved"):
        raise Denied("Plain-directory import hit the reserved virtual-ref prefix refs/remotes/upstream/: "
                     + ", ".join(captured["reserved"][:10])
                     + "; remove the legacy subtree or relocate genuine files out of it first")
    temporary_store.materialize(captured, workspace)


@contextlib.contextmanager
def _import_source(config: Config, source: Path):
    """Fence managed source capture, without initializing delegation state.

    Inspect lexical and resolved paths: aliases into managed roots/workspaces
    (or escapes out of workspaces) must not bypass the fence. Collection-level
    imports are ambiguous and refused without traversing the collection.
    Only path metadata is inspected before workspace.lock; content inspection
    and capture stay inside it, ordered before the delegation store lock.
    """
    projects = (config.data / "projects").absolute()
    roots = set()
    try:
        base = projects.resolve()
        absolute = source.absolute()
        for prefix in (absolute, *absolute.parents):
            for path in (prefix, prefix.resolve()):
                for parent in (projects, base):
                    if path.is_relative_to(parent):
                        parts = path.relative_to(parent).parts
                        if len(parts) >= 2 and parts[1] == "workspace":
                            roots.add(base / parts[0])
        resolved = source.resolve()
        # Do not recursively discover projects or choose one lock for a whole
        # collection. Even an empty collection is not an external source.
        for path in (absolute, resolved):
            for parent in (projects, base):
                if parent.is_relative_to(path):
                    raise Denied("Ambiguous managed import source contains project collection")
        # Only an exact project-root source recursively contains workspace.
        # Do not classify unrelated subdirectories (for example snapshots)
        # merely because one of their ancestors is the project root.
        root_imports = set()
        for path in (absolute, resolved):
            for parent in (projects, base):
                if path.is_relative_to(parent):
                    parts = path.relative_to(parent).parts
                    if len(parts) == 1:
                        root_imports.add(base / parts[0])
        root_import = bool(root_imports)
        roots.update(root_imports)
    except (OSError, RuntimeError):
        raise Denied("Unreadable import source path") from None
    if not roots:
        yield resolved, ()
        return
    try:
        if len(roots) != 1:
            raise Denied("Ambiguous managed import source")
        root = roots.pop()
        workspace = root / "workspace"
        if not stat.S_ISDIR(root.lstat().st_mode):
            raise Denied("Unsafe managed import source")
        locks = root / "locks"
        if locks.is_symlink() or (locks.exists() and not stat.S_ISDIR(locks.lstat().st_mode)):
            raise Denied("Unsafe managed import locks")
        with lock(locks / "workspace.lock"):
            resolved = source.resolve()
            if (not stat.S_ISDIR(workspace.lstat().st_mode)
                    or not (resolved.is_relative_to(workspace)
                            or (root_import and resolved == root))):
                raise Denied("Unsafe managed import source")
            from .delegation_jobs import DelegationJobs
            DelegationJobs.guard(root)
            # A missing/unsafe initialization marker is unknown, not external.
            safe_read(root, "project.toml", 65536)
            # Internal locks are control state, not imported content. Never
            # reopen the held workspace lock during a project-root capture;
            # same-named directories inside actual source remain visible.
            yield resolved, ("locks",) if resolved == root else ()
    except (OSError, RuntimeError, LimitExceeded):
        raise Denied("Unreadable managed import source or reservation") from None


def _directory_identity(path: Path) -> tuple[int, int]:
    """Identify a real directory, including on platforms with reparse points.

    Zero/unavailable file IDs cannot bind a later path lookup, so fail closed.
    These lstat checks detect replacements between lifecycle steps; they are
    not an atomic rename/unlink primitive against hostile concurrent mutation.
    """
    try:
        info = path.lstat()
    except OSError as exc:
        raise Denied("Unsafe project publication directory") from exc
    device, file_id = getattr(info, "st_dev", None), getattr(info, "st_ino", None)
    if (not stat.S_ISDIR(info.st_mode) or getattr(info, "st_reparse_tag", 0)
            or getattr(info, "st_file_attributes", 0) & 0x400
            or type(device) is not int or device < 0
            or type(file_id) is not int or file_id <= 0):
        raise Denied("Unsafe project publication directory identity")
    return device, file_id


def _check_project_paths(identities: dict[Path, tuple[int, int]]) -> None:
    for path, identity in identities.items():
        if _directory_identity(path) != identity:
            raise Denied("Project publication directory identity changed")


def _discard_project_stage(stage: Path, identities: dict[Path, tuple[int, int]],
                           *, ignore_errors: bool = False) -> None:
    # Leave uncertain paths for operator recovery, never traverse a replacement.
    if stage not in identities:
        return
    try:
        _check_project_paths(identities)
    except Denied:
        return
    shutil.rmtree(stage, ignore_errors=ignore_errors)


def managed_projects(config: Config) -> list[Path]:
    """Managed project directories under the configured data directory."""
    directory = config.data / "projects"
    if not directory.is_dir() or directory.is_symlink():
        return []
    return sorted(path for path in directory.iterdir()
                  if not path.name.startswith(".") and path.is_dir() and not path.is_symlink())


def queue_identity_migration_report(config: Config | None, *, projects: list[Path] | None = None) -> dict:
    """Observe migration progress without opening Projects or taking project locks.

    Promotion can supply the inventory it already used for its stop checks.
    This report is advisory and uses only safe project names and queue facts.
    """
    if config is None:
        return {"status": "not_configured", "projects": {}}

    def real_directory(path: Path) -> bool:
        entry = path.lstat()
        return (stat.S_ISDIR(entry.st_mode)
                and not getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)

    try:
        if not all(real_directory(path) for path in (config.data, config.data / "projects")):
            return {"status": "unavailable", "projects": {}}
        if projects is None:
            projects = managed_projects(config)
    except FileNotFoundError:
        projects = []
    except OSError:
        return {"status": "unavailable", "projects": {}}

    states = {}
    for root in projects:
        if not ID.fullmatch(root.name):
            continue
        try:
            if real_directory(root):
                states[root.name] = QueueStore(root, config.queues).identity_migration_status()
        except (MizuError, OSError, ValueError, TypeError, RecursionError):
            states[root.name] = {"status": "unavailable", "progress": None}
    return {"status": "available", "projects": states}


def _project_root(config: Config, name: str, smoke_root: Path | None) -> Path:
    if smoke_root is None:
        return config.data / "projects" / name
    if name != smoke_root.name:
        raise Denied("Smoke project name must match its isolated root")
    from .smoke_retention import scratch_root
    scratch_root(config.data, name.removeprefix("smoke-"), smoke_root)
    return smoke_root


def _project_parents(config: Config, smoke_root: Path | None = None) -> tuple[Path, Path, dict[Path, tuple[int, int]]]:
    """Prepare and bind isolated staging and active publication directories."""
    data = smoke_root.parent.parent if smoke_root is not None else config.data
    parent = data / "projects"
    staging = data / "staging" / "projects"
    identities = {}
    for path in (data, parent, staging.parent, staging):
        try:
            mkdir(path)
        except OSError as exc:
            raise Denied("Unsafe project publication directory") from exc
        identities[path] = _directory_identity(path)
    if identities[parent][0] != identities[staging][0]:
        raise Denied("Project staging and destination must share a filesystem")
    _check_project_paths(identities)
    return parent, staging, identities


def initialize(config: Config, name: str, source: Path, goal_file: Path,
               roles: list[str], verification: list[str], *, armed: bool = False,
               _smoke_root: Path | None = None) -> Project:
    """Initialize normally, or isolate only the internal smoke project's files.

    The smoke override accepts only the ID-bound validation scratch layout;
    Config.data (including shared spend admission and host state) stays intact.
    """
    identifier(name)
    destination = _project_root(config, name, _smoke_root)
    with _import_source(config, source) as (source, exclude_dirs):
        goal_file = goal_file.resolve()
        if not source.is_dir() or not goal_file.is_file():
            raise ConfigError("Source directory and goal file must exist")
        goal = read_goal(
            goal_file, "Goal must be nonempty and at most {max_bytes} bytes",
            config.limits.project_goal_bytes)
        if not roles or any(role not in config.roles for role in roles):
            raise ConfigError("Choose existing roles")
        check_verify(verification)
        parent, staging, identities = _project_parents(config, _smoke_root)
        with lock(config.data / "locks" / f"init-{name}.lock", blocking=False):
            if destination.exists():
                raise Denied("Project already exists; initialization never overwrites it")
            _check_project_paths(identities)
            stage = Path(tempfile.mkdtemp(prefix=".init-", dir=staging))
            try:
                identities[stage] = _directory_identity(stage)
                _check_project_paths(identities)
                env = git_env()
                if (source / ".git").exists():
                    _import_git_tree(source, stage / "workspace", env, config.project_import)
                else:
                    _import_plain_directory(source, stage / "workspace", stage, config,
                                            exclude_dirs=exclude_dirs)
                atomic_write(stage / "PROJECT.md", goal.encode())
                text = f"roles = {json.dumps(roles)}\nverify = {json.dumps(verification)}\n"
                atomic_write(stage / "project.toml", text.encode())
                write_json(stage / "control.json", {"armed": armed, "paused": not armed,
                                                    "draining": False,
                                                    "wake_generation": uuid.uuid4().hex, "updated_at": now(),
                                                    "reason": "Operator initialized armed" if armed else "Initialized unarmed; operator arm required"})
                mkdir(stage / "spool" / "editor")
                atomic_write(stage / "spool/editor/.mizu-outbox", b"Mizu Editor outbox\n")
                store = open_store(stage, config)
                captured = store.capture_files(stage / "workspace")
                initial = store.create(captured, goal=goal, state="Initialized; no autonomous work has run.",
                                       run=None, outcome="wait", summary="Project initialized, unarmed.")
                store.publish(initial)
                _check_project_paths(identities)
                os.rename(stage, destination)
                sync_dir(staging)
                sync_dir(parent)
            except BaseException:
                _discard_project_stage(stage, identities, ignore_errors=True)
                raise
        return Project(config, name, _smoke_root=_smoke_root)
