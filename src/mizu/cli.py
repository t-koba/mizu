"""The CLI is the human control plane. JSON goes to stdout; errors to stderr.
One-shot commands print a single JSON document; daemon streams JSON Lines."""
from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
import uuid
from pathlib import Path

from . import __version__
from . import platform as _platform
from .config import load
from .errors import ConfigError, Denied, MizuError
from .fs import atomic_write, mkdir, lock

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CLOSED_ROWS = 10


def _configuration_commands(sub) -> None:
    configure = sub.add_parser("configure", help="Create a private configuration without overwriting existing files")
    configure.add_argument("--pi-command-json", default=None, help="Pi argv as a JSON string array")
    initialize = sub.add_parser("init", help="Import a source tree into a managed project (unarmed unless --armed)")
    initialize.add_argument("project", help="New project name")
    initialize.add_argument("--source", type=Path, required=True, help="Clean source directory or git tree")
    initialize.add_argument("--goal", type=Path, required=True, help="Goal Markdown file")
    # No role-name assumption: omitted --roles resolves to the single
    # configured role, else requires explicit.
    initialize.add_argument("--roles", default=None, help="Comma-separated configured roles (default: single configured role, else required)")
    initialize.add_argument("--armed", action="store_true",
                            help="Start armed (operator has reviewed the source at init time)")
    initialize.add_argument("--verify", action="append", default=[], help="Operator-owned acceptance command; repeatable")
    ci = sub.add_parser("ci-acceptance", help="Retain exact trusted CI proof under operator equivalence policy")
    ci.add_argument("project")
    ci.add_argument("--snapshot", required=True)
    ci.add_argument("--publication-id", required=True)
    ci.add_argument("--run", required=True)
    ci.add_argument("--attempt", type=int, required=True)
    explain = sub.add_parser("explain", help="Show bounded recorded evidence for one project role; not a scheduler verdict")
    explain.add_argument("project", help="Managed project name")
    explain.add_argument("--role", default=None, help="Enabled project role (default: only project role, else required)")


def _project_commands(sub) -> None:
    for name in ("status", "arm", "pause", "resume", "wake", "disarm", "drain"):
        p = sub.add_parser(name, help={"status": "Show control, snapshot, budget and health",
                                       "arm": "Arm after reviewing configuration",
                                       "pause": "Pause without disarming",
                                       "resume": "Resume scheduling without an extra operator wake",
                                       "wake": "Explicitly request another operator wake",
                                       "disarm": "Disarm and pause",
                                       "drain": "Stop new runs; persistent units wrap up at safe boundaries when enabled"}[name])
        p.add_argument("project", help="Managed project name")
    for name in ("run", "daemon", "cleanup"):
        p = sub.add_parser(name, help={"run": "Run one work unit (single JSON to stdout; --service logs one line per unit)",
                                       "daemon": "Poll and run; JSON Lines for events, one line per unit",
                                       "cleanup": "Remove leftover labelled containers; a running role's are left alone"}[name])
        p.add_argument("project", help="Managed project name")
        # No role-name assumption: omitted --role resolves to the single
        # configured role, else requires explicit.
        p.add_argument("--role", default=None, help="Configured role (default: single configured role, else required)")
        if name == "run":
            p.add_argument("--attributes", type=Path, help="Operator JSON attributes for this execution")
            p.add_argument("--event", action="store_true",
                           help="Event-triggered dispatch: exit without model use unless a queue message, event or wait is due")
            p.add_argument("--wake-rule-only", action="store_true", help=argparse.SUPPRESS)
            p.add_argument("--service", action="store_true",
                           help="Service-managed invocation: log one identity/outcome line per unit instead of the result document")
    p = sub.add_parser("check-jobs", help="Execute a bounded batch of frozen-input sandbox checks; no model")
    p.add_argument("project")
    p.add_argument("--recover", action="store_true", help="Recover quarantined compute slots only after container cleanup")


def _session_commands(sub) -> None:
    p = sub.add_parser("session", help="Manage persistent engine sessions; no inference")
    session = p.add_subparsers(dest="session_command", required=True)
    p = session.add_parser("reset", help="Delete one role's persistent sessions and durable stores for a fresh conversation")
    p.add_argument("project", help="Managed project name")
    p.add_argument("--role", required=True, help="Configured role whose sessions reset")
    p = sub.add_parser("selection", help="Preview selection or manage operator observations; no inference")
    selection = p.add_subparsers(dest="selection_command", required=True)
    p = selection.add_parser("preview")
    p.add_argument("project")
    p.add_argument("--role")
    p.add_argument("--attributes", type=Path)
    p = selection.add_parser("observe")
    p.add_argument("--file", type=Path, required=True, help="Observation JSON file, or - for stdin")
    selection.add_parser("status")
    p = selection.add_parser("delete")
    p.add_argument("group")


def _probe_commands(sub) -> None:
    p = sub.add_parser("model-catalog", help="Inspect a configured provider catalog; no inference")
    p.add_argument("--profile", required=True)
    p.add_argument("--refresh", action="store_true", help="Explicitly permit this provider's network listing hook")
    p = sub.add_parser("doctor", help="Check platform, versions, isolation prerequisites and budget file")
    p.add_argument("--sandbox", action="store_true", help="Actually execute the rootless isolation smoke")
    p.add_argument("--sandbox-image", default=None, help="Ephemeral candidate image for this check only; never writes config")
    p = sub.add_parser("smoke-retention", help="Preview or apply shared smoke evidence expiry (no project)")
    group = p.add_mutually_exclusive_group()
    group.add_argument("--apply", action="store_true", help="Recompute and retire expired unpinned pairs")
    group.add_argument("--set-days", type=int, help="Set shared retention days (0 keeps indefinitely; default 31)")
    p = sub.add_parser("smoke", help="Paid read-only live probe; never touches a real project")
    p.add_argument("--live", action="store_true", required=True, help="Explicit consent to a paid, read-only Pi/provider probe")
    p.add_argument("--profile", help="Model profile for the probe")
    p.add_argument("--role", default=None, help="Read-only probe role (default: configured consult_role, else single configured role, else required)")


def _host_commands(sub) -> None:
    p = sub.add_parser("publisher-record", help="Trusted host publisher terminal record; no model writer")
    p.add_argument("project")
    p.add_argument("--kind", required=True)
    p.add_argument("--subject", required=True, help="Exact snapshot subject as JSON")
    p.add_argument("--payload", required=True, help="Declared bounded payload as JSON")
    p = sub.add_parser("queue", help="Write, read or inspect declared queue messages as operator or host",
                       usage="mizu queue PROJECT write QUEUE --body JSON|- [--id ID] [--ref ID ...] [--deliver-at ISO] [--replaces ID] [--host]\n"
                             "       mizu queue PROJECT read QUEUE [--cursor SEQ] [--limit N] [--host]\n"
                             "       mizu queue PROJECT message ID [--host]\n"
                             "       mizu queue PROJECT refs ID --direction in|out [--cursor ID] [--limit N] [--host]")
    p.add_argument("project", help="Managed project name")
    qsub = p.add_subparsers(dest="queue_command", required=True)
    q = qsub.add_parser("write", help="Append one message")
    q.add_argument("queue")
    q.add_argument("--body", required=True, help="JSON object body; '-' reads it from stdin")
    q.add_argument("--id", default=None, help="Message id (32 hex) for idempotent retries")
    q.add_argument("--ref", action="append", default=None, help="Id of an earlier message this one refers to")
    q.add_argument("--deliver-at", default=None, help="Aware ISO time before which the message is not delivered")
    q.add_argument("--replaces", default=None, help="Id of your own earlier message in this queue that this one rewrites or withdraws")
    q = qsub.add_parser("read", help="Read due messages undelivered to the principal, or page from --cursor")
    q.add_argument("queue")
    q.add_argument("--cursor", type=int, default=None, help="Page after this sequence; returned rows are recorded delivered")
    q.add_argument("--limit", type=int, default=None, help="Messages per page (1-512; default 64)")
    q = qsub.add_parser("message", help="Read one message by id")
    q.add_argument("id")
    q = qsub.add_parser("refs", help="List messages referring to an id (in) or that it refers to (out)")
    q.add_argument("id")
    q.add_argument("--direction", required=True, choices=("in", "out"))
    q.add_argument("--cursor", default=None, help="Continue after this message id")
    q.add_argument("--limit", type=int, default=None, help="Messages per page (1-512; default 64)")
    for q in qsub.choices.values():
        q.add_argument("--host", action="store_true", help="Act as the host principal instead of operator")
    p = sub.add_parser("observe", help="Invoke one configured observation driver; append to its declared queue",
                       usage="mizu observe PROJECT DRIVER --request JSON|-")
    p.add_argument("project", help="Managed project name")
    p.add_argument("driver", help="Configured driver name")
    p.add_argument("--request", required=True, help="JSON object request; '-' reads it from stdin")


def _record_commands(sub) -> None:
    p = sub.add_parser("publication", help="Record or list durable publication evidence")
    publication = p.add_subparsers(dest="publication_command", required=True)
    record = publication.add_parser("record", help="Record an operator-run publication receipt; create-only and idempotent")
    record.add_argument("project", help="Managed project name")
    record.add_argument("--branch", required=True, help="Published branch name")
    record.add_argument("--published-sha", required=True, help="Published commit SHA (40 or 64 hex)")
    record.add_argument("--code-digest", required=True, help="Approved whole-capture code digest, not the filtered Git tree digest (64 hex)")
    record.add_argument("--snapshot-id", help="Exact stored snapshot ID matching the whole-capture digest (64 hex)")
    record.add_argument("--projection-schema", required=True, type=int, help="Public-source projection schema (1)")
    record.add_argument("--projection-algorithm", required=True, help="Public-source projection algorithm (mizu-public-source-v1)")
    record.add_argument("--projection-digest", required=True, help="Curated public-source manifest digest (64 hex)")
    record.add_argument("--approval", required=True, help="Operator approval reference")
    record.add_argument("--source-commit", default=None, help="Source commit of the published tree (40 or 64 hex)")
    record.add_argument("--run", default=None, help="Optional publisher run reference")
    record.add_argument("--lineage", default=None, help="Optional lineage observation as JSON (bounded, validated against published SHA)")
    line = record.add_mutually_exclusive_group(required=True)
    line.add_argument("--contains-publication", default=None,
                      help="Publication ID of the branch's previous head this publication contains (64 hex)")
    line.add_argument("--line-start", action="store_true",
                      help="Assert that this publication starts a new line (the branch was rewritten or has no earlier head)")
    listing = publication.add_parser("list", help="List recorded publication receipts; read-only")
    listing.add_argument("project", help="Managed project name")
    listing.add_argument("--code-digest", default=None, help="Filter by exact code digest (64 hex)")
    listing.add_argument("--branch", default=None, help="Filter by exact branch name")
    listing.add_argument("--published-sha", default=None, help="Filter by exact published SHA (40 or 64 hex)")
    listing.add_argument("--cursor", default=None, help="Opaque page continuation from a previous call")
    complete = publication.add_parser(
        "complete-lines",
        help="Assert each retained receipt's place on its branch line from commit ancestry; report-only unless --apply")
    complete.add_argument("project", help="Managed project name")
    complete.add_argument("--repository", required=True,
                          help="Git repository holding the published commits (ancestry is read there)")
    complete.add_argument("--apply", action="store_true",
                          help="Write the completed receipts and rebuild the key inventory under the publication lock")
    p = sub.add_parser("work-items", help="Inspect work items or open one blocked item as the operator",
                       usage="mizu work-items PROJECT [inventory options]\n"
                             "       mizu work-items open PROJECT ID --expected-rev N --reason TEXT")
    p.add_argument("project", help="Managed project name")
    p.add_argument("open_project", nargs="?", metavar="PROJECT", help="Managed project for open")
    p.add_argument("item_id", nargs="?", metavar="ID", help="Exact work-item ID for open")
    p.add_argument("--limit", type=int, help="Items per inventory page (1-100; default: 25)")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--cursor", default=None, help="Opaque open page continuation from a previous call")
    mode.add_argument("--wait-results", metavar="ID", help="Inspect a worker wait without recording delivery")
    mode.add_argument("--changes", action="store_true", help="Start a bounded current-projection change scan")
    mode.add_argument("--change-cursor", default=None, help="Resume or poll from an opaque change cursor")
    p.add_argument("--closed", type=int, default=None,
                   help=f"Closed page size (1-100; default: {DEFAULT_CLOSED_ROWS}; zero for count without cursor)")
    p.add_argument("--closed-cursor", metavar="TOKEN",
                   help="Page closed inventory (empty token starts; use next_cursor to continue)")
    p.add_argument("--audit", action="store_true",
                   help="Under the record lock, replay every work-item history with full validation and compare it with the current-state index")
    p.add_argument("--repair", action="store_true",
                   help="With --audit, rebuild the current-state index from the history when they diverge")
    opening = p.add_argument_group("open options")
    opening.add_argument("--reason", help="Required nonblank reason (1-4000 characters); preserved verbatim")
    opening.add_argument("--expected-rev", type=int, metavar="N", help="Required current revision of the item")


def _editor_commands(sub) -> None:
    p = sub.add_parser("editor", help="Export a capsule or serve the Editor MCP")
    esub = p.add_subparsers(dest="editor_command", required=True)
    p = esub.add_parser("export", help="Export an immutable Editor capsule")
    p.add_argument("project", help="Managed project name")
    p.add_argument("destination", type=Path, help="New bundle directory")
    p = esub.add_parser("mcp", help="Serve the capsule MCP over stdio")
    p.add_argument("--bundle", required=True, type=Path, help="Exported bundle directory")
    p.add_argument("--outbox", required=True, type=Path, help="Separate outbox directory")
    p = sub.add_parser("service", help="Render service definitions for this platform (systemd/launchd/Task Scheduler); nothing is started")
    p.add_argument("project", help="Managed project name")
    p.add_argument("--directory", type=Path, help="Unit output directory")
    p.add_argument("--executable", type=Path, default=Path(sys.argv[0]).resolve(), help="mizu executable")
    p = sub.add_parser("report", help="Materialize the latest recorded snapshot as a static artifact; no LLM required")
    p.add_argument("project", help="Managed project name")
    p = sub.add_parser("usage", help="Summarize provider-reported token facts from completed runs; no LLM required")
    p.add_argument("project", help="Managed project name")
    p.add_argument("--cache-evidence", action="store_true", help="Host-only bounded scheduler evidence aggregate (no rows)")


def _storage_commands(sub) -> None:
    p = sub.add_parser("backup", help="Write a paused checkpoint archive outside the tree")
    p.add_argument("project", help="Managed project name")
    p.add_argument("destination", type=Path, help="New archive file")
    p.add_argument("--verify", action="store_true",
                    help="Re-list archive members and report count versus the default restore limit")
    p = sub.add_parser("restore", help="Restore a private checkpoint into a new, unarmed project")
    p.add_argument("project", help="New project name")
    p.add_argument("--archive", type=Path, required=True, help="Backup archive")
    p.add_argument("--max-bytes", type=int, default=1073741824, help="Restore byte limit")
    from .storage import DEFAULT_RESTORE_MEMBER_COUNT
    p.add_argument("--max-members", type=int, default=DEFAULT_RESTORE_MEMBER_COUNT,
                   help=f"Restore archive-member limit (default: {DEFAULT_RESTORE_MEMBER_COUNT})")
    p = sub.add_parser("storage", help="Report snapshot/object retention accounting; dry-run preview unless --apply")
    p.add_argument("project", help="Managed project name")
    p.add_argument("--apply", action="store_true", help="Remove unreferenced manifests and orphan objects under quiescence")
    p = sub.add_parser("prune", help="Preview (or apply) retention of completed runs, inputs, artifacts, logs and web cache")
    p.add_argument("project", help="Managed project name")
    p.add_argument("--apply", action="store_true", help="Actually remove candidates")
    from .storage import DEFAULT_KEEP_ARTIFACTS
    p.add_argument("--keep-artifacts", type=int, default=DEFAULT_KEEP_ARTIFACTS,
                   help="Keep this many recent published artifacts")
    p = sub.add_parser("budget", help="Show per-project and shared day request budget usage")
    p.add_argument("project", help="Managed project name")


def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(prog="mizu", description="Small mechanisms. Explicit policies. Autonomous work.")
    cli.add_argument("--version", action="version", version="mizu " + __version__)
    cli.add_argument("--config", type=Path, default=_platform.default_config_file(), help="Private config file (default: platform config dir)")
    sub = cli.add_subparsers(dest="command", required=True)
    _configuration_commands(sub)
    _project_commands(sub)
    _session_commands(sub)
    _probe_commands(sub)
    _host_commands(sub)
    _record_commands(sub)
    _editor_commands(sub)
    _storage_commands(sub)
    return cli


def configure(file: Path, pi_command: str | None) -> dict:
    file = file.expanduser().resolve()
    if file.exists():
        return {"config": str(file), "status": "unchanged", "note": "Existing settings and policies are never overwritten"}
    mkdir(file.parent)
    from mizu_development.deployment import observations
    text = (ROOT / "config/config.example.toml").read_text(encoding="utf-8")
    if pi_command:
        argv = json.loads(pi_command)
        if not isinstance(argv, list) or not argv or any(not isinstance(v, str) or not v for v in argv):
            raise ConfigError("--pi-command-json must be a nonempty string array")
        text = text.replace('command = ["node"]', "command = " + json.dumps(argv))
    for policy in sorted((ROOT / "policies").glob("*.md")):
        target = file.parent / "policies" / policy.name
        if not target.exists():
            atomic_write(target, policy.read_bytes(), exclusive=True)
    text = observations(ROOT, file.parent, text)
    atomic_write(file, text.encode(), exclusive=True)
    credentials = file.parent / "credentials.env"
    if not credentials.exists():
        atomic_write(credentials, b"# Literal KEY=value entries; no shell expansion. Mode 0600. Never commit this file.\n", exclusive=True)
    return {"config": str(file), "status": "created", "armed": False, "daily_requests": 0}


def _resolve_role(config, preferred: str | None, *, probe: bool = False) -> str:
    """Resolve an omitted --role without naming any role.

    Single-role configurations default to that configured role; otherwise
    --role is required. The read-only smoke probe also honors the configured
    consult_role before the single-role fallback. Role names stay
    configuration, not a class hierarchy.
    """
    if preferred:
        return preferred
    if probe:
        consult = getattr(config, "consult_role", "")
        if consult:
            return consult
    if len(config.roles) == 1:
        return next(iter(config.roles))
    raise ConfigError("Specify --role explicitly: no single configured role to default to")


def _cmd_status(config, project, args):
    return project.status()


def _cmd_arm(config, project, args):
    if config.limits.daily_requests <= 0:
        raise ConfigError("Set a positive daily_requests limit before arming")
    from .selection import role_profiles
    for name in project.roles:
        for profile in role_profiles(config, config.roles[name]):
            config.model(profile)
    return project.set_control(armed=True, paused=False, draining=False, reason="Operator armed", wake_generation=uuid.uuid4().hex)


def _cmd_disarm(config, project, args):
    return project.set_control(armed=False, paused=True, reason="Operator disarmed")


def _cmd_pause(config, project, args):
    return project.set_control(paused=True, reason="Operator paused")


def _cmd_drain(config, project, args):
    return project.set_control(draining=True, reason="Operator requested project drain")


def _cmd_resume(config, project, args):
    if not project.control().get("armed"):
        raise Denied("Project is unarmed; use arm after reviewing its configuration")
    project.reset_health()
    # Resume is the generic operator control: clear every scoped pause without
    # reading its opaque cause, including an unreadable store that automatic
    # retirement and failed writers must leave alone.
    from .scoped_pause import clear_pauses
    clear_pauses(project)
    return project.set_control(paused=False, draining=False, reason="Operator resumed")


def _cmd_wake(config, project, args):
    return project.set_control(wake_generation=uuid.uuid4().hex, reason="Operator requested another work unit")


def _cmd_run(config, project, args):
    if _platform.is_root():
        raise Denied("Never run agents as root")
    from .runtime import Engine, run_log_line
    role = _resolve_role(config, args.role)
    stop = threading.Event()
    watched = [sig for sig in (getattr(signal, "SIGTERM", None), getattr(signal, "SIGINT", None)) if sig is not None]
    previous = {sig: signal.signal(sig, lambda s, f: stop.set()) for sig in watched}
    try:
        # One-shot dispatch (the unit platform schedulers invoke for
        # interval/calendar roles) follows the configured admission wait,
        # independently of provider recovery; the daemon keeps its
        # own defer-and-repoll loop and never waits here.
        event_trigger = getattr(args, "event", False)
        event_rule_only = getattr(args, "wake_rule_only", False)
        if event_rule_only and not event_trigger:
            raise Denied("--wake-rule-only requires --event")
        result = Engine(config, stop=stop).run(
            project, role, attributes=_attribute_input(getattr(args, "attributes", None)),
            retry_busy=True, event_trigger=event_trigger, event_rule_only=event_rule_only)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    if not getattr(args, "service", False):
        return result
    # A service-managed invocation has no caller reading the document, and the
    # run record already holds it: log one line per unit, and nothing when an
    # event admitted none (the daemon is silent on idle iterations too).
    if not result.get("skipped"):
        print(run_log_line(role, result), flush=True)
    return None


def _cmd_daemon(config, project, args):
    if _platform.is_root():
        raise Denied("Never run agents as root")
    from .runtime import daemon
    daemon(config, project.name, _resolve_role(config, args.role))
    return None


def _cmd_cleanup(config, project, args):
    from .sandbox import cleanup
    return cleanup(config, project.root, args.role)



def _cmd_editor_export(config, project, args):
    from .editor import export
    with lock(project.root / "locks/publication.lock", blocking=False):
        return export(project, args.destination, config.editor)


def _cmd_service(config, project, args):
    from .services import install
    return install(config, project, args.executable, args.directory)


def _cmd_report(config, project, args):
    from .report import publish
    with lock(project.root / "locks/publication.lock", blocking=False):
        return publish(project, project.snapshots.get(), None, run_id=None)


def _cmd_usage(config, project, args):
    from .usage import summarize
    return summarize(project)


def _cmd_backup(config, project, args):
    from .storage import backup
    return backup(project, args.destination, verify=args.verify)


def _cmd_prune(config, project, args):
    from .storage import prune
    return prune(project, apply=args.apply, keep_artifacts=args.keep_artifacts)



def _cmd_storage(config, project, args):
    from .storage import audit, reclaim
    if getattr(args, "apply", False):
        return reclaim(project, apply=True)
    return audit(project)



def _cmd_publication_record(config, project, args):
    """Record one operator-run publication as a durable receipt.

    Schema: the schema-3 receipt, with required whole-capture and versioned
    public-source projection identities, schema 4 with lineage, or schema 5
    when ``--snapshot-id`` binds a stored manifest to the whole-capture digest.
    The write is create-only: an identical request replays the stored record,
    and a conflicting one (including a differing lineage) is refused. A bound
    receipt can wake the exact snapshot's author with a ``published`` held
    fact. This is best effort and replay does not duplicate a retained fact.
    The command infers no snapshot or author from an unbound receipt. A bounded
    ``--lineage`` JSON value is validated against the published SHA and bound
    to the configured project.toml `[vcs.lineage_target]`; without that target
    the command refuses lineage rather than recording an unbound fact. Lineage
    never enters the publication ID and a receipt without lineage stays
    unknown. Trust: the operator asserts the
    published SHA and approval reference; the product never infers them or
    ancestry from a branch head. Failure: ``Denied`` for invalid input or
    a conflicting receipt.
    """
    from mizu_development import author_notices
    from .errors import LimitExceeded
    from .fs import loads_finite
    from .publication import LINEAGE_JSON_BYTES, Publication
    lineage_value = None
    if args.lineage is not None:
        raw = args.lineage
        if not isinstance(raw, str):
            raise Denied("Invalid lineage observation for external publication")
        try:
            encoded = raw.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise Denied("Invalid lineage observation for external publication") from exc
        if len(encoded) > LINEAGE_JSON_BYTES:
            raise Denied("Invalid lineage observation for external publication")
        try:
            lineage_value = loads_finite(encoded)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise Denied("Invalid lineage observation for external publication") from exc
    receipt = Publication.record_external(
        project.root, branch=args.branch, published_sha=args.published_sha,
        code_digest=args.code_digest, approval=args.approval,
        source_commit=args.source_commit, run=args.run,
        snapshot_id=args.snapshot_id, snapshots=project.snapshots,
        projection={"schema": args.projection_schema, "algorithm": args.projection_algorithm,
                    "digest": args.projection_digest},
        lineage=lineage_value, lineage_target=project.lineage_target, queues=config.queues,
        branch_parent=None if args.line_start else args.contains_publication,
        policy=config.publication_evidence)
    snapshot_id = receipt.get("snapshot_id")
    if snapshot_id is None:
        return receipt
    try:
        snapshot = project.snapshots.get(snapshot_id)
    except (OSError, Denied, LimitExceeded, ValueError, TypeError, RecursionError):
        # An unavailable snapshot must not turn a durable write into a failure.
        return receipt
    if snapshot["id"] == snapshot_id and snapshot["code_digest"] == receipt["code_digest"]:
        publication_id = receipt["publication_id"]
        author_notices.emit_snapshot_fact(project, snapshot, "published", publication_id)
    return receipt


def _cmd_publication_list(config, project, args):
    """List the recorded publication receipts of one project.

    Schema: one bounded page, ``{"publications": [...], "total": int,
    "truncated": bool, "scan_stopped": bool, "next_cursor": str | None}``,
    with publication ID, operation, branch, published SHA, code digest,
    approval and the optional source commit and run reference. Receipts are
    newest first; pass the returned ``next_cursor`` as ``--cursor`` to reach
    the remaining pages, and ``next_cursor`` is null on the final page.
    ``total`` counts all matches across pages and is a lower bound when
    ``scan_stopped`` is true, so an empty page never claims that no receipt
    exists. ``truncated`` says whether more matches follow this page. Filters
    are exact matches on code digest, branch or published SHA. Failure:
    ``Denied`` on invalid filters or cursor; unreadable records are skipped,
    never listed unvalidated.
    """
    from .publication import Publication
    return Publication.list_receipts(
        project.root, code_digest=args.code_digest, branch=args.branch,
        published_sha=args.published_sha, cursor=args.cursor,
        policy=config.publication_evidence)


def _cmd_publication_complete_lines(config, project, args):
    """Assert each retained receipt's branch line from commit ancestry, once.

    Schema: ``{"branches": [{"branch", "receipts", "completed", "asserted",
    "line_starts", "stopped"?}],
    "undecided": [{"publication_id", "previous", "reason"}],
    "conflicts": [{"publication_id", "reason", ...}], "applied": bool}``. For
    each branch the receipts are visited in recorded order; the later
    publication records the earlier one as ``branch_parent`` only when ``git
    merge-base --is-ancestor`` says it contains it, otherwise it records a line
    start. An order that ancestry proves inverted is reported and stops the
    branch. Existing assertions are never changed; an inconsistent one is
    reported without blocking. Without ``--apply`` nothing is written. With
    it, undecided pairs refuse the write before anything changes, and the key
    inventory is rebuilt afterwards. Failure: ``Denied`` for an incomplete
    inventory, an unreadable receipt or undecided ancestry on apply.
    """
    from .publication import Publication
    return Publication.complete_lines(
        project.root, args.repository, apply=args.apply,
        policy=config.publication_evidence)


def _cmd_work_items(config, project, args):
    """Inventory or incremental current records, read-only.

    Change mode returns only the history-sequence change page; it never
    computes inventory totals or live waits.

    Schema: ``open`` and ``closed`` bounded pages. The open page keeps the
    exact ``page_open`` ordering, cursor and overflow fields. Closed items
    are newest first, grouped by status only in cursor mode.
    The project must already be opened read-only. Terminal delivery now
    arrives through generic work-notice queues; per-role progress and
    acknowledgement reporting lives in standalone userland tooling.
    """
    from mizu_development.work_queue_store import QueueWorkStore
    store = QueueWorkStore(project)
    page_size = {"limit": args.limit} if args.limit is not None else {}
    if args.changes or args.change_cursor is not None:
        from mizu_development import work_changes
        return work_changes.page(store, cursor=args.change_cursor, **page_size)
    from mizu_development import closed_pages
    open_page = store.page_open(
        cursor=args.cursor, limit=args.limit if args.limit is not None else 25)
    limit = args.closed if args.closed is not None else DEFAULT_CLOSED_ROWS
    closed = (closed_pages.page(store, cursor=args.closed_cursor or None, limit=limit)
              if args.closed_cursor is not None else closed_pages.page_readonly(store, limit=limit))
    return {"open": open_page, "closed": closed}


def _cmd_queue(project, args):
    """Operator or host access to declared queues; returns the kernel's JSON result.

    The principal is ``operator``, or ``host`` with ``--host``; the queue
    declaration decides what it may write and read. A read delivers the
    returned messages to that principal; ``--cursor SEQ`` pages history from
    SEQ and the rows it returns are recorded delivered too. ``head`` is the
    last sequence.
    """
    from .fs import loads_finite
    store = project.kernel_queues
    actor = "host" if args.host else "operator"
    command = args.queue_command
    if command == "write":
        raw = sys.stdin.read(4 * 1024 * 1024 + 1) if args.body == "-" else args.body
        try:
            body = loads_finite(raw.encode("utf-8"))
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise ConfigError("--body must be a JSON object") from exc
        return store.append(args.queue, body, actor, refs=args.ref,
                            deliver_at=args.deliver_at, id=args.id, replaces=args.replaces)
    if command == "read":
        options = {"cursor": args.cursor}
        if args.limit is not None:
            options["limit"] = args.limit
        return store.read(args.queue, actor, unit="cli", **options)
    if command == "message":
        return store.message(args.id, actor, unit="cli")
    options = {"cursor": args.cursor}
    if args.limit is not None:
        options["limit"] = args.limit
    return store.refs(args.id, "to" if args.direction == "in" else "from", actor, **options)


def _cmd_observe(config, project, args):
    """Invoke one declared driver as the host and return the append receipt."""
    from .fs import loads_finite
    from .host_drivers import observe
    raw = sys.stdin.read(4 * 1024 * 1024 + 1) if args.request == "-" else args.request
    try:
        request = loads_finite(raw.encode("utf-8"))
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise ConfigError("--request must be a JSON object") from exc
    if not isinstance(request, dict):
        raise ConfigError("--request must be a JSON object")
    return observe(config, project, args.driver, request)


def _cmd_check_jobs(config, project, args):
    if _platform.is_root():
        raise Denied("Never run sandbox jobs as root")
    from .check_jobs import run_pending, recover
    if args.recover:
        return recover(project)
    stop = threading.Event()
    previous = {sig: signal.signal(sig, lambda s, f: stop.set()) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        return run_pending(project, stop)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


_PROJECT_COMMANDS = {
    "status": _cmd_status, "arm": _cmd_arm, "disarm": _cmd_disarm,
    "pause": _cmd_pause, "resume": _cmd_resume, "wake": _cmd_wake, "drain": _cmd_drain,
    "check-jobs": _cmd_check_jobs,
    "run": _cmd_run, "daemon": _cmd_daemon, "cleanup": _cmd_cleanup,
    "service": _cmd_service, "report": _cmd_report,
    "usage": _cmd_usage, "backup": _cmd_backup,
    "prune": _cmd_prune, "storage": _cmd_storage,
}


def _selection_json(path):
    from .selection import MAX_BYTES, bounded
    try:
        if str(path) == "-":
            text = sys.stdin.read(MAX_BYTES + 1)
        else:
            if path.stat().st_size > MAX_BYTES:
                raise ConfigError("Selection input exceeds 1 MiB")
            with path.open(encoding="utf-8") as stream:
                text = stream.read(MAX_BYTES + 1)
        if len(text.encode("utf-8")) > MAX_BYTES:
            raise ConfigError("Selection input exceeds 1 MiB")
        return bounded(json.loads(text))
    except (OSError, ValueError, RecursionError) as exc:
        raise ConfigError("Cannot read selection JSON") from exc


def _attribute_input(path):
    from .selection import attributes
    return attributes(_selection_json(path)) if path else {}


def _with_sandbox_image(config, image):
    """Ephemeral candidate image for doctor only; never writes config.

    Schema: digest-pinned image ID or reference, same rule as sandbox.image.
    Bounds: in-memory dataclass replace only. Trust: operator CLI flag.
    Failure: ConfigError on anything unpinned; the caller never persists it.
    """
    import dataclasses
    import re
    if image is None:
        return config
    if not isinstance(image, str) or not (re.fullmatch(r"sha256:[0-9a-f]{64}", image)
                                          or re.fullmatch(r"[^\s]+@sha256:[0-9a-f]{64}", image)):
        raise ConfigError("sandbox image must be a local sha256 image ID or a digest-pinned reference")
    return dataclasses.replace(config, sandbox=dataclasses.replace(config.sandbox, image=image))


def execute(args):
    if args.command == "configure":
        return configure(args.config, args.pi_command_json)
    if args.command == "editor" and args.editor_command == "mcp":
        from .editor import serve
        serve(args.bundle, args.outbox)
        return None
    if args.command == "usage" and args.cache_evidence:
        from .project import Project
        from .scheduler_evidence import summarize
        try:
            config = load(args.config)
            with config.runtime_policy():
                return summarize(Project(config, args.project, read_only=True))
        except (MizuError, OSError, ValueError, TypeError, KeyError, AttributeError):
            raise ConfigError("Cannot read scheduler evidence with private project configuration") from None
    config = load(args.config)
    with config.runtime_policy():
        return _execute(config, args)


def _execute(config, args):
    if args.command == "explain":
        from .project import Project
        from .explain import explain
        project = Project(config, args.project, read_only=True)
        enabled_roles = tuple(dict.fromkeys(project.roles))
        if args.role is None:
            if len(enabled_roles) != 1:
                raise ConfigError("Specify --role: project has multiple enabled roles")
            role_name = enabled_roles[0]
        else:
            role_name = args.role
        return explain(config, project, role_name)
    if args.command == "session":
        from .project import Project
        from .engine_config import reset_role_sessions
        if args.session_command == "reset":
            return reset_role_sessions(config, Project(config, args.project), args.role)
    if args.command == "selection":
        from .selection import State
        state = State(config)
        if args.selection_command == "observe":
            return state.observe(_selection_json(args.file))
        if args.selection_command == "status":
            return state.read()
        if args.selection_command == "delete":
            return state.delete(args.group)
        from .project import Project
        from .runtime import Engine
        return Engine(config).preview(Project(config, args.project), _resolve_role(config, args.role), _attribute_input(args.attributes))
    if args.command == "model-catalog":
        from .model_catalog import inspect
        return inspect(config, args.profile, refresh=args.refresh)
    if args.command == "doctor":
        from .doctor import check
        return check(_with_sandbox_image(config, getattr(args, "sandbox_image", None)), sandbox=args.sandbox)
    if args.command == "smoke-retention":
        from .smoke_retention import Budgets, run, set_days
        if args.set_days is not None:
            return set_days(config.data, args.set_days)
        limits = getattr(config, "limits", None)
        return run(config.data, apply=args.apply, budgets=Budgets.from_limits(limits))
    if args.command == "smoke":
        from .smoke import live
        return live(config, args.profile, _resolve_role(config, args.role, probe=True))
    from .project import Project, initialize
    if args.command == "init":
        roles = args.roles.split(",") if args.roles else _resolve_role(config, None).split(",")
        # _resolve_role returns one role name; init accepts a comma list.
        # Single-role configs resolve to that role, otherwise explicit --roles is required.
        project = initialize(config, args.project, args.source, args.goal, roles,
                             args.verify, armed=args.armed)
        return project.status()
    if args.command == "restore":
        from .storage import restore
        return restore(config, args.project, args.archive, max_bytes=args.max_bytes,
                       max_members=args.max_members)
    if args.command == "budget":
        # Per-project usage plus the shared day total; the name is
        # validated but the project need not exist (counts are keyed by name).
        from .budget import Budget
        from .fs import identifier
        name = identifier(args.project)
        usage = Budget(config.data / "budget", config.limits.daily_requests,
                       config.limits.retention_days,
                       config.limits.shared_daily_requests, config.timezone,
                       day_file_bytes=config.limits.budget_day_file_bytes).usage(name)
        return {"project": name, **usage}
    if args.command == "editor":
        # `editor export` needs a project; `editor mcp` handled above.
        project = Project(config, args.project)
        return _cmd_editor_export(config, project, args)
    if args.command == "observe":
        return _cmd_observe(config, Project(config, args.project), args)
    if args.command == "queue":
        return _cmd_queue(Project(config, args.project), args)
    if args.command == "work-items":
        changes = args.changes or args.change_cursor is not None
        if args.project == "open" or any(value is not None for value in (
                args.open_project, args.item_id, args.reason, args.expected_rev)):
            if (args.project != "open" or not args.open_project or args.item_id is None
                    or args.reason is None or args.expected_rev is None):
                raise ConfigError("Use mizu work-items open PROJECT ID --expected-rev N --reason TEXT")
            if (changes or args.wait_results is not None or args.audit or args.repair or args.cursor is not None
                    or args.closed is not None or args.closed_cursor is not None
                    or args.limit is not None):
                raise ConfigError("open cannot be combined with inventory options")
            return Project(config, args.open_project).work_items.transition(
                args.item_id, expected_rev=args.expected_rev, status="open",
                actor="operator", reason=args.reason)
        if args.wait_results is not None:
            if (args.audit or args.repair or args.closed is not None or args.closed_cursor is not None
                    or args.limit is not None):
                raise ConfigError("--wait-results cannot be combined with inventory options")
            from mizu_development.work_wait_result_views import observe_project_wait_results
            return observe_project_wait_results(Project(config, args.project, read_only=True), args.wait_results)
        if changes and (args.audit or args.repair or args.closed is not None
                        or args.closed_cursor is not None):
            raise ConfigError("Change reads cannot be combined with --audit, --repair, --closed or --closed-cursor")
        if args.audit and args.closed_cursor is not None:
            raise ConfigError("--audit cannot be combined with --closed-cursor")
        if args.repair and not args.audit:
            raise ConfigError("--repair requires --audit")
        if args.audit:
            return Project(config, args.project).work_items.audit(repair=args.repair)
        return _cmd_work_items(config, Project(config, args.project, read_only=True), args)
    if args.command == "publication":
        from .project import Project
        if args.publication_command == "list":
            project = Project(config, args.project, read_only=True)
            return _cmd_publication_list(config, project, args)
        if args.publication_command == "complete-lines":
            project = Project(config, args.project)
            return _cmd_publication_complete_lines(config, project, args)
        project = Project(config, args.project)
        return _cmd_publication_record(config, project, args)
    if args.command == "publisher-record":
        from .host_records import write_publisher
        from .fs import loads_finite
        from .shared_records import RECORD_BYTES
        if len(args.subject.encode()) + len(args.payload.encode()) > RECORD_BYTES:
            raise ConfigError("Publisher record input exceeds frame bound")
        return write_publisher(Project(config, args.project), kind=args.kind,
                               subject=loads_finite(args.subject), payload=loads_finite(args.payload))
    project = Project(config, args.project)
    try:
        if args.command == "ci-acceptance":
            from mizu_development.ci_acceptance import retain
            return retain(project, snapshot_id=args.snapshot, publication_id=args.publication_id,
                          run=args.run, attempt=args.attempt)
        handler = _PROJECT_COMMANDS.get(args.command)
        if handler is None:
            raise ConfigError("Unhandled command")
        return handler(config, project, args)
    finally:
        project.close()


def _emit_json(value, stream, *, indent=None) -> None:
    """Write machine JSON as UTF-8, independent of the console encoding."""
    data = (json.dumps(value, ensure_ascii=False, indent=indent) + "\n").encode("utf-8")
    binary = getattr(stream, "buffer", None)
    if binary is None:
        stream.write(data.decode("utf-8"))
    else:
        binary.write(data)
        stream.flush()


def main(argv=None) -> int:
    try:
        _platform.set_umask()
        args = parser().parse_args(argv)
        result = execute(args)
        if result is not None:
            _emit_json(result, sys.stdout, indent=2)
        return 1 if isinstance(result, dict) and result.get("ok") is False else 0
    except KeyboardInterrupt:
        return 130
    except (MizuError, OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        _emit_json({"error": str(exc), "type": type(exc).__name__}, sys.stderr)
        return getattr(exc, "code", 1)
