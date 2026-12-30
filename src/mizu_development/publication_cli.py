"""Operator commands for development publication evidence."""

from contextlib import closing

from mizu.errors import ConfigError, Denied, LimitExceeded
from mizu.fs import loads_finite


def add_commands(sub) -> None:
    ci = sub.add_parser("ci-acceptance", help="Retain exact trusted CI proof under operator equivalence policy")
    ci.add_argument("project")
    ci.add_argument("--snapshot", required=True)
    ci.add_argument("--publication-id", required=True)
    ci.add_argument("--run", required=True)
    ci.add_argument("--attempt", type=int, required=True)
    ci.set_defaults(driver_command=_acceptance)
    p = sub.add_parser("publisher-record", help="Trusted host publisher terminal record; no model writer")
    p.set_defaults(driver_command=_publisher_record)
    p.add_argument("project")
    p.add_argument("--kind", required=True)
    p.add_argument("--subject", required=True, help="Exact snapshot subject as JSON")
    p.add_argument("--payload", required=True, help="Declared bounded payload as JSON")
    p = sub.add_parser("publication", help="Record or list durable publication evidence")
    p.set_defaults(driver_command=_publication)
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
                          help="Write branch-line assertions to the archive without changing receipts")


def _acceptance(config, args):
    from mizu.project import Project
    from .ci_acceptance import retain
    with closing(Project(config, args.project)) as project:
        return retain(project, snapshot_id=args.snapshot, publication_id=args.publication_id,
                      run=args.run, attempt=args.attempt)


def _publisher_record(config, args):
    from mizu.project import Project
    from mizu.shared_records import RECORD_BYTES
    from .publisher import write_publisher
    if len(args.subject.encode()) + len(args.payload.encode()) > RECORD_BYTES:
        raise ConfigError("Publisher record input exceeds frame bound")
    subject, payload = loads_finite(args.subject), loads_finite(args.payload)
    with closing(Project(config, args.project)) as project:
        return write_publisher(project, kind=args.kind, subject=subject, payload=payload)


def _publication(config, args):
    from mizu.project import Project
    command = args.publication_command
    handler = {"record": _record, "list": _list, "complete-lines": _complete_lines}[command]
    with closing(Project(config, args.project, read_only=command == "list")) as project:
        return handler(config, project, args)


def _record(config, project, args):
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
    from .lineage import project_target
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
        lineage=lineage_value, lineage_target=project_target(project.settings), queues=config.queues,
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


def _list(config, project, args):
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


def _complete_lines(config, project, args):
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
    it, each missing assertion is atomically written to its own exact-receipt-
    bound sidecar, so interrupted multi-branch runs can be retried without
    replacing archives or their generation witness. Failure: ``Denied`` for
    an incomplete inventory, an unreadable receipt or undecided ancestry on
    apply.
    """
    from .publication import Publication
    return Publication.complete_lines(
        project.root, args.repository, apply=args.apply,
        policy=config.publication_evidence)
