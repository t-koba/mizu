"""Publication, proposal disposition and branch retirement under host grants."""
from __future__ import annotations

from mizu_development import held_fact_events
from mizu.errors import Denied, MizuError
from mizu.fs import lock
from mizu.publication import Publication, repository_contains, source_commit
from . import reviews, vcs_approval, vcs_branches, vcs_proposals, vcs_responses

#: Distinguishes "cannot decide" from an asserted line start (None).
_UNKNOWN = object()


def _branch_parent(context, branch, published_sha):
    """Assert the line this publication continues, when locally decidable.

    The branch's previous head comes from the local receipt inventory and
    the workspace repository decides containment. A branch with no
    receipt starts a line (null). A missing head or an unanswerable
    ancestry question stays unasserted instead of claiming a line start,
    so a reader never inherits an older line it cannot be placed on.
    """
    try:
        pages, omitted = Publication.branch_pages(
            context.project.root, context.config.publication_evidence)
        page = pages.get(branch)
        if page is None:
            return None if not omitted else _UNKNOWN
        head = next(page)
        if repository_contains(context.workspace)(
                head["published_sha"], published_sha):
            return head["publication_id"]
        return None
    except (MizuError, OSError, ValueError, StopIteration):
        return _UNKNOWN


def publish(context, args: dict) -> dict:
    # External publication: push/PR via the trusted adapter behind a
    # recorded human GO approval bound to branch and code digest.
    # Fail-closed without approval; stale digests refused. Merging stays
    # workspace edits + verify; this only ships the approved tree.
    if context.role.workspace != "write":
        raise Denied("Publication requires a writable workspace")
    context.close_exec()
    captured = context.project.snapshots.capture_files(context.workspace)
    if captured.get("skipped"):
        raise Denied("Publication requires a representable snapshot")
    code_digest = captured["code_digest"]
    authored = context.snapshot if isinstance(getattr(context, "snapshot", None), dict) else None
    snapshot_id = (authored["id"] if authored is not None
                   and authored.get("code_digest") == code_digest
                   and isinstance(authored.get("id"), str) else None)
    from mizu.distribution import public_source_identity
    try:
        projection = public_source_identity(captured.get("files", {}))
    except ValueError as exc:
        raise Denied(f"Publication requires a projectable snapshot: {exc}") from exc
    approval = vcs_approval.require_go_approval(
        context.project, args["branch"], code_digest, queue=context.config.vcs.get("approval_queue"))
    review_approvals = reviews.require_approvals(context, code_digest)
    try:
        source = source_commit(
            context.workspace, timeout=context.config.publication.source_commit_timeout_seconds,
            cancel=context.tools_cancelled)
        publication = Publication(context.project.root, source, code_digest,
                                  args["branch"], args["op"], projection=projection, queues=context.config.queues)
        with lock(publication.lock):
            intent, receipt = publication.prepare(approval["approval"], context.run_dir.name)
            before_local, observe = context._mutation_evidence(
                "vcs-publish", args["op"],
                {"branch": args["branch"], "code_digest": code_digest,
                 "projection_schema": projection["schema"],
                 "projection_algorithm": projection["algorithm"],
                 "projection_digest": projection["digest"],
                 "approval": approval["approval"], "source_commit": source,
                 "publication_id": publication.id})

            def before_invoke():
                before_local()
                publication.mark_dispatch()

            if receipt is None:
                try:
                    data = vcs_branches.publish_via(
                        context.project.vcs_settings(context.config), args["op"],
                        {**publication.identity, "publication_id": publication.id},
                        cancel=context.tools_cancelled, before_invoke=before_invoke)
                except (Denied, OSError) as exc:
                    raise Denied(f"VCS publication {publication.id}: {exc}") from exc
                parent = _branch_parent(context, args["branch"], data["published_sha"])
                receipt = publication.complete(
                    intent, data["published_sha"], data.get("lineage"),
                    lineage_target=context.project.lineage_target,
                    snapshot_id=snapshot_id, snapshots=context.project.snapshots,
                    **({} if parent is _UNKNOWN else {"branch_parent": parent}),
                    policy=context.config.publication_evidence)
            else:
                # Retain a run-local observation even on a durable replay.
                before_local()
                data = {"digest": code_digest, "publication_id": publication.id,
                        "projection_schema": projection["schema"],
                        "projection_algorithm": projection["algorithm"],
                        "projection_digest": projection["digest"],
                        "published_sha": receipt["published_sha"],
                        "trust": "external-untrusted"}
    except OSError as exc:
        raise Denied(f"VCS publication is unavailable: {exc}") from exc
    # A durable receipt wakes the author of the trusted opening snapshot
    # only when that exact tree was published. The bounded fact store
    # suppresses replay while this evidence identity remains retained; an
    # evicted fact can be re-emitted. The separate CLI receipt path uses
    # its own exact snapshot binding; unbound receipts stay silent and
    # never borrow this publisher context's author.
    published_id = receipt.get("publication_id")
    if (snapshot_id is not None and published_id == publication.id
            and receipt.get("snapshot_id") == snapshot_id):
        held_fact_events.emit_snapshot_fact(
            context.project, authored, "published",
            held_fact_events.fact_detail("published", authored["id"], published_id),
            published_id)
    record = {**receipt, "published": True, "review": list(review_approvals),
              "receipt": publication.path("receipt").relative_to(context.project.root).as_posix(),
              "trust": "external-untrusted", "result": data}
    return observe(record)


def retire(context, args: dict) -> dict:
    # Branch retirement: delete an owned temporary integration branch
    # at an exact expected sha behind the configured retire grant.
    # Classification is enforced inside retire_via (owned only);
    # protected, external, tracking, and other refs are preserved.
    # A failed call implies nothing about the remote ref: reconcile by
    # re-observing, never by assuming deletion. Retirement is tied to
    # terminal disposition twice: recorded observations refuse early
    # before dispatch (they may be stale), and the provider must
    # affirm atomically with the delete that no live proposal
    # references the branch, naming blockers in live_refs.
    # Integration authority is the capability plus the configured
    # grant, never source-write access: read-workspace integrators
    # retire without touching the shared workspace.
    if context.role.workspace == "none":
        raise Denied("Branch retirement requires a visible workspace")
    blocking = vcs_responses.live_proposal_refs(context.project, args.get("branch"))
    if blocking:
        raise Denied("Branch retirement is blocked by open proposal "
                     f"reference(s) {', '.join(blocking)}; dispose the "
                     "proposal to a terminal state and re-observe before "
                     "retiring")
    before_invoke, observe = context._mutation_evidence(
        "vcs-retire", "retire",
        {"branch": args.get("branch"), "expected_sha": args.get("expected_sha")})
    try:
        data = vcs_branches.retire_via(context.config.vcs, args.get("branch"),
                               args.get("expected_sha"), cancel=context.tools_cancelled,
                               before_invoke=before_invoke)
    except OSError as exc:
        raise Denied(f"Branch retirement is unavailable: {exc}") from exc
    record = {"retired": True, "branch": data["branch"], "sha": data["sha"],
              "classification": data["classification"],
              "live_refs": data["live_refs"],
              "trust": "external-untrusted",
              "result": data}
    return observe(record)


def dispose(context, args: dict) -> dict:
    # Proposal disposition: close/merge an external proposal at the
    # exact assessed head, base, and target behind the matching
    # per-action grant; close_if_adopted is a separately pinned,
    # adapter-conditional close that retains even a refusal receipt.
    # Close is routine terminal reconciliation
    # behind close_grant alone. Merge promotes the integrated tree:
    # it additionally requires a recorded human GO approval for the
    # tree, checked before the adapter spawns, so main/release
    # promotion without a matching approval is refused and approval
    # is never inferred from a role or CI. The adapter must act only
    # while the proposal is still open at all assessed endpoints and
    # echo them with the terminal state. Never automatic; a failed
    # call implies nothing about the remote proposal.
    # Integration authority is the capability plus the configured
    # grant (and approval for merges), never source-write access:
    # read-workspace integrators dispose from their materialized
    # input, whose digest binds a merge approval exactly like a
    # writable workspace capture. The approval additionally binds the
    # assessed destination and proposal endpoints, checked here before
    # the adapter spawns: a GO for another target or other proposal
    # content never authorizes this merge.
    if context.role.workspace == "none":
        raise Denied("Proposal disposition requires a visible workspace")
    op = args.get("op")
    if op == "close_if_adopted":
        expected = {"op", *vcs_proposals.CLOSE_IF_ADOPTED_PINS}
        if set(args) != expected:
            raise Denied("Conditional close requires op and exactly the six observed pins")
        pins = {key: args[key] for key in vcs_proposals.CLOSE_IF_ADOPTED_PINS}

        before_invoke, observe = context._mutation_evidence("vcs-dispose", op, pins)

        def reserve_conditional_close():
            # Called only after local grant/pin validation and immediately
            # before adapter dispatch. Failed local input can be corrected;
            # a dispatched attempt can never overwrite or retry its receipt.
            if context.conditional_close_attempted:
                raise Denied("Conditional proposal close was already attempted in this work unit")
            context.conditional_close_attempted = True
            before_invoke()

        try:
            data = vcs_proposals.close_if_adopted_via(
                context.config.vcs, pins, cancel=context.tools_cancelled,
                before_invoke=reserve_conditional_close)
        except OSError as exc:
            raise Denied(f"Conditional proposal close is unavailable: {exc}") from exc
        record = {"disposed": data["closed"], "op": data["op"],
                  **pins, "predicate": data["predicate"],
                  "closed": data["closed"],
                  "trust": "external-untrusted",
                  "adapter_receipt": data["adapter_receipt"]}
        # A valid refusal is durable evidence too: do not refetch,
        # retry, fall through to merge, or treat false as an exception.
        return observe(record)
    if op not in ("close", "merge") or set(args) != {
            "op", "id", "sha", "base", "target", "branch"}:
        raise Denied("Invalid proposal disposition arguments")
    approval = None
    code_digest = None
    if op == "merge":
        context.close_exec()
        captured = context.project.snapshots.capture_files(context.workspace)
        if captured.get("skipped"):
            raise Denied("Proposal disposition requires a representable snapshot")
        code_digest = captured["code_digest"]
        approval = vcs_approval.require_go_approval(
            context.project, args["branch"], code_digest,
            endpoints={"target": args.get("target"), "id": args.get("id"),
                       "sha": args.get("sha"), "base": args.get("base")},
            queue=context.config.vcs.get("approval_queue"))
    parameters = {key: value for key, value in args.items() if key != "op"}
    if approval is not None:
        parameters.update(code_digest=code_digest, approval=approval["approval"])
    before_invoke, observe = context._mutation_evidence("vcs-dispose", op, parameters)
    try:
        data = vcs_proposals.dispose_via(context.config.vcs, args["op"], args.get("id"),
                                args.get("sha"), args.get("base"),
                                args.get("target"), cancel=context.tools_cancelled,
                                before_invoke=before_invoke)
    except OSError as exc:
        raise Denied(f"Proposal disposition is unavailable: {exc}") from exc
    record = {"disposed": True, "op": args["op"], "id": data["id"],
              "sha": data["sha"], "base": data["base"],
              "target": data["target"], "state": data["state"],
              "branch": args["branch"],
              "trust": "external-untrusted",
              "result": data}
    if approval is not None:
        record["code_digest"] = code_digest
        record["approval"] = approval["approval"]
    return observe(record)
