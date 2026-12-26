"""Context-side VCS publication handler.

The writable-workspace gate, approval checks, source projection, durable
publication identity and evidence observation stay in one handler. It is mixed
back into ``Context`` so the ``vcs_publish`` dispatch name and grant checks
are unchanged; call-side patch targets follow the handler's new owner. No
behaviour, grant or default changes.
"""
from __future__ import annotations

from mizu_development import vcs_approval

from . import held_fact_events
from mizu_development import reviews
from mizu_development import vcs_branches
from .errors import Denied, MizuError
from .fs import lock
from .publication import Publication, repository_contains, source_commit

#: Distinguishes "cannot decide" from an asserted line start (None).
_UNKNOWN = object()


class ContextVcsPublishMixin:
    def _branch_parent(self, branch, published_sha):
        """Assert the line this publication continues, when locally decidable.

        The branch's previous head comes from the local receipt inventory and
        the workspace repository decides containment. A branch with no
        receipt starts a line (null). A missing head or an unanswerable
        ancestry question stays unasserted instead of claiming a line start,
        so a reader never inherits an older line it cannot be placed on.
        """
        try:
            pages, omitted = Publication.branch_pages(
                self.project.root, self.config.publication_evidence)
            page = pages.get(branch)
            if page is None:
                return None if not omitted else _UNKNOWN
            head = next(page)
            if repository_contains(self.workspace)(
                    head["published_sha"], published_sha):
                return head["publication_id"]
            return None
        except (MizuError, OSError, ValueError, StopIteration):
            return _UNKNOWN

    def _op_vcs_publish(self, args: dict) -> dict:
        # External publication: push/PR via the trusted adapter behind a
        # recorded human GO approval bound to branch and code digest.
        # Fail-closed without approval; stale digests refused. Merging stays
        # workspace edits + verify; this only ships the approved tree.
        if self.role.workspace != "write":
            raise Denied("Publication requires a writable workspace")
        self.close_exec()
        captured = self.project.snapshots.capture_files(self.workspace)
        if captured.get("skipped"):
            raise Denied("Publication requires a representable snapshot")
        code_digest = captured["code_digest"]
        authored = self.snapshot if isinstance(getattr(self, "snapshot", None), dict) else None
        snapshot_id = (authored["id"] if authored is not None
                       and authored.get("code_digest") == code_digest
                       and isinstance(authored.get("id"), str) else None)
        from .distribution import public_source_identity
        try:
            projection = public_source_identity(captured.get("files", {}))
        except ValueError as exc:
            raise Denied(f"Publication requires a projectable snapshot: {exc}") from exc
        approval = vcs_approval.require_go_approval(
            self.project, args["branch"], code_digest, queue=self.config.vcs.get("approval_queue"))
        review_approvals = reviews.require_approvals(self, code_digest)
        try:
            source = source_commit(
                self.workspace, timeout=self.config.publication.source_commit_timeout_seconds,
                cancel=self.tools_cancelled)
            publication = Publication(self.project.root, source, code_digest,
                                      args["branch"], args["op"], projection=projection, queues=self.config.queues)
            with lock(publication.lock):
                intent, receipt = publication.prepare(approval["approval"], self.run_dir.name)
                before_local, observe = self._mutation_evidence(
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
                            self.project.vcs_settings(self.config), args["op"],
                            {**publication.identity, "publication_id": publication.id},
                            cancel=self.tools_cancelled, before_invoke=before_invoke)
                    except (Denied, OSError) as exc:
                        raise Denied(f"VCS publication {publication.id}: {exc}") from exc
                    parent = self._branch_parent(args["branch"], data["published_sha"])
                    receipt = publication.complete(
                        intent, data["published_sha"], data.get("lineage"),
                        lineage_target=self.project.lineage_target,
                        snapshot_id=snapshot_id, snapshots=self.project.snapshots,
                        **({} if parent is _UNKNOWN else {"branch_parent": parent}),
                        policy=self.config.publication_evidence)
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
                self.project, authored, "published",
                held_fact_events.fact_detail("published", authored["id"], published_id),
                published_id)
        record = {**receipt, "published": True, "review": list(review_approvals),
                  "receipt": publication.path("receipt").relative_to(self.project.root).as_posix(),
                  "trust": "external-untrusted", "result": data}
        return observe(record)
