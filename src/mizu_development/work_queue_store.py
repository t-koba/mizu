"""Work store adapter served from the work_history replay.

``queues/work_history`` is the authority for work items: immutable records
written by the host, replayed and validated on read. This adapter is the
project's work store: it serves the surface the paging, ready and change code
uses from that history, and delegates the write surface to the native writer.

Pages share one derived current-item view (``work_current_view``): rows are
served at one exact history position, advanced by the messages appended
since, and rebuilt by the validating replay when anything does not match.
Single-item reads follow that item's own chain instead of the view, so their
cost is proportional to the item's history, not the project's.
"""

from mizu.config import wait_ci_request_roles, wait_writer_roles
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import identifier
from mizu.work_items import HISTORY_QUEUE, MAX_PROJECTION_BYTES, WorkItems
from mizu_development import lifecycle, open_pages, waits, work_bounds, work_current_view, work_rows


class QueueWorkStore:
    """The page-facing store surface over the replayed work-history queue.

    Reads are lock-free: the history is append-only and every record
    immutable, so one stable replay already sees a consistent state.
    """

    def __init__(self, project, writer=None):
        self.root = project.root
        self.snapshots = project.snapshots
        self.queues = project.config.queues
        self.roles = project.config.roles
        self.vcs = project.config.vcs
        self.ci_wait_settings = project.vcs_settings
        self.publication_evidence = project.config.publication_evidence
        self.record_kinds = project.config.record_kinds
        self.completion_evidence = project.config.completion_evidence
        self.ci_request_roles = lambda: wait_ci_request_roles(project.config, project.roles)
        self.wait_settings = lambda: project.settings
        self.writer_roles_lookup = lambda: wait_writer_roles(project.config, project.roles)
        # The native writer remains the one write point until its queue
        # equivalent lands. Nested adapters share it instead of chaining.
        source = project.work_items if writer is None else writer
        while isinstance(source, QueueWorkStore):
            source = source._work
        self._work = source
        #: The project ledger, which still owns the check-job index.
        self._ledger = project.ledger
        # Host acceptance facts stay with the native store until completion
        # moves; the work records themselves come from the history queue.
        self.effective_verification_projection = self._work.effective_verification_projection
        self._rows = None

    def _latest(self):
        """Latest history row per item, from the derived view when it is exact.

        Every lookup (open page, closed page, single item, existence) shares
        one result, so a status page costs one view read instead of a pass
        over the whole history per blocked row or dependency hop. The view is
        advanced from the history itself and falls back to the validating
        replay; see ``work_current_view``.
        """
        head = self._work.change_head()
        if self._rows is None or self._rows[0] != head:
            self._rows = (head, work_current_view.rows(self._work))
        return self._rows[1]

    def _active_rows(self, *, locked):
        # The history is append-only and every record immutable, so a
        # read-only replay already sees one consistent state: the lock buys
        # nothing. Rows keep the tuple shape the paging code decodes.
        yield from work_current_view.active(self._work).values()

    def terminal_keys(self, *, locked=False):
        """Stream (id, status, update order, handle) of terminal items.

        The handle is the stored name ``terminal_record`` opens by, so a page
        that reads its returned rows never lists the terminal set again.
        """
        yield from work_current_view.terminal_keys(self._work)

    def terminal_record(self, item_id, handle=None):
        """One terminal item's record text, opened from its own stored file."""
        return work_current_view.terminal_record(self._work, item_id, handle)

    def change_head(self):
        """Highest history sequence, for cheap unchanged polls."""
        return self._work.change_head()

    def change_positions(self, after=None):
        """Latest history sequence per item and the fence, from the derived view."""
        return work_current_view.positions(self._work, after)

    def items_head(self):
        """Item-store identity and head sequence, for waiter-scan invalidation.

        Every work change appends one immutable history message and the
        append-only history never reuses a sequence, so the head alone
        changes whenever an item does, and no rebuild can reset the counter.
        """
        return HISTORY_QUEUE, self._work.change_head()

    def history(self, item_id, *, retirement=None, verify_snapshots=True):
        """Each validated revision of one item, from its own history chain.

        The chain walk reads the history queue alone; the replay, smoke-ref
        checks and retirement binding are the writer's own routine, so reads
        and writes validate identically.
        """
        revisions = self._work._history_revisions(item_id)
        yield from self._work._iter_chain(item_id, history_revisions=revisions,
                                          retirement=retirement,
                                          verify_snapshots=verify_snapshots)

    def change_row(self, item_id):
        """(item, doing start) of one item, read from that item's own history.

        The change feed's cursor must never pass a row it did not deliver, so
        this read is current even when this store view predates the position
        that selected the row; a newer row is then delivered again.
        """
        revisions = self._work._history_revisions(item_id)
        item, since, _ = self._work._current_hold(
            item_id, history_revisions=revisions, verify_snapshots=False)
        return item, since

    @staticmethod
    def _decode(raw, since=None, blocked_since=None):
        return WorkItems._decode(raw, since, blocked_since)

    def _project(self, entry):
        item, since = self._decode(entry[11], entry[9], entry[10])
        view = work_rows.projection(item, since, item.get("blocked_since"),
                                    MAX_PROJECTION_BYTES)
        return item, since, view

    def get(self, item_id):
        """Current record under the records lock, recovering a pending append."""
        return self._work.get(item_id)

    def _get(self, item_id, **options):
        """Strict head read without locks, for callers already holding them."""
        return self._work._get(item_id, **options)

    def _plain(self, item_id):
        return self._work._plain(item_id)

    def current(self, item_id):
        """Current record without locks, validated from the item's own history."""
        return self._work.current(item_id)

    def projection(self, item_id):
        """One bounded item with its hold and blocked ages."""
        item, since, blocked_since = self._work._current_hold(item_id, verify_snapshots=True)
        return work_rows.projection(item, since, blocked_since, MAX_PROJECTION_BYTES)

    def acceptance_receipt(self, receipt_id):
        from mizu import acceptance
        return acceptance.get(self.root, receipt_id)

    def current_items(self, *, statuses=None, wait_kinds=None, holder=None,
                      include_unheld=False, include_blocked_since=False):
        """Snapshot records in ID order, filtered like the writer validates."""
        if statuses is not None:
            statuses = tuple(statuses)
            if not statuses or any(status not in lifecycle.STATUSES for status in statuses):
                raise Denied("Invalid work-item status filter")
        if wait_kinds is not None:
            kinds = tuple(wait_kinds)
            if not statuses or not kinds or any(not isinstance(kind, str) for kind in kinds):
                raise Denied("Invalid work-item wait selection")
        if holder is not None:
            identifier(holder)
        if statuses is not None and all(status in lifecycle.OPEN_STATUSES for status in statuses):
            entries = work_current_view.active(self._work)
        elif statuses is not None and all(status in lifecycle.TERMINALS for status in statuses):
            entries = work_current_view.terminal(self._work)
        else:
            entries = self._latest()
        found = []
        for entry in sorted(entries.values(), key=lambda entry: entry[0]):
            if statuses is not None and entry[2] not in statuses:
                continue
            if wait_kinds is not None and entry[8] not in wait_kinds:
                continue
            if holder is not None and entry[3] != holder and not (
                    include_unheld and entry[3] is None):
                continue
            found.append(self._decode(
                entry[11], entry[9], entry[10] if include_blocked_since else None)[0])
        return found

    def explain(self, item_id, *, after_rev=0, limit=25):
        """One item's current status and bounded history page."""
        from .work_history_page import explain

        return explain(self, item_id, after_rev=after_rev, limit=limit)

    def history_known(self, item_id):
        """Whether any immutable history exists for this identity."""
        return work_current_view.known(self._work, item_id)

    def _ci_unreachable_hints(self, *, role_name=None):
        """Ask the adapter about current CI waiters without the records lock."""
        from mizu import ci_waits

        hints = {}
        try:
            for entry in self._active_rows(locked=False):
                item = self._project(entry)[0]
                if (item["status"] not in ("blocked", "doing")
                        or not waits.visible_to_role(item, role_name)
                        or (item.get("wait") or {}).get("kind") not in ci_waits.KINDS):
                    continue
                reason = ci_waits.unreachable(self, item)
                if reason is not None:
                    hints[waits.ci_wait_identity(item)] = reason
        except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError,
                AttributeError, KeyError, RecursionError):
            return {}
        return hints

    def page_open(self, *, cursor=None, limit=25):
        """Bounded live page of open items; the replay is already consistent."""
        return open_pages.page(self, cursor=cursor, limit=limit, readonly=True)

    # The remaining native write point. The writer still owns serialization,
    # the exact revision CAS and the immutable history append, so the adapter
    # delegates exactly those operations and a caller sees one store.
    def _append_history(self, item_id, ordinal, record):
        return self._work._append_history(item_id, ordinal, record)

    def _recover_history(self):
        return self._work._recover_history()

    def create(self, **options):
        """Create one item through the native writer."""
        return self._work.create(**options)

    def transition(self, item_id, **options):
        """Append one lifecycle transition through the native writer."""
        return self._work.transition(item_id, **options)

    def append_successor(self, item_id, *, expected_rev, build, publication=False):
        """Append one policy-built successor through the native writer."""
        return self._work.append_successor(
            item_id, expected_rev=expected_rev, build=build, publication=publication)

    def _transition_cas(self, item_id, expected_rev, build, *, publication,
                        retirement=None):
        """Append one validated successor through the native writer."""
        return self._work._transition_cas(
            item_id, expected_rev, build, publication=publication, retirement=retirement)

    def check_source(self):
        """Verify the work queues are present and readable."""
        return self._work.check_source()

    def committing(self, item_ids):
        """The writer's append transaction for the given items."""
        return self._work.committing(item_ids)

    def require_native_writer(self):
        """Refuse writes when the smoke-ownership marker froze native work."""
        return self._work.require_native_writer()

    def _iter_chain(self, item_id, **options):
        """Validated revision chain of one item, shared with the writer."""
        return self._work._iter_chain(item_id, **options)

    def _iter_items(self, **options):
        return self._work._iter_items(**options)

    def _history_revisions_locked(self, item_id, **options):
        return self._work._history_revisions_locked(item_id, **options)

    def _creation_record(self, item_id):
        """The immutable seed record of one item, from its history."""
        return self._work._creation_record(item_id)

    def _history_record(self, item_id, ordinal, prior=None):
        """One immutable history record of the item's chain."""
        return self._work._history_record(item_id, ordinal, prior)

    def _index_row(self, *args):
        """The page row shape shared by the view and the writer."""
        return self._work._index_row(*args)

    def ledger_entries(self, **options):
        """Validating replay of every chain, the audit source of the view."""
        return self._work.ledger_entries(**options)

    def audit(self, *, repair=False):
        """Replay every chain strictly and report corruption.

        The history is the authority, so no index can diverge from it:
        ``consistent`` means every chain replayed and validated. ``repair``
        discards the derived view so the next read rebuilds it from that
        replay, and audits the check-job index through the project ledger.
        """
        from mizu import check_job_index
        from mizu.fs import lock

        errors = []
        count = sum(1 for _ in self.ledger_entries(recover=repair, strict=True, errors=errors))
        path = self.root / work_current_view.NAME
        repaired = bool(repair and not errors and path.exists())
        if repaired:
            path.unlink()
        jobs = None
        if "check_jobs" in self._ledger.domains:
            with lock(self.root / "locks" / "check-jobs.lock"):
                jobs = check_job_index.audit(self._ledger, repair=repair)
        return {"items": count + len(errors), "index": "history",
                "consistent": not errors and (jobs is None or jobs["consistent"]),
                "repaired": repaired or bool(jobs and jobs["repaired"]),
                **({"check_jobs": jobs} if jobs is not None else {}),
                "corrupt": [{"id": item_id, "error": str(exc)}
                            for item_id, exc in errors[:work_bounds.MAX_PAGE_ROWS]],
                "corrupt_count": len(errors)}

    def validated_live_heads(self):
        """Validated nonterminal heads under the owned queue lock."""
        return self._work.validated_live_heads()
