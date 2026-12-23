"""Work store adapter served from the work_history replay.

The native store pages an indexed table derived from ``queues/work_history``.
This adapter drops the index from the read path: it serves the surface the
paging code uses from the same immutable host-written history, so a page can
be compared with the indexed one before the index leaves the product.

Pages share one derived current-item view (``work_current_view``): rows are
served at one exact history position, advanced by the messages appended
since, and rebuilt by the validating replay when anything does not match.
Single-item reads follow that item's own chain instead of the view, so their
cost is proportional to the item's history, not the project's.
"""

import hashlib

from mizu.config import wait_ci_request_roles, wait_writer_roles
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import canonical, identifier
from mizu.kernel import QueueStore
from mizu.work_items import (HISTORY_QUEUE, HISTORY_RETIREMENT_ORDINAL,
                             MAX_PROJECTION_BYTES, MAX_REVISIONS, _pointer,
                             _queue_read_stable, history_id)
from mizu_development import lifecycle, open_pages, waits, work_current_view, work_rows


class QueueWorkStore:
    """The page-facing store surface over the replayed work-history queue.

    Reads are lock-free: the history is append-only and every record
    immutable, so one stable replay already sees a consistent state.
    """

    def __init__(self, project):
        self.root = project.root
        self.snapshots = project.snapshots
        self.queues = project.config.queues
        self.roles = project.config.roles
        self.vcs = project.config.vcs
        self.ci_wait_settings = project.vcs_settings
        self.publication_evidence = project.config.publication_evidence
        self.ci_request_roles = lambda: wait_ci_request_roles(project.config, project.roles)
        self.wait_settings = lambda: project.settings
        self.writer_roles_lookup = lambda: wait_writer_roles(project.config, project.roles)
        self._work = project.work_items
        self._rows = None

    def _latest(self):
        """Latest history row per item, from the derived view when it is exact.

        Every lookup (open page, closed page, single item, existence) shares
        one result, so a status page costs one view read instead of a pass
        over the whole history per blocked row or dependency hop. The view is
        advanced from the history itself and falls back to the validating
        replay; see ``work_current_view``.
        """
        if self._rows is None:
            self._rows = work_current_view.rows(self._work)
        return self._rows

    def _active_rows(self, *, locked):
        # The history is append-only and every record immutable, so a
        # read-only replay already sees one consistent state: the lock buys
        # nothing. Rows keep the index row shape the paging code decodes.
        for entry in self._latest().values():
            if entry[2] in lifecycle.OPEN_STATUSES:
                yield entry

    def terminal_rows(self, *, locked=False):
        """Stream terminal history rows in the shape the closed pages read."""
        for entry in self._latest().values():
            if entry[2] in lifecycle.TERMINALS:
                yield entry[0], entry[2], entry[5], entry[6], entry[11]

    def change_head(self):
        """Highest history sequence, for cheap unchanged polls."""
        return self._work.change_head()

    def change_positions(self):
        """Latest history sequence of every item, from the derived view."""
        return work_current_view.positions(self._work)

    def items_head(self):
        """Item-store identity and head sequence, for waiter-scan invalidation.

        Every work change appends one immutable history message and the
        append-only history never reuses a sequence, so the head alone
        changes whenever an item does. Unlike the native index there is no
        rebuild that could reset the counter, so the token only names the
        line the sequence belongs to.
        """
        return HISTORY_QUEUE, self._work.change_head()

    def _history_revisions(self, item_id):
        """Ordinals on this item's chain except the seed and retirement.

        The indexed store cross-checks its index witness here; the queue is
        this store's authority, so the immutable chain and its tail guard
        are the whole proof.
        """
        store = QueueStore(self.root, self.queues)
        hid = history_id(item_id, 1)
        head, prefix = store._history(HISTORY_QUEUE) or (0, 0)
        seq = _pointer(store, hid)
        if seq is None:
            if store._refs_to(hid):
                raise Denied("Missing work-item history seed")
            return None
        revisions = set()
        if prefix or seq > head:
            raise Denied("Invalid work-item history boundary")
        for index in range(2, MAX_REVISIONS + 2):
            ordinal = index if index <= MAX_REVISIONS else HISTORY_RETIREMENT_ORDINAL
            successor = history_id(item_id, ordinal)
            following = _pointer(store, successor)
            if following is None:
                break
            if not seq < following <= head:
                raise Denied("Unordered work-item history")
            if ordinal != HISTORY_RETIREMENT_ORDINAL:
                revisions.add(ordinal)
            seq, hid = following, successor
        store._check_expected_tail(HISTORY_QUEUE, hid)
        return revisions

    def history(self, item_id, *, retirement=None):
        """Each validated revision of one item, replayed from its own chain.

        Same records and retirement binding as the indexed store, read from
        the history queue without an index witness and validated against
        the declared lifecycle transition by transition.
        """
        with _queue_read_stable(self.root):
            revisions = self._history_revisions(item_id)
        records = [self._work._seed(item_id)]
        for ordinal in sorted(revisions or ()):
            record = self._work._history_record(item_id, ordinal, records[-1])
            if record is None:
                raise Denied("Gapped work-item history")
            lifecycle.validate_transition(self._work, records[-1], record,
                                          verify_snapshots=True, allow_missing_proof=True)
            records.append(record)
        terminal = self._work._history_record(item_id, HISTORY_RETIREMENT_ORDINAL)
        chain = hashlib.sha256()
        for record in records:
            chain.update(canonical(record) + b"\n")
        if retirement is not None:
            retirement.update(chain_sha256=chain.hexdigest(), record=terminal,
                              head=lifecycle.replay_retirement(records[-1], terminal,
                                                               chain.hexdigest()))
        yield from records

    def change_row(self, item_id):
        """(item, doing start) of one item, read from that item's own history.

        The change feed's cursor must never pass a row it did not deliver, so
        this read is current even when this store view predates the position
        that selected the row; a newer row is then delivered again.
        """
        rows = self._work.ledger_item(item_id, hint=None)
        if not rows:
            raise Denied(f"Work item {item_id} has no immutable seed")
        entry = rows[0][1]
        item, since = self._work._decode(entry[11], entry[9], entry[10])
        return item, since

    def _project(self, entry):
        item, since = self._work._decode(entry[11], entry[9], entry[10])
        view = work_rows.projection(item, since, item.get("blocked_since"),
                                    MAX_PROJECTION_BYTES)
        return item, since, view

    def get(self, item_id):
        """Current record of one item, read from that item's own history."""
        rows = self._work.ledger_item(item_id, hint=None)
        if not rows:
            raise Denied(f"Work item {item_id} has no immutable seed")
        entry = rows[0][1]
        return self._work._decode(entry[11], entry[9], entry[10])[0]

    #: The host's strict head and current reads are the same history replay here.
    _get = get
    current = get

    def current_items(self, *, statuses=None, wait_kinds=None, holder=None,
                      include_unheld=False, include_blocked_since=False):
        """Snapshot records in ID order, filtered like the native index."""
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
        found = []
        for entry in sorted(self._latest().values(), key=lambda entry: entry[0]):
            if statuses is not None and entry[2] not in statuses:
                continue
            if wait_kinds is not None and entry[8] not in wait_kinds:
                continue
            if holder is not None and entry[3] != holder and not (
                    include_unheld and entry[3] is None):
                continue
            found.append(self._work._decode(
                entry[11], entry[9], entry[10] if include_blocked_since else None)[0])
        return found

    def has_seed(self, item_id):
        """Whether any immutable history exists for this identity."""
        return item_id in self._latest()

    #: Presence in the history is the only identity evidence there is.
    history_known = has_seed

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
