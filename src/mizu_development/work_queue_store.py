"""Work store adapter served from the work_history replay.

``queues/work_history`` is the authority for work items: immutable records
written by the host, replayed and validated on read. This adapter is the
project's work store: it serves the surface the paging, ready and change code
uses from that history and owns the write surface, appending validated records
to the history. The store subclasses the history reader
(:class:`mizu_development.work_history.WorkItems`), so reads and writes
share one configuration.

Pages, current reads and ordinary transitions share one derived current-item
view (``work_current_view``): it is bound to one exact history position,
advanced by appended messages and rebuilt by validating replay when something
does not match. By-ID history pages read only the selected revisions; full
replay remains the authority for audit and rebuild.
"""

import contextlib

from mizu import lock_diagnostics
from mizu.config import wait_writer_roles
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import canonical, digest, identifier, lock, record_lock, reuse_owned_locks
from mizu.kernel import QueueStore
from mizu_development.work_history import (HISTORY_QUEUE, MAX_PROJECTION_BYTES, WorkItems,
                             _event_bound, _history_decl, _link, _pointer, _predecessors,
                             history_id, replay_settings)
from mizu_development import (ci_dispatch, closed_index, creation, history_fields, lifecycle, notices, open_pages, waits,
                              work_bounds, work_current_view, work_notices, work_rows)
from mizu_development.wait_resolutions import reduce_message


class QueueWorkStore(WorkItems):
    """The project's work store: the history reader plus the write surface.

    Reads do not take the project record lock; the append-only history and
    exact derived view provide a consistent projection. One object holds the
    configuration, so read validation and write commits use the same settings.
    """

    def __init__(self, project, *, queues=None):
        super().__init__(
            project.root, project.snapshots, **replay_settings(project.config, queues),
            writer_roles_lookup=lambda: wait_writer_roles(project.config, project.roles),
            wait_settings=lambda: project.settings,
            ci_request_settings=project.config.ci_requests,
            ci_request_roles=lambda: ci_dispatch.requester_roles(project.config, project.roles),
            effective_verification_projection=project.effective_verification_projection)
        self.project = project
        #: The project ledger, which still owns the check-job index.
        self._ledger = project.ledger
        self._rows = None

    def _latest(self):
        """Latest history row per item, from the derived view when it is exact.

        Only mixed inventories need both sides. Pages and point lookups
        use their own selections without materializing the whole archive.
        """
        head = self.change_head()
        if self._rows is None or self._rows[0] != head:
            self._rows = (head, work_current_view.rows(self))
        return self._rows[1]

    def _active_rows(self):
        # The history is append-only and every record immutable, so a
        # read-only replay already sees one consistent state: the lock buys
        # nothing. Rows keep the tuple shape the paging code decodes.
        yield from work_current_view.active(self).values()

    def change_positions(self, after=None, limit=None):
        """Latest history sequence per item and the fence, from the derived view."""
        return work_current_view.positions(self, after, limit)

    def items_head(self):
        """Item-store identity and head sequence, for waiter-scan invalidation.

        Every work change appends one immutable history message and the
        append-only history never reuses a sequence, so the head alone
        changes whenever an item does, and no rebuild can reset the counter.
        """
        return HISTORY_QUEUE, self.change_head()

    def history(self, item_id, *, verify_snapshots=True):
        """Each validated revision of one item, from its own history chain."""
        revisions = self._history_revisions(item_id)
        yield from self._iter_chain(item_id, history_revisions=revisions,
                                    verify_snapshots=verify_snapshots)

    def change_row(self, item_id):
        """(item, doing start) of one item, read from that item's own history.

        The change feed's cursor must never pass a row it did not deliver, so
        this read is current even when this store view predates the position
        that selected the row; a newer row is then delivered again.
        """
        revisions = self._history_revisions(item_id)
        item, since, _ = self._current_hold(
            item_id, history_revisions=revisions, verify_snapshots=False)
        return item, since


    def _project(self, entry):
        item, since = self._decode(entry[11], entry[9], entry[10])
        view = work_rows.projection(item, since, item.get("blocked_since"),
                                    MAX_PROJECTION_BYTES)
        return item, since, view





    def projection(self, item_id):
        """One bounded item with its hold and blocked ages."""
        item, since, blocked_since = self._current_hold(item_id, verify_snapshots=True)
        return work_rows.projection(item, since, blocked_since, MAX_PROJECTION_BYTES)


    def receipt_wait_items(self, *, wait_kinds, holder=None):
        """Stream current receipt waiters from a complete indexed history head.

        The sidecar is only an index: its bounded catch-up can return ``None``
        while incomplete so the caller can use the authoritative current view.
        The page validates current events before filtering by holder. Every
        selected candidate is resolved from its own history chain and
        checked against the exact revision, holder, kind and wait digest before
        it is yielded.
        """
        if not isinstance(wait_kinds, (tuple, list)) or not wait_kinds:
            raise Denied("Invalid receipt-wait kind selection")
        if holder is not None:
            identifier(holder)
        kinds = tuple(wait_kinds)
        if any(kind not in work_current_view.RECEIPT_WAIT_KINDS for kind in kinds):
            raise Denied("Invalid receipt-wait kind selection")
        if not self.check_source():
            return iter(())
        page = work_current_view.receipt_wait_page(self, limit=work_bounds.MAX_PAGE_ROWS)
        if not page["ready"]:
            return None

        def selected():
            nonlocal page
            while True:
                for entry in page["items"]:
                    if entry["kind"] not in kinds or (holder is not None and entry["holder"] != holder):
                        continue
                    item = self._head_record(entry["item"], verify_snapshots=True)
                    wait = item.get("wait")
                    if (item.get("status") not in lifecycle.HOLDING
                            or item.get("rev") != entry["rev"]
                            or item.get("holder") != entry["holder"]
                            or not isinstance(wait, dict) or wait.get("kind") != entry["kind"]
                            or digest(canonical(wait)) != entry["wait_digest"]):
                        raise Denied("Receipt-wait index differs from current work history")
                    yield item
                cursor = page["next_cursor"]
                if cursor is None:
                    return
                page = work_current_view.receipt_wait_page(
                    self, cursor=cursor, limit=work_bounds.MAX_PAGE_ROWS)
                if not page["ready"]:
                    raise Denied("Receipt-wait index changed during enumeration")

        return selected()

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
            entries = work_current_view.active(self)
        elif statuses is not None and all(status in lifecycle.TERMINALS for status in statuses):
            entries = work_current_view.terminal(self)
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
        return work_current_view.known(self, item_id)

    def _ci_unreachable_hints(self, *, role_name=None):
        """Ask the adapter about current CI waiters without the records lock."""
        from mizu_development import ci_waits

        hints = {}
        try:
            scan = ci_waits.LivenessScan(self)
            for entry in self._active_rows():
                if entry[8] not in ci_waits.KINDS or entry[2] not in ("blocked", "doing"):
                    continue
                item, _ = self._decode(entry[11], entry[9], entry[10])
                if not waits.visible_to_role(item, role_name):
                    continue
                reason = ci_waits.unreachable(self, item, scan=scan)
                if reason is not None:
                    hints[waits.ci_wait_identity(item)] = reason
        except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError,
                AttributeError, KeyError, RecursionError):
            return {}
        return hints

    def page_open(self, *, cursor=None, limit=25):
        """Bounded live page of open items; the replay is already consistent."""
        return open_pages.page(self, cursor=cursor, limit=limit)

    # The write surface. The store owns serialization, the exact revision CAS
    # and the immutable history append; reads delegate to the history reader.
    def _append_history(self, item_id: str, ordinal: int, record: dict) -> None:
        self.check_source()
        decl = _history_decl(self.queues)
        hid = history_id(item_id, ordinal)
        encoded = canonical(record)
        if len(encoded) > _event_bound(record):
            raise LimitExceeded("Work-item event exceeds byte bound")
        stripped, values = history_fields.split(record, decl.fields)
        # Removing members can only shrink canonical JSON.
        raw = canonical(stripped) if values else encoded
        body = {"item": item_id, "ordinal": ordinal, "record": raw.decode(), **values}
        store = QueueStore(self.root, self.queues)
        refs = _predecessors(item_id, ordinal)
        guard = {}
        if refs:
            seq = _pointer(store, refs[0])
            if seq is None:
                raise Denied("Missing work-item history predecessor")
            prev = store._retained_row(HISTORY_QUEUE, seq)
            _link(store, prev, refs[0], seq)
            guard = {"_expected_ref": (HISTORY_QUEUE, digest(canonical(prev["body"])),
                                       digest(canonical(prev["refs"]))),
                     "_expected_tail": (HISTORY_QUEUE, refs[0])}
        store.append(HISTORY_QUEUE, body, actor="host", refs=refs, id=hid, **guard)

    def create(self, *, idempotency_key, title, actor, origin=None,
               description=creation.DESCRIPTION_UNSET, scope=creation.SCOPE_UNSET,
               source_refs=None, take=False) -> dict:
        item_id = creation.create_id(actor, idempotency_key)
        if type(take) is not bool:
            raise Denied("Work-item take must be boolean")
        holder = actor if take else None
        creation.validate_origin(origin)
        with lock_diagnostics.operation("write"), record_lock(self.root):
            commit = self.committing([item_id])
            existing = self._creation_record(item_id)
            record = creation.direct(
                item_id, existing, actor=actor, holder=holder, idempotency_key=idempotency_key,
                title=title, origin=origin, description=description, scope=scope,
                source_refs=source_refs)
            if existing is not None:
                self._validate_seed_replay(record["work_item"])
                return {"record": record, "created": False}
            with commit:
                self._append_history(item_id, 1, record)
            return {"record": record, "created": True}

    def committing(self, item_ids):
        _history_decl(self.queues)
        self._recover_history()
        return self._commit_history(item_ids)

    @contextlib.contextmanager
    def _commit_history(self, item_ids):
        # Take queues before publishing the intent: otherwise private replays
        # can keep renewing shared locks while the append waits for exclusive.
        path = self.root / "locks" / "queues.lock"
        with lock(path), reuse_owned_locks((path,)):
            yield

    def _transition_hints(self, item_id: str):
        """Peek CI reachability for current and resumed waiters; lock checks identity."""
        from mizu_development import ci_waits
        bounded = (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, AttributeError)
        try:
            current = self.current_details(item_id)[0]
            prior = work_current_view.blocked_waiter(self, item_id, current)
        except bounded:
            return None
        candidates = []
        for item in (current, prior):
            wait = item.get("wait") if item is not None else None
            if (item is not None and item.get("status") in lifecycle.HOLDING
                    and isinstance(wait, dict) and wait.get("kind") in ("ci", "publication_ci")):
                candidates.append(item)
        hints = {}
        for item in candidates:
            identity = waits.ci_wait_identity(item)
            if identity in hints:
                continue
            try:
                hints[identity] = ci_waits.unreachable(self, item)
            except (*bounded, KeyError):
                hints[identity] = None
        return hints

    def append_successor(self, item_id: str, *, expected_rev, build, publication=False) -> dict:
        """Run one userland-built successor against the locked head and append it.

        The shipped development policy owns the record's meaning and its
        operation checks; this host write point re-reads the head under the
        record lock, enforces the exact revision CAS, replays the recorded
        contract, checks liveness, and appends the immutable
        event with its publication.
        """
        return self._transition_cas(item_id, expected_rev, build, publication=publication)

    def _validate_record(self, previous, record):
        lifecycle.validate_transition(self, previous, record)
        if len(canonical(record)) > _event_bound(record):
            raise LimitExceeded("Work-item event exceeds byte bound")

    def _commit_transition(self, previous, record, commit, *, message):
        self._validate_record(previous, record)
        self._append_transition(previous, record, commit, record["rev"], message)

    def _append_transition(self, previous, record, commit, ordinal, message):
        notify = notices.eligible(previous) or notices.eligible(record)
        publication = work_notices.committing(self, previous, record) if notify else contextlib.nullcontext()
        with publication, commit:
            self._append_history(previous["id"], ordinal, message)

    def _retire_pending_waiters(self, item_id, current_revision):
        """Retry only exact superseded waiter revisions retained by the current view."""
        from mizu_development import ci_waits, proposal_waits

        for revision in work_current_view.retirement_revisions(self, item_id):
            if revision >= current_revision:
                raise Denied("Invalid pending work-item waiter retirement")
            item = self._history_record(item_id, revision)
            if revision == 1 and item is not None:
                item = creation.validate_record(item_id, item)["work_item"]
                previous = None
            else:
                previous = self._history_record(item_id, revision - 1)
                if revision == 2 and previous is not None:
                    previous = creation.validate_record(item_id, previous)["work_item"]
            if item is None or item.get("rev") != revision:
                raise Denied("Invalid pending work-item waiter retirement")
            if previous is not None:
                lifecycle.validate_transition(self, previous, item, verify_snapshots=False,
                                              allow_missing_proof=True)
            kind = (item.get("wait") or {}).get("kind")
            retired = (ci_waits.retire_waiter(self, item) if kind in ci_waits.KINDS else
                       proposal_waits.retire_source(self, item) if kind == proposal_waits.KIND else True)
            if retired:
                work_current_view.clear_retirement(self, item_id, revision)

    def _transition_cas(self, item_id, expected_rev, build, *, publication, bind_steps=None):
        """Build against the locked current view and append exact validated successors."""
        if type(expected_rev) is not int or expected_rev < 1:
            raise Denied("Expected revision must be a positive integer")
        ci_unreachable = self._transition_hints(item_id)
        guard = (lock(self.snapshots.root / "locks" / "publication.lock")
                 if publication or bind_steps is not None else contextlib.nullcontext())
        with guard, record_lock(self.root):
            commit = self.committing([item_id])
            work_notices.recover_locked(self)
            current = self.current(item_id)
            blocked_waiter = work_current_view.blocked_waiter(self, item_id, current) or {}
            self._retire_pending_waiters(item_id, current["rev"])
            if current["rev"] != expected_rev:
                raise Denied("Work item changed; re-read before transitioning")
            planned = []
            previous = current
            prefix = bind_steps(current) if bind_steps is not None else ()
            for offset, step in enumerate((*prefix, build)):
                message = step(previous)
                record = reduce_message(message, lambda previous=previous: previous,
                                        item_id, expected_rev + 1 + offset)
                planned.append((previous, message, record))
                previous = record
            lifecycle.check_blocked_liveness(
                self, current, blocked_waiter, ci_unreachable,
                status=planned[-1][2]["status"], reason=planned[-1][2]["reason"])
            for previous, _message, record in planned:
                self._validate_record(previous, record)
            for index, (previous, message, record) in enumerate(planned):
                if index:
                    commit = self.committing([item_id])
                self._append_transition(previous, record, commit, record["rev"], message)
            # Folding the committed suffix records any exact waiter retirement
            # interrupted after append; only those outstanding candidates are retried.
            current = self.current_details(item_id)[0]
            self._retire_pending_waiters(item_id, current["rev"])
            return record

    def transition(self, item_id: str, *, expected_rev, status, actor, reason=None,
                   wait=None, snapshot_id=None, scope=None,
                   source_refs=None, evidence=None) -> dict:
        """Append one immutable CAS event; terminal metadata wakes subscribers.

        The event states the optional descriptive scope for the item at that revision: a
        supplied scope sets it from this revision on, an omitted one inherits
        the previous revision's scope. Actor is trusted
        caller attribution, not authorization. Done records the resolved
        deployment contract. Inline evidence, delivery and snapshot proof
        are independent requirements. A doing-to-doing snapshot_id binds
        delivery; done must match it when both delivery and proof are required.
        A done call from doing or blocked with a required snapshot plans
        the exact delivery binding and done revisions together when the
        current binding differs, including replacement of an older binding.
        Every record is built and validated against the locked head before
        any append, so a validation refusal appends nothing. Synthetic
        claim/binding revisions make the caller the holder, exactly as
        explicit calls would; a holder-required contract still refuses a
        caller who is not the current holder. Only an I/O failure between
        the appends themselves can leave the intermediate revisions
        committed; a retry of done then succeeds.
        Binding, snapshot-only proof and published waits validate retained
        membership under publication.lock then the project record lock.
        Completion copies valid embedded proof or pins an independently
        retained acceptance receipt by immutable ID, never the live workspace.
        All validation precedes the exclusive atomic
        write. Stale CAS appends nothing but can replay CI delivery retirement;
        cancellation/process death releases the shared project lock. Manual
        transitions never carry wait-resolution proof; automatic reopening
        lives only in the shipped development wait policy.
        """
        build, publication, bind_steps = lifecycle.manual(
            self, item_id, status=status, actor=actor, reason=reason, wait=wait,
            snapshot_id=snapshot_id, scope=scope,
            source_refs=source_refs, evidence=evidence)
        return self._transition_cas(item_id, expected_rev, build, publication=publication,
                                    bind_steps=bind_steps)

    def audit(self, *, repair=False):
        """Replay every chain strictly and report corruption.

        The history is the authority, so no index can diverge from it:
        ``consistent`` means every chain replayed and validated. ``repair``
        discards derived work views only after that replay, and audits the
        check-job index through the project ledger.
        """
        from mizu import check_job_index
        from mizu.fs import lock

        errors = []
        count = sum(1 for _ in self.ledger_entries(recover=repair, strict=True, errors=errors))
        repaired = False
        if repair and not errors:
            with (lock(self.root / "locks" / work_current_view.RECEIPT_WAIT_LOCK),
                  lock(self.root / "locks" / closed_index.LOCK)):
                for name in work_current_view.DERIVED_FILES:
                    path = self.root / name
                    if path.exists():
                        path.unlink(missing_ok=True)
                        repaired = True
        with lock(self.root / "locks" / "check-jobs.lock"):
            jobs = check_job_index.audit(self._ledger, repair=repair, sample_limit=work_bounds.MAX_PAGE_ROWS)
        return {"items": count + len(errors), "index": "history",
                "consistent": not errors and jobs["consistent"],
                "repaired": repaired or jobs["repaired"], "check_jobs": jobs,
                "corrupt": [{"id": item_id, "error": str(exc)}
                            for item_id, exc in errors[:work_bounds.MAX_PAGE_ROWS]],
                "corrupt_count": len(errors)}

