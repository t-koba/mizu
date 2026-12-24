"""Work store adapter served from the work_history replay.

``queues/work_history`` is the authority for work items: immutable records
written by the host, replayed and validated on read. This adapter is the
project's work store: it serves the surface the paging, ready and change code
uses from that history and owns the write surface, appending validated records
to the history. Reads delegate to the history reader
(:class:`mizu_development.work_history.WorkItems`).

Pages share one derived current-item view (``work_current_view``): rows are
served at one exact history position, advanced by the messages appended
since, and rebuilt by the validating replay when anything does not match.
Single-item reads follow that item's own chain instead of the view, so their
cost is proportional to the item's history, not the project's.
"""

import contextlib

from mizu import lock_diagnostics
from mizu.config import wait_ci_request_roles, wait_writer_roles
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import canonical, digest, identifier, lock, reuse_owned_locks
from mizu.kernel import QueueStore
from mizu.smoke_refs import record_lock, require_pairs
from mizu_development.work_history import (HISTORY_QUEUE, HISTORY_RETIREMENT_ORDINAL, MAX_PROJECTION_BYTES,
                             MAX_REVISIONS, WorkItems, _event_bound, _history_decl, _link,
                             _pointer, _predecessors, _present, history_id)
from mizu_development import (creation, history_fields, lifecycle, notices, open_pages, waits,
                              work_bounds, work_current_view, work_notices, work_rows)
from mizu_development.wait_resolutions import reduce_message


class QueueWorkStore:
    """The page-facing store surface over the replayed work-history queue.

    Reads are lock-free: the history is append-only and every record
    immutable, so one stable replay already sees a consistent state.
    """

    def __init__(self, project, reader=None, *, queues=None):
        self.root = project.root
        self.snapshots = project.snapshots
        self.roles = project.config.roles
        self.ci_wait_settings = project.vcs_settings
        self.publication_evidence = project.config.publication_evidence
        self.record_kinds = project.config.record_kinds
        self.completion_evidence = project.config.completion_evidence
        self.ci_request_roles = lambda: wait_ci_request_roles(project.config, project.roles)
        self.wait_settings = lambda: project.settings
        self.writer_roles_lookup = lambda: wait_writer_roles(project.config, project.roles)
        selected_queues = project.config.queues if queues is None else queues
        source = reader
        while isinstance(source, QueueWorkStore):
            source = source._work
        if source is None:
            source = WorkItems(
                self.root, self.snapshots, vcs=project.config.vcs,
                queues=selected_queues, roles=project.config.roles,
                completion_evidence=project.config.completion_evidence,
                writer_roles_lookup=lambda: wait_writer_roles(project.config, project.roles),
                wait_settings=lambda: project.settings,
                ci_wait_settings=project.vcs_settings,
                ci_request_settings=project.config.ci_requests,
                ci_request_roles=lambda: wait_ci_request_roles(project.config, project.roles),
                record_kinds=project.config.record_kinds,
                publication_evidence=project.config.publication_evidence,
                effective_verification_projection=project.effective_verification_projection)
        self._work = source
        self.queues = selected_queues
        #: The project ledger, which still owns the check-job index.
        self._ledger = project.ledger
        self.effective_verification_projection = self._work.effective_verification_projection
        self._rows = None

    @property
    def vcs(self):
        return self._work.vcs

    @vcs.setter
    def vcs(self, value):
        self._work.vcs = value

    @vcs.deleter
    def vcs(self):
        del self._work.vcs

    @property
    def queues(self):
        return self._work.queues

    @queues.setter
    def queues(self, value):
        self._work.queues = value

    @queues.deleter
    def queues(self):
        del self._work.queues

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
        from mizu_development import ci_waits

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
               smoke_refs=None, source_refs=None, base=None) -> dict:
        item_id = creation.create_id(actor, idempotency_key)
        creation.validate_origin(origin)
        with lock_diagnostics.operation("write"), record_lock(self.root):
            commit = self.committing([item_id])
            existing = self._creation_record(item_id)
            if existing is not None or base is None:
                record = creation.direct(item_id, existing, actor=actor, idempotency_key=idempotency_key,
                                         title=title, origin=origin, description=description,
                                         scope=scope, smoke_refs=smoke_refs, source_refs=source_refs)
            else:
                record = self._requested_seed(base, item_id, actor=actor,
                                              idempotency_key=idempotency_key, title=title,
                                              origin=origin, description=description, scope=scope,
                                              smoke_refs=smoke_refs, source_refs=source_refs)
            if existing is not None:
                self._validate_seed_replay(record["work_item"])
                return {"record": record, "created": False}
            if smoke_refs is not None:
                require_pairs(self.root, smoke_refs)
            with commit:
                self._append_history(item_id, 1, record)
            return {"record": record, "created": True}

    def _requested_seed(self, record, item_id, *, actor, idempotency_key, title, origin,
                        description, scope, smoke_refs, source_refs) -> dict:
        """Accept a writer's creation record only if it is exactly the requested seed."""
        record = creation.validate_record(item_id, record)
        seed = record["work_item"]
        expected = creation.make_seed(
            item_id, title, origin, seed["created_at"], description=description,
            scope=scope, smoke_refs=smoke_refs, source_refs=source_refs)
        if record != {"kind": "direct", "actor": actor,
                      "idempotency_key": idempotency_key, "work_item": expected}:
            raise Denied("Work writer returned a mismatched creation record")
        return record

    def require_writes_allowed(self):
        # Selection belongs to retention. Even a broken marker excludes native writes.
        if _present(self.root / "smoke-ownership.json"):
            raise Denied("Smoke ownership marker prohibits native work-item writes")

    def committing(self, item_ids):
        self.require_writes_allowed()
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

    def _transition_ci_unreachable(self, item_id: str):
        """Gather one transition's CI hint from the target alone, outside any lock.

        ``None`` means the durable index could not be verified; an empty
        mapping means the target is not a held CI waiter. Otherwise the
        mapping holds one exact wait identity and its answer, where ``None``
        is a legitimate still-pending result from an adapter query.
        """
        from mizu_development import ci_waits
        bounded = (Denied, LimitExceeded, OSError, ValueError, TypeError, AttributeError)
        try:
            item = self._head_record(item_id, verify_snapshots=False)
        except bounded:
            return None
        wait = item.get("wait")
        if (item.get("status") not in lifecycle.HOLDING
                or not isinstance(wait, dict)
                or wait.get("kind") not in ("ci", "publication_ci")):
            return {}
        try:
            reason = ci_waits.unreachable(self, item)
        except (*bounded, KeyError):
            # An unanswered adapter keeps the wait pending; only an
            # unverifiable index may justify refusing a held CI waiter.
            reason = None
        return {waits.ci_wait_identity(item): reason}

    def append_successor(self, item_id: str, *, expected_rev, build, publication=False) -> dict:
        """Run one userland-built successor against the locked head and append it.

        The shipped development policy owns the record's meaning and its
        operation checks; this host write point re-reads the head under the
        record lock, enforces the exact revision CAS, replays the recorded
        contract, checks live pairs and liveness, and appends the immutable
        event with its publication.
        """
        return self._transition_cas(item_id, expected_rev, build, publication=publication)

    def _commit_transition(self, previous, record, commit, *, message):
        lifecycle.validate_transition(self, previous, record)
        if len(canonical(record)) > _event_bound(record):
            raise LimitExceeded("Work-item event exceeds byte bound")
        self._append_transition(previous, record, commit, record["rev"], message)

    def _append_transition(self, previous, record, commit, ordinal, message):
        notify = notices.eligible(previous) or notices.eligible(record)
        publication = work_notices.committing(self, previous, record) if notify else contextlib.nullcontext()
        with publication, commit:
            self._append_history(previous["id"], ordinal, message)

    def _transition_cas(self, item_id, expected_rev, build, *, publication, retirement=None):
        """Build against locked exact history, validate and append one successor."""
        from mizu_development.ci_waits import retire_waiter
        if type(expected_rev) is not int or expected_rev < 1:
            raise Denied("Expected revision must be a positive integer")
        # Only the target peek may query CI. Locked liveness checks its identity.
        ci_unreachable = self._transition_ci_unreachable(item_id)
        guard = (lock(self.snapshots.root / "locks" / "publication.lock")
                 if publication else contextlib.nullcontext())
        with guard, record_lock(self.root):
            commit = self.committing([item_id])
            work_notices.recover_locked(self)
            superseded_ci = []
            replay = False
            if expected_rev == MAX_REVISIONS:
                if retirement is None:
                    raise Denied("Transition requires explicit retirement")
                request = retirement(expected_rev)
                state = {}
                for current in self._iter_chain(item_id, retirement=state, superseded_ci=superseded_ci):
                    pass
                message, record = lifecycle.retire(current, request, state)
                replay = state["record"] is not None
                if not replay:
                    require_pairs(self.root, current.get("smoke_refs", []))
                    self._append_transition(current, record, commit, HISTORY_RETIREMENT_ORDINAL, message)
            else:
                blocked_waiter = {}
                current, _, _ = self._current_hold(
                    item_id, blocked_waiter=blocked_waiter,
                    superseded_ci=superseded_ci)
                if current["rev"] != expected_rev:
                    for waiter in superseded_ci:
                        retire_waiter(self, waiter, replay=True)
                    raise Denied("Work item changed; re-read before transitioning")
                message = build(current)
                record = reduce_message(message, lambda: current, item_id, expected_rev + 1)
                lifecycle.check_blocked_liveness(self, current, blocked_waiter, ci_unreachable,
                                                 status=record["status"], reason=record["reason"])
                if record.get("smoke_refs") is not None:
                    require_pairs(self.root, record["smoke_refs"])
                if record["wait"] is not None:
                    require_pairs(self.root, record["wait"].get("smoke_refs", []))
                self._commit_transition(current, record, commit, message=message)
            retire_waiter(self, current, replay=replay)
            for waiter in superseded_ci:
                retire_waiter(self, waiter, replay=True)
            return record

    def transition(self, item_id: str, *, expected_rev, status, actor, reason=None,
                   wait=None, snapshot_id=None, scope=None, smoke_refs=None,
                   source_refs=None, evidence=None) -> dict:
        """Append one immutable CAS event; terminal metadata wakes subscribers.

        The event states the optional descriptive scope for the item at that revision: a
        supplied scope sets it from this revision on, an omitted one inherits
        the previous revision's scope. Actor is trusted
        caller attribution, not authorization. Done records the resolved
        deployment contract. Inline evidence, delivery and snapshot proof
        are independent requirements. A doing-to-doing snapshot_id binds
        delivery; done must match it when both delivery and proof are required.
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
        build, publication, retirement = lifecycle.manual(
            self, item_id, status=status, actor=actor, reason=reason, wait=wait,
            snapshot_id=snapshot_id, scope=scope, smoke_refs=smoke_refs,
            source_refs=source_refs, evidence=evidence)

        return self._transition_cas(
            item_id, expected_rev, build, publication=publication,
            retirement=retirement)

    def _recover_history(self):
        return self._work._recover_history()

    def check_source(self):
        """Verify the work queues are present and readable."""
        return self._work.check_source()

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

    def _validate_seed_replay(self, seed):
        return self._work._validate_seed_replay(seed)

    def _current_hold(self, item_id, **options):
        return self._work._current_hold(item_id, **options)

    def _head_record(self, item_id, **options):
        return self._work._head_record(item_id, **options)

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
