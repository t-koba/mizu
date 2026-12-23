"""Work store adapter backed by the replayed work queue.

The native store pages an indexed table. The queue-backed store replays the
declared work messages and exposes the surface the paging code uses: the
project's wait and CI settings, the snapshot reader, the active rows with the
caller's lock semantics, and the per-row projection.

Paging is a deliberate full replay for now: the ledger is append-only and
``read_global_messages`` refuses (never truncates) once the history exceeds
its row budget, so a page is either complete or an error. An index over
active rows can replace the replay when a real queue approaches that bound.
"""

from mizu.config import wait_ci_request_roles, wait_writer_roles
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.work_items import MAX_PROJECTION_BYTES
from mizu_development import lifecycle, open_pages, waits, work_records, work_replay, work_rows


class QueueWorkStore:
    """The page-facing store surface over one replayed work ledger.

    Reads are lock-free: every row is immutable and the ledger append-only,
    so one replay already sees a consistent state and the records lock buys
    nothing. The host write point stays responsible for writes.
    """

    def __init__(self, project, queue_query, message_lookup=None):
        self.root = project.root
        self.snapshots = project.snapshots
        self.queues = project.config.queues
        self.roles = project.roles
        self.vcs = project.config.vcs
        self.ci_wait_settings = project.vcs_settings
        self.publication_evidence = project.config.publication_evidence
        self.ci_request_roles = lambda: wait_ci_request_roles(project.config, project.roles)
        self.wait_settings = lambda: project.settings
        self.writer_roles_lookup = lambda: wait_writer_roles(project.config, project.roles)
        self._queue_query = queue_query
        self._message_lookup = message_lookup
        self._schema = work_records.declaration(project.config.queues)

    def _entries(self):
        messages = work_replay.read_global_messages(self._queue_query)
        return work_replay.project(messages, schema=self._schema,
                                   queue_query=self._queue_query,
                                   snapshot_lookup=self.snapshots.binding,
                                   message_lookup=self._message_lookup)

    def _active_rows(self, *, locked):
        # The ledger is append-only and every row immutable, so a read-only
        # replay already sees one consistent state: the lock buys nothing.
        return [entry for entry in self._entries()
                if entry["status"] in lifecycle.OPEN_STATUSES]

    def _project(self, entry):
        since = entry.get("doing_since")
        view = work_rows.projection(entry["item"], since, entry.get("blocked_since"),
                                    MAX_PROJECTION_BYTES)
        return dict(entry, id=entry["item"]), since, view

    def get(self, item_id):
        """Current record of one item, from the replay that is its authority."""
        for entry in self._entries():
            if entry["item"] == item_id:
                return self._project(entry)[0]
        raise Denied(f"Work item {item_id} has no immutable seed")

    #: The host's strict head read is the same replay read here.
    _get = get

    def has_seed(self, item_id):
        """Whether the replay holds this item's immutable seed."""
        return any(entry["item"] == item_id for entry in self._entries())

    def history_known(self, item_id):
        """Any retained work message for this identity proves its history."""
        return any(isinstance(row.get("body"), dict) and row["body"].get("item") == item_id
                   for row in work_replay.read_global_messages(self._queue_query))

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
