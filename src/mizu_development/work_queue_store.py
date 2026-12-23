"""Work store adapter backed by the replayed work queue.

The native store pages an indexed table. The queue-backed store replays the
declared work messages and exposes the small surface the paging code uses:
the snapshot reader, the active rows with the caller's lock semantics, and
the per-row projection.

Paging is a deliberate full replay for now: the ledger is append-only and
``read_global_messages`` refuses (never truncates) once the history exceeds
its row budget, so a page is either complete or an error. An index over
active rows can replace the replay when a real queue approaches that bound.
"""

from mizu.work_items import MAX_PROJECTION_BYTES
from mizu_development import lifecycle, work_records, work_replay, work_rows


class QueueWorkStore:
    def __init__(self, project, queue_query, message_lookup=None):
        self.snapshots = project.snapshots
        self.wait_settings = lambda: project.settings
        self._queue_query = queue_query
        self._message_lookup = message_lookup
        self._schema = work_records.declaration(project.config.queues)

    def _active_rows(self, *, locked):
        # The ledger is append-only and every row immutable, so a read-only
        # replay already sees one consistent state: the lock buys nothing.
        messages = work_replay.read_global_messages(self._queue_query)
        views = work_replay.project(messages, schema=self._schema,
                                    queue_query=self._queue_query,
                                    snapshot_lookup=self.snapshots.binding,
                                    message_lookup=self._message_lookup)
        return [view for view in views if view["status"] in lifecycle.OPEN_STATUSES]

    def _project(self, entry):
        since = entry.get("doing_since")
        view = work_rows.projection(entry["item"], since, entry.get("blocked_since"),
                                    MAX_PROJECTION_BYTES)
        return dict(entry, id=entry["item"]), since, view
