"""Index domain of work items."""
from __future__ import annotations


from mizu_development import ready_index

from .errors import Denied
from .ledger import Domain, rows

# Source-derived columns used by replay/audit; change_seq is index-local.
COLUMNS = ("id", "rev", "status", "holder", "created_key", "updated_key", "origin",
           "creator", "wait_kind", "doing_since", "blocked_since", "item")
_INSERT = (f"INSERT OR REPLACE INTO items({', '.join(COLUMNS)}, change_seq) "
           f"VALUES ({', '.join('?' * len(COLUMNS))}, (SELECT seq FROM item_changes))")
_TABLES = """
CREATE TABLE items(
    id TEXT PRIMARY KEY, rev INTEGER NOT NULL, status TEXT NOT NULL, holder TEXT,
    created_key INTEGER NOT NULL, updated_key INTEGER NOT NULL,
    origin TEXT, creator TEXT, wait_kind TEXT,
    doing_since TEXT, blocked_since TEXT, item TEXT NOT NULL,
    change_seq INTEGER NOT NULL);
CREATE UNIQUE INDEX items_changes ON items(change_seq);
CREATE INDEX items_open ON items(status, holder);
CREATE INDEX items_ci_wait ON items(status, wait_kind, holder);
CREATE INDEX items_closed ON items(status, updated_key DESC, id);
CREATE INDEX items_origin ON items(origin);
CREATE TABLE item_changes(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    token_key BLOB NOT NULL, seq INTEGER NOT NULL CHECK(typeof(seq)='integer' AND seq>=0));
INSERT INTO item_changes VALUES (1, randomblob(32), 0);

"""


class _Items(Domain):
    """Entries are item rows."""
    resumable = True

    def schema_for(self, source):
        # A warm or partially built index must not bypass a narrower decoder.
        fields = source.history_fields()
        return f"{self.schema}:{','.join(fields)}" if fields else self.schema

    def check_source(self, source):
        source.check_source()

    def witness(self, ledger, key):
        """A previously indexed revision is a lower bound, never a substitute for replay."""
        with ledger._connect(create=False) as db:
            if db is not None and ledger._usable(db, self):
                found = rows(db, "SELECT rev FROM items WHERE id=?", (key,))
                if found:
                    return found[0][0]
        return 0

    def done(self, db) -> set:
        return {row[0] for row in db.execute("SELECT id FROM items")}

    def put(self, db, entry) -> None:
        kind, value = entry
        if kind == "item":
            previous = db.execute(
                f"SELECT {', '.join(COLUMNS)} FROM items WHERE id=?", (value[0],)).fetchone()
            if previous and (previous[1] > value[1] or (
                    previous[1] == value[1] and previous[2] == "dropped" and value[2] != "dropped")):
                raise Denied("Work-item history lost an indexed revision")
            if previous != tuple(value):
                ready_index.replace(db, previous, value)
                db.execute("UPDATE item_changes SET seq=seq+1")
                db.execute(_INSERT, value)
        else:
            raise Denied("Invalid work-item index entry")

    def replace(self, db, key, entries) -> None:
        if not entries and db.execute("SELECT 1 FROM items WHERE id=?", (key,)).fetchone():
            raise Denied("Work-item history lost an indexed seed")
        for entry in entries:
            self.put(db, entry)

    @staticmethod
    def change_position(db):
        """The durable change generation of this persistent index.

        Returns the authentication key and the change counter. A rebuild
        replaces the key and any item change advances the counter, so both
        together fingerprint the indexed state; the key survives a process
        restart.
        """
        state = rows(db, "SELECT token_key, seq FROM item_changes WHERE singleton=1")
        if (len(state) != 1 or not isinstance(state[0][0], bytes) or len(state[0][0]) != 32
                or type(state[0][1]) is not int or state[0][1] < 0):
            raise Denied("Work-item change index incomplete; rebuild and full resync required")
        return state[0]

    def snapshot(self, db):
        """Raw contents for an audit: item rows and ready buckets."""
        if db is None:
            return {}, {}
        items = {row[0]: tuple(row) for row in db.execute(f"SELECT {', '.join(COLUMNS)} FROM items")}
        return items, ready_index.snapshot(db)


#: Bump when the derived rows or indexes change shape; the next locked use rebuilds them.
#: Version 15 removes the admission-only ready-work probe indexes.
ITEMS = _Items("items", 15, _TABLES + ready_index.TABLES)
