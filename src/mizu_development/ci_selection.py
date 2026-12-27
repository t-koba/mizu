"""Disposable publication frontiers for polling, never terminal evidence."""
from bisect import bisect_right, insort

from mizu.errors import Denied, LimitExceeded
from mizu.snapshot import SnapshotSelection, SnapshotNotDescendant, SnapshotProofWindow, pointer_at


class _Frontier:
    """One ordered target set per distinct wait anchor, including all SHA ties."""
    def __init__(self):
        self.distances = {}
        self.targets = {}
        self.order = []
        self.retry = set()
        self.windows = set()

    def advance(self, anchor, facts, sources, removed, added):
        for sid, sha in removed:
            self.retry.discard(sid)
            self.windows.discard(sid)
            if self.distances.pop(sid, None) is not None:
                self.targets[sha].remove(sid)
                if not self.targets[sha]:
                    del self.targets[sha]
                    self.order.pop(bisect_right(self.order, sha) - 1)
        pending, self.retry = self.retry, set()
        for sid in added | pending:
            if sid == anchor:
                continue
            try:
                distance = facts.distance(anchor, sid)
            except SnapshotNotDescendant:
                # A proven negative stays excluded until the source changes.
                continue
            except SnapshotProofWindow:
                if sources[sid][1] is not None:
                    self.windows.add(sid)
                continue
            except (Denied, LimitExceeded, OSError, ValueError):
                self.retry.add(sid)
                continue
            sha = sources[sid][0]
            self.distances[sid] = distance
            if sha not in self.targets:
                insort(self.order, sha)
                self.targets[sha] = set()
            self.targets[sha].add(sid)

    def candidates(self, branch, window):
        order = self.order
        if window is not None:
            cursor, limit = window
            start = bisect_right(order, cursor[1]) if cursor and cursor[0] == branch else 0
            order = order[start:start + limit]
            order += self.order[:min(start, limit - len(order))]
        for sha in order:
            yield from sorted(self.targets[sha])


class _Branch:
    def __init__(self, snapshots):
        self.snapshots = snapshots
        self.head = None
        self.receipts = {}
        self.sources = {}
        self.facts = {}
        self.anchors = {}
        self.error = None

    def refresh(self, branch, keys):
        self.error = None
        pointer = pointer_at(self.snapshots.root, optional=True)
        try:
            head = (pointer and pointer['history'], keys.generation())
        except (Denied, LimitExceeded, OSError, ValueError):
            # Exact resolution reports the inventory error. Do not let it
            # suppress independent receipt-pinned waits.
            removed = [(sid, value[0]) for sid, value in self.sources.items()]
            self.head, self.sources, self.facts, self.receipts = None, {}, {}, {}
            return removed, set()
        if self.head == head:
            return (), set()
        facts = SnapshotSelection(self.snapshots, self.facts)
        sources = {}
        receipts = {}
        for code, identity in keys.unique_heads(branch):
            try:
                cached = self.receipts.get(code)
                if cached is None or cached[0] != identity:
                    row = keys.receipt(identity[0])
                    if (row['branch'], row['code_digest']) != (branch, code):
                        raise Denied('Publication key index receipt mismatch')
                    cached = identity, row['published_sha'], row.get('snapshot_id')
                _, sha, sid = cached
                if sid is not None:
                    if facts.binding(sid)['code_digest'] != code:
                        raise Denied('Publication snapshot digest mismatch')
                    sources[sid] = sha, identity[0]
                receipts[code] = cached
            except (Denied, LimitExceeded, OSError, ValueError) as exc:
                self.error = exc.with_traceback(None)
        self.receipts = receipts
        # Unbound receipts are discoverable only through rolling history.
        rolling = self.snapshots._history_at(pointer)[-self.snapshots.history_index:]
        for sid in rolling:
            try:
                receipt = receipts.get(facts.binding(sid)['code_digest'])
                if receipt and receipt[2] is None:
                    sources[sid] = receipt[1], None
            except (Denied, LimitExceeded, OSError, ValueError) as exc:
                self.error = exc.with_traceback(None)
        removed = [(sid, value[0]) for sid, value in self.sources.items() if sources.get(sid) != value]
        added = {sid for sid, value in sources.items() if self.sources.get(sid) != value}
        self.head = head if self.error is None else None
        self.sources = sources
        # Refresh-loaded bindings join facts proven while advancing anchors;
        # retention is then pruned to the live sources, anchors and their
        # ancestry lifts plus the current rolling window, so a proven anchor
        # and the window's unbound snapshots are not re-read for the next
        # publication.
        self.facts = {**self.facts, **facts.used}
        self._prune_facts(rolling)
        return removed, added

    def _prune_facts(self, rolling=()):
        keep, stack = {}, [sid for sid in [*self.sources, *self.anchors, *rolling]
                           if sid in self.facts]
        while stack:
            sid = stack.pop()
            if sid in keep:
                continue
            fact = self.facts[sid]
            keep[sid] = fact
            stack.extend(node for node in fact['ancestry']['up'] if node in self.facts)
        self.facts = keep


class Selection:
    """Share one source delta across waiters and both passes of a poll."""
    def __init__(self, store):
        self.store = store
        self.branches = {}
        self.current = {}

    def _frontier(self, wait, keys):
        branch, anchor = wait['branch'], wait['snapshot_id']
        if branch not in self.current:
            snapshots = self.store.snapshots
            key = branch, snapshots.history_index
            # Take ownership before mutation. Interrupted scans lose the hint
            # rather than keeping partially advanced state for the next tick.
            source = getattr(self.store, '_frontiers', {}).pop(key, None) or _Branch(snapshots)
            removed, added = source.refresh(branch, keys)
            old, source.anchors = source.anchors, {}
            facts = SnapshotSelection(snapshots, source.facts)
            self.current[branch] = source, old, facts, removed, added
            self.branches[key] = source
        source, old, facts, removed, added = self.current[branch]
        if anchor not in source.anchors:
            frontier = old.get(anchor)
            if frontier is None:
                frontier = _Frontier()
                frontier.advance(anchor, facts, source.sources, (), set(source.sources))
            else:
                frontier.advance(anchor, facts, source.sources, removed, added)
            source.anchors[anchor] = frontier
            # Bindings proven for this anchor (itself and lift nodes) join the
            # retained facts; the next refresh prunes them with the sources.
            source.facts.update(facts.used)
        return source, source.anchors[anchor]

    def proof(self, wait, sid):
        source = self.current[wait['branch']][0]
        return source.facts[sid], source.anchors[wait['snapshot_id']].distances[sid]

    def invalidate(self, wait, sid):
        # A product receipt prerequisite may have changed without changing
        # the indexed receipt. Drop the hint so it cannot block rotation.
        source = self.current[wait['branch']][0]
        source.receipts.pop(source.facts[sid]['code_digest'], None)
        source.head = None

    def candidates(self, item, keys, resume, window):
        wait = item['wait']
        source, frontier = self._frontier(wait, keys)
        for sid in frontier.candidates(wait['branch'], window):
            yield sid, sid
        if resume:
            for sid in frontier.windows:
                publication = source.sources[sid][1]
                try:
                    receipt = keys.receipt(publication)
                except (Denied, LimitExceeded, OSError, ValueError) as exc:
                    self.invalidate(wait, sid)
                    source.error = exc.with_traceback(None)
                    continue
                candidate = resume(item, receipt)
                if candidate is not None:
                    yield sid, candidate
