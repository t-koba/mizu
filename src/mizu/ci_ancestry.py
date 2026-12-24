"""Host-owned progress for exact publication receipts outside a lift window.

A checkpoint commits to the exact wait, receipt and validated prefix. It is
local host evidence, not an assertion accepted from the adapter or a role.
The terminal record carries that prefix and replay checks the remaining
bounded suffix against immutable snapshot facts.
"""
from __future__ import annotations

from .errors import Denied, LimitExceeded
from .fs import DIGEST, canonical, digest, identifier, loads_finite, mkdir, safe_read, sync_dir, write_json
from .snapshot import SnapshotNotDescendant, SnapshotProofWindow
from mizu_development.work_history import _directory


_CURSOR_BYTES = 1024


def _delta(anchor, current):
    return current['ancestry']['depth'] - anchor['ancestry']['depth']


def _jump(source, remaining, *, low):
    # Leave a positive suffix even if history_index shrank since creation.
    up = source['ancestry']['up']
    bit = min(len(up), (remaining - 1).bit_length()) - 1
    # Inside the bit window follow the ordinary proof route: GC may
    # already have reclaimed manifests outside that low-bit path.
    if low:
        bit = min(bit, (remaining & -remaining).bit_length() - 1)
    if bit < 0 or up[bit] == source['id']:
        raise Denied('Incomplete publication ancestry lift')
    return up[bit], 1 << bit


def _suffix(source, remaining, previous, window, prove):
    """Try the indexed path once on entering the bit window. After hop
    exhaustion wait for a guaranteed parent walk or a single exact lift.
    """
    if remaining <= 0:
        raise SnapshotNotDescendant('Replacement must be a newer snapshot')
    bits = remaining.bit_length()
    if bits > window:
        return False
    exact = remaining.bit_count() == 1 and bits <= len(source['ancestry']['up'])
    if remaining > window and not exact and previous.bit_length() <= window:
        return False
    try:
        prove(source['id'])
    except SnapshotProofWindow:
        return False
    return True


def retention(snapshots, checker, load, anchor_id, sid, stretches):
    """Mark future proof dependencies after the initial window ran out."""
    anchor, source = load(anchor_id), load(sid)
    previous = remaining = _delta(anchor, source)
    window = snapshots.history_index
    run = []
    while not _suffix(source, remaining, previous, window, checker):
        low = remaining.bit_length() <= window
        if sid in stretches:
            # Only validated one-entry hops. Stop at bit-window entry,
            # then at the guaranteed parent suffix; a wider table ends
            # the run and must make its own exact-lift decision.
            targets, start = stretches[sid]
            stop = window if low else (1 << window) - 1
            end = min(len(targets), start + remaining - stop)
            source = targets[end - 1]
            sid = source['id']
            remaining -= end - start
            previous = remaining + 1
            run = []
            continue
        origin = source
        sid, edges = _jump(source, remaining, low=low)
        previous = remaining
        source = load(sid)
        remaining = _delta(anchor, source)
        if remaining != previous - edges:
            raise Denied('Publication ancestry lift depth mismatch')
        if len(origin['ancestry']['up']) == 1:
            stretches[origin['id']] = run, len(run)
            run.append(source)
        else:
            run = []


def _binding(item, receipt_id, snapshot_id):
    return digest(canonical([item['id'], item['rev'], item['holder'], item['wait'],
                             receipt_id, snapshot_id]))


def _sealed(body):
    return {**body, 'sha256': digest(canonical(body))}


def _valid(proof, binding):
    return (isinstance(proof, dict)
            and set(proof) == {'binding', 'source', 'frontier', 'walked', 'remaining', 'sha256'}
            and proof['binding'] == binding
            and all(type(proof[key]) is int and proof[key] > 0 for key in ('walked', 'remaining'))
            and all(isinstance(proof[key], str) and DIGEST.fullmatch(proof[key])
                    for key in ('source', 'frontier', 'sha256'))
            and _sealed({key: value for key, value in proof.items() if key != 'sha256'}) == proof)


def _check_hop(snapshot, source, proof):
    prior = _delta(source, snapshot)
    # Replay the recorded lift independently of today's window size.
    edges = proof['walked'] - prior
    remaining = proof['remaining'] + edges
    if (prior < 0 or (prior == 0 and source['id'] != snapshot['id']) or edges <= 0
            or not any(_jump(source, remaining, low=low) == (proof['frontier'], edges)
                       for low in (False, True))):
        raise Denied('Publication ancestry cursor hop mismatch')
    return proof['frontier']


def verify(store, item, receipt_id, snapshot_id, proof):
    """Replay the last prefix hop and exact suffix in one read window."""
    if (not _valid(proof, _binding(item, receipt_id, snapshot_id))
            or proof['frontier'] == snapshot_id):
        raise Denied('Invalid resumed publication ancestry proof')
    snapshots = store.snapshots
    snapshot = snapshots.get(snapshot_id)
    source = snapshot if proof['source'] == snapshot_id else snapshots.get(proof['source'])
    target = _check_hop(snapshot, source, proof)
    snapshots.verify_descendant_distance(item['wait']['snapshot_id'], target, proof['remaining'])
    return snapshot, proof['walked'] + proof['remaining'], proof


class PollProofs:
    """One restartable prefix per live wait revision and exact candidate."""

    def __init__(self, store):
        self.store = store
        self.directory = store.root / 'ci-wait-proofs'
        self.pending = False
        self.live = {}
        self.written = set()

    def generation(self):
        if not _directory(self.directory):
            return None
        info = self.directory.lstat()
        return [info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns]

    def _path(self, item, receipt_id):
        identifier(item['id'])
        return self.directory / f"{item['id']}.{item['rev']}.{receipt_id}.json"

    def _read(self, path, binding):
        try:
            # Fixed schema: four SHA-256 identities and two edge counts.
            proof = loads_finite(safe_read(self.store.root,
                                           path.relative_to(self.store.root).as_posix(), _CURSOR_BYTES))
            if _valid(proof, binding):
                return proof
        except (Denied, LimitExceeded, FileNotFoundError, ValueError, RecursionError):
            pass
        return None

    def candidate(self, item, receipt, *, advance):
        """Expose a candidate only once its saved frontier is in range."""
        receipt_id, sid = receipt['publication_id'], receipt['snapshot_id']
        path = self._path(item, receipt_id)
        binding = _binding(item, receipt_id, sid)
        if path in self.written:
            return None
        proof = self._read(path, binding)
        if proof is None and not advance:
            return None
        if advance and proof is not None:
            self.live.setdefault(item['id'], set()).add(path)
        snapshots = self.store.snapshots
        try:
            anchor = snapshots.get(item['wait']['snapshot_id'])
            original = snapshots.get(sid)
            source = original if proof is None else snapshots.get(proof['frontier'])
            distance = _delta(anchor, original)
            remaining = _delta(anchor, source)
            walked = 0
            if proof is not None:
                previous = original if proof['source'] == sid else snapshots.get(proof['source'])
                _check_hop(original, previous, proof)
                walked = proof['walked']
            if (remaining <= 0 or distance - remaining != walked
                    or (proof is not None and proof['remaining'] != remaining)):
                raise Denied('Publication ancestry cursor depth mismatch')
            if proof is not None and _suffix(
                    source, remaining, _delta(anchor, previous), snapshots.history_index,
                    lambda target: snapshots.verify_descendant_distance(anchor['id'], target, remaining)):
                # The candidate is an exact pair; every consumer rereads its
                # prefix and independently proves the suffix before use.
                return sid, receipt_id
            if advance:
                target, edges = _jump(source, remaining, low=remaining.bit_length() <= snapshots.history_index)
                if _delta(anchor, snapshots.get(target)) != remaining - edges:
                    raise Denied('Publication ancestry lift depth mismatch')
                body = {'binding': binding, 'source': source['id'], 'frontier': target,
                        'walked': walked + edges, 'remaining': remaining - edges}
                _directory(self.directory)
                mkdir(self.directory)
                sync_dir(self.store.root)
                checkpoint = _sealed(body)
                if len(canonical(checkpoint)) > _CURSOR_BYTES:
                    raise Denied('Publication ancestry cursor exceeds byte bound')
                write_json(path, checkpoint)
                self.live.setdefault(item['id'], set()).add(path)
                self.written.add(path)
        except SnapshotNotDescendant:
            return None
        except (Denied, LimitExceeded, OSError, ValueError):
            self.pending |= advance
            return None
        self.pending |= advance
        return None

    def resolve(self, item, candidate):
        sid, receipt_id = candidate
        proof = self._read(self._path(item, receipt_id), _binding(item, receipt_id, sid))
        if proof is None:
            raise Denied('Missing resumed publication ancestry proof')
        return verify(self.store, item, receipt_id, sid, proof)

    def prune(self, item=None):
        if not _directory(self.directory):
            return
        if item is None:
            paths = (path for path in self.directory.iterdir()
                     if path not in self.live.get(path.name.split('.', 1)[0], ()))
        else:
            paths = self.live.pop(item['id'], ())
        removed = False
        for path in paths:
            try:
                path.unlink()
            except FileNotFoundError:
                continue
            removed = True
        if removed:
            sync_dir(self.directory)
