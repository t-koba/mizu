"""Host-owned progress for exact publication receipts outside a lift window.

A checkpoint commits to the exact wait, receipt and validated prefix. It is
local host evidence, not an assertion accepted from the adapter or a role.
The terminal record carries that prefix and replay checks the remaining
bounded suffix against immutable snapshot facts.
"""
from __future__ import annotations

from .errors import Denied, LimitExceeded
from .fs import DIGEST, canonical, digest, identifier, loads_finite, mkdir, safe_read, sync_dir, write_json
from .work_items import _directory


_CURSOR_BYTES = 1024


def _delta(snapshots, anchor, current):
    fact = snapshots._ancestry(current)
    base = snapshots._ancestry(anchor)
    if fact is not None:
        if base is not None and base['base'] == fact['base']:
            return fact['depth'] - base['depth']
        if 'ancestry' not in anchor and fact['base'] == anchor['id']:
            return fact['depth']
    raise Denied('Incomplete publication ancestry facts')


def _jump(snapshots, source):
    fact = snapshots._ancestry(source)
    if fact and fact['up'] and fact['up'][0] == source.get('parent'):
        for offset, target in enumerate(reversed(fact['up']), 1):
            edges = 1 << (len(fact['up']) - offset)
            if target is not None and edges <= fact['depth']:
                if target == source['id']:
                    break
                return target, edges
    raise Denied('Incomplete publication ancestry lift')


def retention(snapshots, checker, load, anchor_id, sid):
    """Mark future proof dependencies from GC's already validated inventory."""
    anchor, source = load(anchor_id), load(sid)
    while sid != anchor_id:
        remaining = _delta(snapshots, anchor, source)
        if remaining.bit_length() <= snapshots.history_index or remaining <= 0:
            checker(sid)
            return
        sid, edges = _jump(snapshots, source)
        source = load(sid)
        if _delta(snapshots, anchor, source) != remaining - edges:
            raise Denied('Publication ancestry lift depth mismatch')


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


def _check_hop(snapshots, snapshot, source, proof):
    target, edges = _jump(snapshots, source)
    prior = -_delta(snapshots, snapshot, source)
    if (prior < 0 or (prior == 0 and source['id'] != snapshot['id'])
            or target != proof['frontier'] or prior + edges != proof['walked']):
        raise Denied('Publication ancestry cursor hop mismatch')
    return target


def verify(store, item, receipt_id, snapshot_id, proof):
    """Replay the last prefix hop and exact suffix in one read window."""
    if (not _valid(proof, _binding(item, receipt_id, snapshot_id))
            or proof['frontier'] == snapshot_id):
        raise Denied('Invalid resumed publication ancestry proof')
    snapshots = store.snapshots
    snapshot = snapshots.get(snapshot_id)
    source = snapshot if proof['source'] == snapshot_id else snapshots.get(proof['source'])
    target = _check_hop(snapshots, snapshot, source, proof)
    snapshots.verify_descendant_distance(item['wait']['snapshot_id'], target, proof['remaining'],
                                         lifts_only=True)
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
            distance = _delta(snapshots, anchor, original)
            remaining = _delta(snapshots, anchor, source)
            walked = 0
            if proof is not None:
                previous = original if proof['source'] == sid else snapshots.get(proof['source'])
                _check_hop(snapshots, original, previous, proof)
                walked = proof['walked']
            if (remaining <= 0 or distance - remaining != walked
                    or (proof is not None and proof['remaining'] != remaining)):
                raise Denied('Publication ancestry cursor depth mismatch')
            if remaining.bit_length() <= snapshots.history_index:
                if proof is None:
                    raise Denied('Publication ancestry cursor has no prefix')
                # The candidate is an exact pair; every consumer rereads its
                # prefix and independently proves the suffix before use.
                return sid, receipt_id
            if advance:
                target, edges = _jump(snapshots, source)
                if _delta(snapshots, anchor, snapshots.get(target)) != remaining - edges:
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
