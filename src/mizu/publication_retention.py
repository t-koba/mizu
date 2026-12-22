"""Writer-owned, reference-based end of life for publication receipts.

A receipt is removed only when the receipt writer can prove, from bounded
local APIs, that nothing references it. References come from retained
snapshots (exact code digest, any branch), pending CI requests (exact
publication ID), retained CI acceptance objects and declared queue citations,
pending work-item waits (exact CI or proposal-merge publication
ID, a publication CI wait's branch/digest, or a snapshot-bearing receipt for
its branch and a strict descendant), every durable work-item history dependency
on an exact receipt, a lineage observation bound to the configured promotion
target, the newest receipt of each branch, and the receipt an asserted branch
line continues from, transitively.
The incoming receipt is always in that reference set.

Collection removes indexed entries and key IDs and refreshes
the stamp after an fsync'd unlink, so no format or generation changes. A
retired receipt retires its creation-time CI seek proof as the receipt is
unlinked, and an aborted collection retires the proofs of the receipts it
already unlinked; proof unlink is best effort.
Bounds: every discovery API is bounded by the configured
``publication_evidence`` policy; each victim is re-read with the 8 KiB
no-follow bound and its saved SHA-256 and listing metadata are checked before
unlink. Trust: only local durable evidence is read; branch heads are never
inferred or polled. Retry/cancellation: collection runs under the writer's key
index lock; an incomplete discovery, missing/corrupt/busy evidence, a changed
current index or a failed unlink stops further removals.
An obsolete index raises instead of pinning. A crash
between unlink and index commit leaves a stale stamp; the next writer rebuilds
the index from the directory, never deletes on that basis alone.
"""
from __future__ import annotations

import datetime as dt
from contextlib import ExitStack
import tomllib
from pathlib import Path

from . import lineage
from .config import CiRequestEvidence
from .errors import Busy, Denied, LimitExceeded
from mizu_development import lifecycle
from .fs import canonical, digest, lock, safe_read, sync_dir

#: Any of these means a reference could not be established: pin, never delete.
UNCERTAIN = (Denied, LimitExceeded, OSError, ValueError, TypeError,
             AttributeError, KeyError)


class Uncertain(Exception):
    """Reference discovery is incomplete; collection must be skipped."""


def _project_lineage_target(project_root: Path):
    """Read the trusted configured promotion target, or None when absent."""
    try:
        raw = safe_read(project_root, "project.toml", 65536)
    except FileNotFoundError:
        return None
    except UNCERTAIN as exc:
        raise Uncertain from exc
    try:
        settings = tomllib.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise Uncertain from exc
    if not isinstance(settings, dict):
        raise Uncertain
    vcs = settings.get("vcs")
    if vcs is None:
        return None
    if not isinstance(vcs, dict):
        raise Uncertain
    return lineage.check_target(vcs.get("lineage_target"))


def snapshot_roots(project, manifests, waits, resolutions):
    """Snapshot roots of all retained receipts and lift reads needed by waits.

    Ambiguity forbids polling, not retention. Missing or invalid evidence must
    prevent GC instead of hiding a root. Inventory and proofs use existing bounds.
    """
    from . import ci_ancestry
    from .publication import ReceiptKeyObservation
    from .snapshot import SnapshotNotDescendant, SnapshotProofWindow
    observation = ReceiptKeyObservation(project.root, project.config.publication_evidence,
                                        all_receipts=True)
    roots, proof_reads, checkers, stretches = set(), set(), {}, {}
    def load(sid):
        if sid not in manifests:
            raise Denied("Missing publication ancestry manifest")
        proof_reads.add(sid)
        return manifests[sid]

    for receipt in observation.retained_receipts():
        sid = receipt["snapshot_id"]
        if manifests.get(sid, {}).get("code_digest") != receipt["code_digest"]:
            raise Denied("Missing or mismatched retained publication snapshot")
        roots.add(sid)
        for anchor in waits.get(receipt["branch"], set()) | resolutions.get(receipt["publication_id"], set()):
            if anchor not in checkers:
                checkers[anchor] = project.snapshots._descendant_distance_from(anchor, load_record=load)
            checker = checkers[anchor]
            try:
                try:
                    checker(sid)
                except SnapshotProofWindow:
                    ci_ancestry.retention(project.snapshots, checker, load, anchor, sid, stretches)
            except SnapshotNotDescendant:
                continue
    return roots, proof_reads


def _snapshot_digests(snapshots, policy):
    """Exact code digests of every retained published snapshot."""
    try:
        history_ids = snapshots._history_ids()
        if len(history_ids) > policy.record_limit:
            raise Uncertain
        return {snapshots.binding(snapshot_id)["code_digest"]
                for snapshot_id in history_ids}
    except UNCERTAIN as exc:
        raise Uncertain from exc


def _ci_store(project_root: Path, policy):
    """Bounded CI request view for discovery and retirement."""
    from .ci_requests import CiRequests
    return CiRequests(project_root, policy=CiRequestEvidence(
        name_processing_limit=policy.name_processing_limit,
        record_limit=policy.record_limit))


def _ci_requests(project_root: Path, policy, publication_ids):
    """Publication IDs named by a recorded CI request, or an uncertain set."""
    ci = _ci_store(project_root, policy)
    try:
        if not publication_ids:
            return set()
        pages = ci.matching_many(
            {publication_id: ([publication_id], dt.date.min)
             for publication_id in publication_ids})
        referenced = set()
        for publication_id in publication_ids:
            page = pages.get(publication_id)
            if not isinstance(page, dict) or page.get("incomplete"):
                raise Uncertain
            if page.get("items") or ci.pending_batch(publication_id) is not None:
                referenced.add(publication_id)
        return referenced
    except UNCERTAIN as exc:
        raise Uncertain from exc


def _work_item_refs(items, policy, candidates):
    """Collect replay pins and live ancestry anchors in one validated pass.

    Don't page the ledger: rebuilding it could wait for queues.lock under
    publication.lock. Direct history reads refuse pending operations.
    """
    pinned, anchors, remaining = set(), set(), policy.record_limit
    try:
        for item_id, _, revisions in items._iter_items(
                recover=False, name_limit=policy.name_processing_limit):
            remaining -= 1 + len(revisions)  # seed and ordinary revisions
            if remaining < 0:
                raise Uncertain
            retirement = {}
            for current in items._iter_chain(item_id, history_revisions=revisions,
                                             retirement=retirement):
                evidence = (current.get("wait_resolution") or {}).get("evidence")
                for value in (current.get("wait"), evidence):
                    if isinstance(value, dict) and value.get("publication_id") in candidates:
                        pinned.add(value["publication_id"])
            live = retirement["head"]
            wait = live.get("wait") or {}
            if live["status"] in lifecycle.HOLDING and wait.get("kind") == "publication_ci":
                anchors.add((wait["branch"], wait["code_digest"], wait["snapshot_id"]))
    except (Busy, *UNCERTAIN) as exc:
        raise Uncertain from exc
    return pinned, anchors


def _candidates(store, entries, incoming):
    """Validate each prospective entry against one bounded byte read.

    An unreadable, oversized, changed or invalid receipt is pinned: it may
    hold a reference this collector cannot see, so it is never a victim.
    """
    from . import publication as module
    Publication = module.Publication
    project_root = Path(store.root).parent.parent
    incoming_key = ((incoming["record"]["publication_id"], incoming["kind"])
                    if incoming is not None else None)
    candidates = []
    for entry in entries:
        publication_id = entry["publication_id"]
        kind = entry["kind"]
        name = module._receipt_file_name(publication_id, kind)
        candidate = {"entry": entry, "id": publication_id, "kind": kind,
                     "name": name, "valid": False, "record": None,
                     "raw": None, "sha": None,
                     "incoming": (incoming_key == (publication_id, kind))}
        if candidate["incoming"]:
            raw, record = incoming["raw"], incoming["record"]
            sha = digest(raw)
        else:
            try:
                raw = safe_read(store.root, name, module.RECORD_BYTES)
            except UNCERTAIN:
                candidates.append(candidate)
                continue
            sha = digest(raw)
            try:
                record = Publication._validated_receipt(
                    Publication._receipt_store_for_id(project_root, publication_id),
                    publication_id, observed={kind: (raw, sha)})
            except UNCERTAIN:
                candidates.append(candidate)
                continue
        if sha != entry["sha256"]:
            candidates.append(candidate)
            continue
        try:
            metadata = module._index_metadata(record)
        except UNCERTAIN:
            candidates.append(candidate)
            continue
        if any(entry[field] != value for field, value in metadata.items()):
            candidates.append(candidate)
            continue
        candidate.update(valid=True, record=record, raw=raw, sha=sha)
        candidates.append(candidate)
    return candidates


def _may_follow(snapshots, checkers, anchor, sid):
    from .snapshot import SnapshotNotDescendant
    if sid == anchor:
        return True
    if anchor not in checkers:
        checkers[anchor] = snapshots._descendant_distance_from(anchor)
    try:
        checkers[anchor](sid)
        return True
    except SnapshotNotDescendant:
        return False


def _references(store, policy, candidates):
    """Return IDs that must be retained, or raise ``Uncertain``."""
    from .ledger import Ledger
    from .publication import _check_snapshot_binding, _snapshot_store
    from .work_items import HISTORY_QUEUE, _HISTORY_MAX_DECL, WorkItems
    project_root = Path(store.root).parent.parent
    pinned = {candidate["id"] for candidate in candidates if candidate["incoming"]}
    pinned.update(candidate["id"] for candidate in candidates if not candidate["valid"])
    # Newest per branch uses the recorded instant when present, otherwise
    # order zero, with the publication ID breaking equal instants.
    newest = {}
    for candidate in candidates:
        entry = candidate["entry"]
        key = (entry["order"], candidate["id"])
        current = newest.get(entry["branch"])
        if current is None or key > current:
            newest[entry["branch"]] = key
    pinned.update(value[1] for value in newest.values())
    # A retained receipt keeps the receipt its line continues from: the line
    # is followed receipt by receipt, so the pin is transitive.
    by_id = {candidate["id"]: candidate for candidate in candidates}
    pending_ids = list(pinned)
    while pending_ids:
        candidate = by_id.get(pending_ids.pop())
        if candidate is None or not candidate["valid"]:
            continue
        parent = (candidate["record"] or {}).get("branch_parent")
        if isinstance(parent, str) and parent not in pinned:
            pinned.add(parent)
            pending_ids.append(parent)

    snapshots = _snapshot_store(project_root)
    digests = _snapshot_digests(snapshots, policy)
    pinned.update(candidate["id"] for candidate in candidates
                  if candidate["entry"]["code_digest"] in digests)
    # The incoming receipt is already pinned and its proof is created only
    # after discovery (before exposure under the same locks); a brand-new ID
    # cannot have CI requests yet, so its missing proof must not pin others.
    pinned.update(_ci_requests(project_root, policy,
                               [candidate["id"] for candidate in candidates
                                if not candidate["incoming"]]))

    history_candidates = {candidate["id"] for candidate in candidates} - pinned
    if not history_candidates:
        return pinned
    items = WorkItems(project_root, snapshots, Ledger(project_root),
                      queues={HISTORY_QUEUE: _HISTORY_MAX_DECL},
                      publication_evidence=policy)
    historical, live_anchors = _work_item_refs(items, policy, history_candidates)
    pinned.update(historical)
    wait_keys, anchors, checkers = set(), {}, {}
    for branch, code_digest, sid in live_anchors:
        wait_keys.add((branch, code_digest))
        anchors.setdefault(branch, set()).add(sid)
    for candidate in candidates:
        record = candidate["record"] or {}
        if "snapshot_id" not in record:
            continue
        branch, sid = record["branch"], record["snapshot_id"]
        key = (branch, record["code_digest"])
        if key in wait_keys:
            continue
        try:
            _check_snapshot_binding(snapshots, record)
            if any(_may_follow(snapshots, checkers, anchor, sid) for anchor in anchors.get(branch, ())):
                wait_keys.add(key)
        except UNCERTAIN:
            # Unknown binding or ancestry cannot authorize retirement.
            pinned.add(candidate["id"])
            if branch in anchors:
                wait_keys.add(key)
    # Do not manufacture uniqueness by retiring another receipt of a wait's key.
    pinned.update(candidate["id"] for candidate in candidates
                  if (candidate["entry"]["branch"], candidate["entry"]["code_digest"]) in wait_keys)

    target = _project_lineage_target(project_root)
    if target is not None:
        for candidate in candidates:
            record = candidate["record"]
            if record is None or "lineage" not in record:
                continue
            try:
                fact = lineage.validate(record["lineage"], record["published_sha"])
            except UNCERTAIN as exc:
                raise Uncertain from exc
            if (fact is not None and fact["schema"] == lineage.BOUND_SCHEMA
                    and fact["expected_repository"] == target["repository"]
                    and fact["expected_remote"] == target["remote"]
                    and fact["expected_target_ref"] == target["target_ref"]
                    and fact["expected_version"] == target["version"]):
                pinned.add(candidate["id"])
    return pinned


def without_receipts(entries, keys, removed):
    """Project entry/key removals, preserving the existing index key order."""
    remaining = [entry for entry in entries if entry["publication_id"] not in removed]
    projected = []
    for key in keys:
        ids = [value for value in key["publication_ids"] if value not in removed]
        if ids:
            projected.append({**key, "publication_ids": ids})
    return remaining, projected


def collect(store, policy, index, entries, keys, incoming):
    """Remove proven-unreferenced receipts, or return None without changes.

    ``store`` is the writer store holding the key index lock; ``index`` is the
    coherent current index view, ``entries``/``keys`` the prospective append
    and ``incoming`` the receipt being written (``record``, ``kind``, ``raw``).
    The caller removes the returned IDs from its append. Nothing is
    deleted unless the remaining index fits the byte capacity and every
    victim still matches its indexed witness.
    """
    # A prior write may have committed a receipt's retirement but failed to
    # unlink its seek proof. Retry that bounded witness before discovery so
    # the next clean write finishes the retirement. CI availability must never
    # deny the publication write, so uncertainty here only skips the retry.
    try:
        _ci_store(Path(store.root).parent.parent, policy).retry_retire_pending()
    except (Busy, *UNCERTAIN):
        pass
    from . import publication as module
    # The per-publication lock file may already have changed the directory
    # stamp after the writer captured ``before_stamp``; pin the current one.
    observed_stamp = module._directory_stamp(store.root)
    candidates = _candidates(store, entries, incoming)
    try:
        pinned = _references(store, policy, candidates)
    except Uncertain:
        return None
    if all(candidate["id"] in pinned for candidate in candidates):
        return None
    # Both publication writers already hold publication.lock and the key
    # index lock. Never wait on another store or recover pending operations.
    from . import acceptance
    from .kernel.queues import QueueStore
    root = Path(store.root).parent.parent
    with ExitStack() as locks:
        try:
            locks.enter_context(lock(root / "locks/acceptance.lock", blocking=False))
            limit = min(policy.record_limit, policy.name_processing_limit)
            pinned.update(acceptance.publication_pins(root, limit))
            queues = QueueStore(root, store.queues)
            declared = [q for q in queues.queues.values() if q.publication_refs]
            if declared:
                locks.enter_context(lock(root / "locks/queues.lock", blocking=False))
                names = iter(range(policy.name_processing_limit))
                records = iter(range(policy.record_limit))
                for queue in declared:
                    pinned.update(queues.publication_pins(queue, names=names, records=records))
        except (Busy, RecursionError, *UNCERTAIN):
            return None
        return _retire(store, policy, index, entries, keys, candidates, pinned, observed_stamp)


def _retire(store, policy, index, entries, keys, candidates, pinned, observed_stamp):
    from . import publication as module
    victims = sorted(
        (candidate for candidate in candidates
         if candidate["valid"] and not candidate["incoming"]
         and candidate["id"] not in pinned),
        key=lambda candidate: (candidate["entry"]["order"], candidate["id"]))
    if not victims:
        return None
    # Every proven-free receipt is a victim: a collection is driven by
    # references, not by an age or count rule, and removing the whole proven
    # set keeps a later write from repeating the same bounded discovery.
    removed = {candidate["id"] for candidate in victims}
    remaining_entries, remaining_keys = without_receipts(entries, keys, removed)
    value = {"schema": module.KEY_INDEX_SCHEMA, "stamp": index["stamp"],
             "entries": remaining_entries, "keys": remaining_keys,
             "incomplete": index["incomplete"]}
    if (not removed
            or len(canonical({**value, "stamp": [2 ** 63 - 1, 2 ** 63 - 1]}))
            > module.KEY_INDEX_BYTES):
        return None
    # The index and directory must still describe exactly the witnesses used
    # above; another writer or an out-of-band name change invalidates them.
    # An obsolete index raises instead of pinning.
    try:
        current = module.Publication._read_key_index(store, policy)
    except UNCERTAIN:
        return None
    if current is None or canonical(current) != canonical(index):
        return None
    if module._directory_stamp(store.root) != observed_stamp:
        return None
    for candidate in candidates:
        if candidate["id"] not in removed:
            continue
        try:
            raw = safe_read(store.root, candidate["name"], module.RECORD_BYTES)
        except UNCERTAIN:
            return None
        if digest(raw) != candidate["sha"]:
            return None
        try:
            record = module._parse_record(raw, candidate["kind"], candidate["id"])
            if candidate["kind"] == "external":
                record = module._external_record(record, candidate["id"])
        except UNCERTAIN:
            return None
        if any(candidate["entry"][field] != expected
               for field, expected in module._index_metadata(record).items()):
            return None
    ci = _ci_store(Path(store.root).parent.parent, policy)
    unlinked = set()
    for candidate in candidates:
        if candidate["id"] not in removed:
            continue
        try:
            (Path(store.root) / candidate["name"]).unlink()
        except OSError:
            # Keep the append and any capacity refusal consistent with the
            # removals already made. Their proofs were retired at unlink.
            break
        unlinked.add(candidate["id"])
        # Retire the proof at the unlink, not in a later sweep: an interruption
        # before the index commit must not orphan it. Surviving receipts keep
        # their proofs and first-lookup path. _seek_retire is best effort.
        ci._seek_retire(candidate["id"])
    if not unlinked:
        return None
    sync_dir(store.root)
    return unlinked
