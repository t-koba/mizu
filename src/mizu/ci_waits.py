"""Snapshot- or receipt-pinned work-item CI waits; host-only observation, never publication.

At most poll_max_ci_wait_targets adapter calls per due tick, rotating by exact branch/SHA.
Ledger scans stream with O(limit) retained rows. Evidence is create-only, bounded
and no-follow; exact digest acknowledgements follow successful run completion.
All decisions still belong to the holder: neither observation nor ack transitions
an item. Missing/invalid evidence fails closed; interrupted delivery replays.
"""
from __future__ import annotations

import contextlib
import heapq
import json
import os
import uuid
from dataclasses import asdict
from time import time

from . import ci_ancestry, delivery_settlement, held_fact_events, lineage, vcs
from .ci_requests import CiRequests
from .errors import Busy, ConfigError, Denied, LimitExceeded, MissingPublicationReceipt
from .fs import (DIGEST, MAX_FRAME, PREVIEW_BYTES, canonical, digest, identifier, loads_finite, lock,
                 mkdir, reuse_owned_locks, safe_read, sync_dir, touch_directory, write_json)
from .fs import now as observed_now
from .shared_records import RECORD_BYTES, RECEIPT_BYTES, Delivery, KindPolicy, SharedRecords, _token
from .publication import Publication, SHA
from .snapshot import SnapshotNotDescendant, SnapshotProofWindow
from .vcs import _reject_terminal_controls, parse_status_checks
from .vcs_poll_policy import DEFAULT_VCS_POLL_INTERVAL_SECONDS
from .work_items import _directory, _timestamp

MAX_CHECK_SET_BYTES = 2048
_RETRY_GENERATION_FILE = "generation.json"


def normalize(root, value, *, stored=False):
    fields = {"kind", "publication_id", "checks"}
    if stored:
        fields |= {"branch", "sha"}
    if not isinstance(value, dict) or set(value) != fields or value.get("kind") != "ci":
        raise Denied("Invalid work-item CI wait fields")
    checks = value["checks"]
    _check_names(checks)
    if stored:
        vcs.check_branch(value["branch"])
        if not isinstance(value["sha"], str) or not SHA.fullmatch(value["sha"]):
            raise Denied("Invalid stored CI wait SHA")
        if checks != sorted(checks):
            raise Denied("Stored CI wait checks are not normalized")
    receipt = Publication.read_receipt(root, value["publication_id"])
    result = {"kind": "ci", "publication_id": receipt["publication_id"],
              "branch": receipt["branch"], "sha": receipt["published_sha"],
              "checks": sorted(checks)}
    if stored and result != value:
        raise Denied("CI wait differs from its immutable publication receipt")
    return result


def normalize_publication(value, *, snapshots, branch=None, stored=False):
    """Pin a published snapshot before a publication receipt exists.

    Registration holds publication.lock through the ledger append. Replay
    checks immutable content, not membership in the rolling history or current
    configuration. Receipt selection belongs only to the host poll/evidence path.
    """
    fields = {"kind", "snapshot_id", "checks"}
    if stored:
        fields |= {"code_digest", "branch"}
    if (not isinstance(value, dict) or set(value) != fields
            or value.get("kind") != "publication_ci"):
        raise Denied("Invalid work-item publication CI wait fields")
    _check_names(value["checks"])
    snapshot = snapshots.binding(value["snapshot_id"])
    if not stored and snapshot["id"] not in snapshots._history_ids():
        raise Denied("Publication CI wait requires retained published history")
    from .vcs import check_branch
    pinned_branch = value["branch"] if stored else branch
    check_branch(pinned_branch)
    result = {"kind": "publication_ci", "snapshot_id": snapshot["id"],
              "code_digest": snapshot["code_digest"], "branch": pinned_branch,
              "checks": sorted(value["checks"])}
    if stored and result != value:
        raise Denied("Publication CI wait differs from its immutable snapshot")
    return result


def _resolved(store, wait, observed_snapshot=None, *, receipt_cache=None, wait_distance=None,
               receipt_keys=None, ancestry_distance=None, resumed=None):
    if wait["kind"] == "ci":
        if observed_snapshot is not None or ancestry_distance is not None or resumed is not None:
            raise Denied("Receipt-pinned CI evidence cannot carry snapshot ancestry")
        # The receipt authenticates CI fields; the evidence digest binds the
        # complete stored wait, including independent smoke references.
        if "smoke_refs" in wait:
            from .smoke_refs import validate_refs
            wait = wait.copy()
            validate_refs(wait.pop("smoke_refs"))
        return normalize(store.root, wait, stored=True)
    target = wait
    if observed_snapshot is not None:
        if (not isinstance(observed_snapshot, dict)
                or set(observed_snapshot) != {"snapshot_id", "code_digest"}):
            raise Denied("Invalid observed CI snapshot")
        if resumed is not None:
            snapshot, distance, proof, exact_receipt = resumed
            if (snapshot['id'] != observed_snapshot['snapshot_id']
                    or (ancestry_distance is not None and ancestry_distance != distance)):
                raise Denied('Resumed CI snapshot proof mismatch')
        elif ancestry_distance is not None:
            snapshot = store.snapshots.verify_descendant_distance(
                wait["snapshot_id"], observed_snapshot["snapshot_id"], ancestry_distance)
            distance = ancestry_distance
        elif wait_distance is None:
            snapshot, distance = store.snapshots.require_descendant_proof(
                wait["snapshot_id"], observed_snapshot["snapshot_id"])
        else:
            distance = wait_distance(observed_snapshot["snapshot_id"])
            snapshot = store.snapshots.get(observed_snapshot["snapshot_id"])
        if snapshot["code_digest"] != observed_snapshot["code_digest"]:
            raise Denied("Observed CI snapshot digest mismatch")
        target = {**wait, **observed_snapshot, "ancestry_distance": distance}
    elif ancestry_distance is not None or resumed is not None:
        raise Denied("Ancestry proof has no observed CI snapshot")
    # Reconciliation and polling may supply call-local caches. Other callers,
    # including evidence validation and transitions, list afresh by default.
    key = (wait["branch"], target["code_digest"])
    if receipt_cache is not None and key in receipt_cache:
        publication_id = receipt_cache[key]
    elif receipt_keys is not None:
        # One call-local key inventory answers every distinct key of this
        # observation; corruption and out-of-band changes still fail closed.
        publication_id = Publication.receipt_for_key(
            store.root, wait["branch"], target["code_digest"],
            policy=store.publication_evidence, observation=receipt_keys)
    else:
        # The writer-owned key index resolves one exact receipt or none;
        # corruption and out-of-band changes fail closed. Exceptions escape
        # without creating a cache entry.
        publication_id = Publication.receipt_for_key(
            store.root, wait["branch"], target["code_digest"],
            policy=store.publication_evidence)
    if resumed is not None and publication_id != exact_receipt:
        return None
    if publication_id is not None:
        receipt = Publication.read_receipt(store.root, publication_id)
        if (receipt["code_digest"] != target["code_digest"] or receipt["branch"] != wait["branch"]
                or receipt.get("snapshot_id", target["snapshot_id"]) != target["snapshot_id"]
                or (resumed is not None and "snapshot_id" not in receipt)):
            return None
    if receipt_cache is not None and len(receipt_cache) < store.snapshots.history_index:
        receipt_cache[key] = publication_id
    if publication_id is None:
        return None
    return {**wait, "publication_id": receipt["publication_id"], "sha": receipt["published_sha"],
            "snapshot_relation": "strict_descendant" if observed_snapshot is not None else "exact",
            **({"observed_snapshot": observed_snapshot,
                "ancestry_distance": target["ancestry_distance"]}
               if observed_snapshot is not None else {}),
            **({"ancestry_prefix": proof} if resumed is not None else {})}


def _complete_status(wait, data):
    """No partial/unknown observation can resolve a CI wait."""
    return (isinstance(data, dict)
            and data.get("branch", wait["branch"]) == wait["branch"]
            and data.get("sha", wait["sha"]) == wait["sha"]
            and data.get("complete", True) is True
            and data.get("truncated", False) is False
            and data.get("scan_stopped", False) is False
            and data.get("cursor") is None)


# A complete check listing is not a run inventory: queued workflows may
# have no checks, and adapter-side filtering may hide other revisions.
def _exact_empty(params, data, rows, repository):
    inventory = data.get("ci_inventory")
    return (not rows and repository is not None and data.get("complete") is True
            and isinstance(inventory, dict) and type(inventory.get("run_count")) is int
            and inventory == {**params, "repository": repository, "complete": True, "run_count": 0}
            and inventory["complete"] is True)


def _absence_source(settings):
    target = lineage.check_target(settings.get("lineage_target"))
    if target and settings.get("command") and settings.get("poll_enabled"):
        return target["repository"], digest(canonical([settings["command"], target]))
    return None, None


def _absence_dir(store):
    return store.root / "ci-wait-absence"


def _absence_path(store, item_id):
    identifier(item_id)
    return _absence_dir(store) / f"{item_id}.json"


def _absence_record(store, path):
    try:
        value = loads_finite(safe_read(store.root, path.relative_to(store.root).as_posix(), 2048))
        return value if isinstance(value, dict) else {}
    except (Denied, LimitExceeded, OSError, ValueError, RecursionError):
        return {}


def _absence_generation_path(store):
    return store.root / "ci-wait-absence-generation.json"


def _absence_generation(store):
    generation = _absence_record(store, _absence_generation_path(store)).get("generation")
    if (isinstance(generation, str) and len(generation) == 32
            and all(char in "0123456789abcdef" for char in generation)):
        return generation
    return None


def _rotate_absence_generation(store):
    token = uuid.uuid4().hex
    try:
        write_json(_absence_generation_path(store), {"generation": token})
    except (Denied, OSError, ValueError, TypeError):
        return None
    return token


def _absence_item(item):
    return {"work_item": item["id"], "holder": item["holder"],
            "wait_digest": digest(canonical(item["wait"]))}


def _absence_matches(item, record, settings, source, activity, generation):
    stamp = record.get("observed_at")
    return (generation is not None and isinstance(record.get("generation"), str)
            and record["generation"] == generation
            and source is not None and activity is not None and item is not None
            and item["status"] in ("blocked", "doing")
            and item["holder"] is not None and record.get("source") == source
            and record.get("activity") == activity
            and type(stamp) in (int, float)
            and 0 <= time() - stamp < settings.get("poll_interval_seconds", DEFAULT_VCS_POLL_INTERVAL_SECONDS)
            and all(record.get(k) == v for k, v in _absence_item(item).items()))


def _absence_target(store, wait, repository):
    receipt = Publication.read_receipt(store.root, wait["publication_id"])
    recorded = receipt.get("lineage")
    if recorded is None or recorded["repository"] == repository:
        return {k: wait[k] for k in ("publication_id", "branch", "sha")}
    return None


def holder_only(store, item):
    """Read only advisory absence for the supplied current item; unknown is not terminal."""
    try:
        generation = _absence_generation(store)
        if generation is None:
            return False
        record = _absence_record(store, _absence_path(store, item["id"]))
        if not record or store.ci_request_roles is None or store.ci_request_roles() != {item["holder"]}:
            return False
        settings = store.ci_wait_settings()
        repository, source = _absence_source(settings)
        requests = CiRequests(store.root)
        activity = requests.activity()
        if not _absence_matches(item, record, settings, source, activity, generation):
            return False
        wait = _resolved(store, item["wait"])
        target = _absence_target(store, wait, repository) if wait is not None else None
        return target is not None and record.get("target") == target and requests.activity() == activity
    except (Denied, LimitExceeded, OSError, ValueError, AttributeError, TypeError, KeyError, OverflowError):
        return False


class _Absences:
    """Poll-owned, one disposable exact absence record per live held wait.

    The source binds the configured adapter command and trusted repository
    descriptor. The target and item bind the exact receipt, holder and wait;
    a revision that keeps all those bindings need not wait for another poll.
    """
    def __init__(self, project, config):
        self.store = project.work_items
        self.settings = project.vcs_settings(config)
        self.repository, self.source = _absence_source(self.settings)
        self.requests = CiRequests(project.root, config.ci_requests)
        self.activity = None
        if self.source is not None:
            with contextlib.suppress(Denied, LimitExceeded, OSError, ValueError):
                self.activity = self.requests.activity()
        self.quiet = None  # Lazily certify the ledger once per tick, not once per waiter.
        self.revocation_failed = False

    def prune(self, targets):
        generation = _absence_generation(self.store)
        directory = _absence_dir(self.store)
        try:
            if not _directory(directory):
                return
        except (Denied, OSError):
            return  # The same unsafe directory cannot supply an absence witness.
        try:
            paths = list(directory.iterdir())
        except (Denied, OSError, ValueError):
            return
        removed = False
        stale = False
        for path in paths:
            record = _absence_record(self.store, path)
            target = record.get("target")
            pair = (target.get("branch"), target.get("sha")) if isinstance(target, dict) else ()
            if len(pair) == 2 and all(isinstance(part, str) for part in pair) and pair not in targets:
                try:
                    item = self.store.current(path.stem)
                    if _absence_matches(item, record, self.settings, self.source, self.activity, generation):
                        continue
                except (Denied, LimitExceeded, OSError, ValueError, TypeError, OverflowError):
                    pass
            try:
                path.unlink(missing_ok=True)
                removed = True
            except (IsADirectoryError, FileNotFoundError):
                pass  # Not a readable observation.
            except (Denied, OSError):
                # An undeletable witness must not survive as evidence of absence.
                try:
                    write_json(path, {})
                except (Denied, OSError, ValueError, TypeError):
                    stale = True
        if removed:
            with contextlib.suppress(Denied, OSError):
                sync_dir(directory)
        if stale and _rotate_absence_generation(self.store) is None:
            self.requests.revoke_quiet_activity()
            self.revocation_failed = True

    def remember(self, item, wait, stamp):
        # Failure here is just missing optional absence evidence. It must not
        # affect the status row, terminal delivery, or CI stream coverage.
        with contextlib.suppress(Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError):
            if self.activity is None:
                return
            if self.quiet is None:
                self.quiet = False  # Also cache an unavailable ledger.
                self.quiet = self.requests.quiet_activity() == self.activity
            if not self.quiet or self.requests.activity() != self.activity:
                return
            if self.revocation_failed:
                return
            generation = _absence_generation(self.store)
            if generation is None:
                generation = _rotate_absence_generation(self.store)
                if generation is None:
                    return
            target = _absence_target(self.store, wait, self.repository)
            if target is not None:
                path = _absence_path(self.store, item["id"])
                _directory(path.parent)
                write_json(path, {**_absence_item(item), "target": target, "source": self.source,
                                  "activity": self.activity, "observed_at": stamp, "generation": generation})

    def forget(self, item):
        with contextlib.suppress(Denied, OSError):
            path = _absence_path(self.store, item["id"])
            if _directory(path.parent):
                path.unlink()
                sync_dir(path.parent)


def _check_names(checks):
    if (not isinstance(checks, list) or not 1 <= len(checks) <= 64
            or any(not isinstance(c, str) or not c or len(c) > 256
                   for c in checks)):
        raise Denied("CI waits require 1-64 unique nonempty check names of at most 256 characters")
    for check in checks:
        _reject_terminal_controls(check, "Invalid CI wait check name")
    try:
        serialized_checks = canonical(checks)
    except UnicodeError as exc:
        raise Denied("Invalid CI check name encoding") from exc
    if len(serialized_checks) > MAX_CHECK_SET_BYTES:
        raise Denied("Serialized CI check set exceeds 2048 UTF-8 bytes")
    if len(set(checks)) != len(checks):
        raise Denied("Duplicate CI wait check name")


def _items(store):
    for item in store.current_items(statuses=("blocked", "doing")):
        if (item.get("wait") or {}).get("kind") in ("ci", "publication_ci"):
            yield item


def _path(store, item, suffix="result"):
    identifier(item["id"])
    return store.root / "evidence" / "ci-waits" / f"{item['id']}.{item['rev']}.{suffix}.json"


def _read(store, item):
    path = _path(store, item)
    for parent in (path.parent.parent, path.parent):
        if not _directory(parent):
            return None
    try:
        path.lstat()
    except FileNotFoundError:
        return None
    raw = safe_read(store.root, path.relative_to(store.root).as_posix(), PREVIEW_BYTES)
    try:
        record = loads_finite(raw)
    except (ValueError, UnicodeError) as exc:
        raise Denied("Invalid CI wait evidence") from exc
    if not isinstance(record, dict):
        raise Denied("Invalid CI wait evidence")
    return record


def terminal(wait, data):
    """Only the declared set, exactly once per name and exact revision."""
    return _terminal_rows(wait, parse_status_checks(data))


def _exact_check(wait, rows, name):
    matches = [row for row in rows if row["check"] == name]
    if len(matches) == 1 and matches[0]["sha"] == wait["sha"]:
        return matches[0]


def _terminal_rows(wait, rows):
    selected = []
    for name in wait["checks"]:
        row = _exact_check(wait, rows, name)
        if row is None or row["state"] not in ("success", "failure"):
            return None
        selected.append({"check": name, "sha": row["sha"], "state": row["state"],
                         **({"run": row["run"]} if "run" in row else {}),
                         **{key: row[key] for key in ("started_at", "completed_at", "job_seconds")
                            if key in row}})
    return selected


# Bounds on the additional status projection, independent of the ordinary checks.
MAX_DIAGNOSTIC_ITEMS = 10
MAX_DIAGNOSTIC_ROWS = 32


def diagnose(wait, data):
    """Pure current observation, not terminal evidence or a permanent failure.

    The wait is receipt-normalized by the caller. Validate check-name bounds
    here too so the returned rows are bounded independently of the adapter.
    A supplied branch mismatch is informative; read_via normally synthesizes
    the requested branch, so equality is not proof of an observed branch.
    """
    _check_names(wait["checks"])
    rows = parse_status_checks(data)
    result = []
    for name in wait["checks"]:
        matches = [row for row in rows if row["check"] == name]
        pinned = [row for row in matches if row["sha"] == wait["sha"]]
        state = None
        if data.get("branch", wait["branch"]) != wait["branch"]:
            observation = "branch_mismatch"
        elif not matches:
            observation = "absent"
        elif len(matches) != 1:
            observation = "duplicate"
        elif not pinned:
            observation = "wrong_sha"
        else:
            state = pinned[0]["state"]
            observation = {"success": "terminal", "failure": "terminal",
                           "cancelled": "cancelled"}.get(state, "nonterminal")
        result.append({"check": name, "observation": observation,
                       **({"state": state} if state is not None else {}),
                       "exact_name_count": len(matches),
                       "wrong_sha_count": len(matches) - len(pinned)})
    return result


def ci_request_state_for_receipt(store, publication_id, sha, *, policy=None) -> dict:
    """Bounded read-only exact-receipt request state; fail-closed unknown.

    One shared helper for the transition response, the opening projection
    and receipt-bound status diagnostics (Stage-5 driver reusable). It
    matches the exact ``publication_id`` and SHA over validated local
    ``CiRequests`` records only: no ``daily()`` scan, no adapter/network
    call, no dispatch, no lock, no index creation/retirement, no remote
    inference. Invalid, incomplete or not safely establishable evidence
    reports ``unknown``, never ``not_requested``. See
    ``CiRequests.exact_request_state`` for the schema, trust and bounds.

    The caller supplies the configured ``CiRequestEvidence`` policy
    (``context.config.ci_requests``); the lookup stays read-only and fail
    closed. Missing policy returns ``unknown``. Pending or invalid reservation
    journals, invalid retirement journals, or retirement naming this receipt
    never report ``not_requested``.
    """
    try:
        if policy is None:
            return {"state": "unknown", "request_ids": [], "truncated": False}
        from .ci_requests import CiRequests
        requests = CiRequests(store.root, policy)
        return requests.exact_request_state(publication_id, sha)
    except Exception:
        return {"state": "unknown", "request_ids": [], "truncated": False}


def wait_ci_request_state(store, wait, *, policy=None) -> dict | None:
    """Exact request state for a receipt-pinned ``kind=ci`` wait, else None.

    Returns None for non-``ci`` waits so callers decorate only matching CI
    waits. Any invalid wait shape or unreadable evidence reports ``unknown``
    (never ``not_requested``) without raising, writing or calling the
    adapter. The caller supplies the configured ``CiRequestEvidence``
    policy; missing policy returns ``unknown`` and the lookup stays read-only.
    """
    try:
        if not isinstance(wait, dict) or wait.get("kind") != "ci":
            return None
        return ci_request_state_for_receipt(
            store, wait.get("publication_id"), wait.get("sha"), policy=policy)
    except Exception:
        return {"state": "unknown", "request_ids": [], "truncated": False}


def status_diagnostics(store, role, publication, data, *, policy=None):
    """Read-only, holder-only bounded projection using this status response.

    Stream local waits with bounded retention; safely read source evidence and
    shared receipts, but never write, acknowledge, transition or call the adapter.
    Omitted items/rows
    are explicit; unsafe or unreadable evidence refuses the projection.
    The caller supplies the configured ``CiRequestEvidence`` policy for the
    exact request-state fact; missing policy returns ``unknown``. The lookup
    stays read-only and fail closed.
    """
    waits = (item for item in _items(store)
             if item["holder"] == role and item["wait"]["kind"] == "ci"
             and all(item["wait"][key] == publication[receipt_key]
                     for key, receipt_key in (("publication_id", "publication_id"),
                                              ("branch", "branch"), ("sha", "published_sha"))))
    selected = heapq.nsmallest(MAX_DIAGNOSTIC_ITEMS + 1, waits, key=lambda item: item["id"])
    if not selected:
        return None
    rows = parse_status_checks(data)
    try:
        request_state = ci_request_state_for_receipt(
            store, publication["publication_id"], publication["published_sha"], policy=policy)
    except Exception:
        request_state = {"state": "unknown", "request_ids": [], "truncated": False}
    if (not isinstance(request_state, dict) or request_state.get("state") not in
            {"not_requested", "not_dispatched", "unresolved", "resolved", "unknown"}):
        request_state = {"state": "unknown", "request_ids": [], "truncated": False}
    return {"items": [{"work_item": item["id"], "rev": item["rev"],
                       "checks": diagnose(item["wait"], data),
                       **({"acknowledgement": "corrupt"}
                          if _shared_ack_corrupt(store, item) else {})}
                      for item in selected[:MAX_DIAGNOSTIC_ITEMS]],
            "items_truncated": len(selected) > MAX_DIAGNOSTIC_ITEMS,
            "observed_checks": [{key: row[key] for key in ("check", "sha", "state", "run")
                                 if key in row} for row in rows[:MAX_DIAGNOSTIC_ROWS]],
            "observed_checks_truncated": len(rows) > MAX_DIAGNOSTIC_ROWS,
            "ci_request_state": request_state}


def _evidence(store, item, *, sync=True, receipt_keys=None):
    from .host_records import publication_result
    outcome = publication_result(store, item, sync=sync)
    record = _read(store, item)
    if record is None:
        return outcome
    if outcome is not None:
        raise Denied("Conflicting publication terminal evidence")
    resumed = None
    if "ancestry_prefix" in record:
        observed = record.get("observed_snapshot")
        if (item["wait"]["kind"] != "publication_ci" or not isinstance(observed, dict)
                or type(record.get("ancestry_distance")) is not int):
            raise Denied("Invalid resumed CI wait evidence")
        receipt_id = record.get("publication_id")
        resumed = (*ci_ancestry.verify(store, item, receipt_id, observed.get("snapshot_id"),
                                      record["ancestry_prefix"]), receipt_id)
    wait = _resolved(store, item["wait"], record.get("observed_snapshot"),
                     ancestry_distance=record.get("ancestry_distance"), resumed=resumed, receipt_keys=receipt_keys)
    if wait is None:
        raise Denied("CI evidence has no unique matching publication")
    binding = ("publication_id", "branch", "sha")
    if wait["kind"] == "publication_ci":
        binding += ("snapshot_id", "code_digest")
    fields = {"kind", "trust", "work_item", "rev", "holder", "publication_id", "branch", "sha",
              "wait_digest", "checks", "conclusion", "observed_at"}
    if wait["kind"] == "publication_ci":
        fields |= {"snapshot_id", "code_digest"}
        if "snapshot_relation" in record:
            fields.add("snapshot_relation")
        relation = wait["snapshot_relation"]
        if record.get("snapshot_relation", relation) != relation:
            raise Denied("CI snapshot relation differs from validated evidence")
    if "observed_snapshot" in wait:
        fields.add("observed_snapshot")
        binding += ("observed_snapshot",)
        if "ancestry_distance" in record:
            fields.add("ancestry_distance")
            binding += ("ancestry_distance",)
    if resumed is not None:
        fields.add("ancestry_prefix")
    if (set(record) != fields or record["kind"] != "ci"
            or record["trust"] != "external-untrusted"
            or record["work_item"] != item["id"] or record["rev"] != item["rev"]
            or type(record["rev"]) is not int or record["holder"] != item["holder"]
            or record["wait_digest"] != digest(canonical(item["wait"]))
            or any(record[k] != wait[k] for k in binding)
            or not _timestamp(record["observed_at"])):
        raise Denied("CI evidence differs from blocked waiter")
    rows = terminal(wait, {"checks": record["checks"]})
    if (rows != record["checks"] or rows is None
            or record["conclusion"] != _conclusion(rows)):
        raise Denied("Invalid terminal CI evidence")
    # Recover a previous post-rename directory-sync failure before delivery.
    if sync:
        sync_dir(_path(store, item).parent)
    event = {key: value for key, value in record.items() if key != "ancestry_prefix"}
    if wait["kind"] == "publication_ci":
        event["snapshot_relation"] = wait["snapshot_relation"]
    return {**event, "evidence_digest": digest(canonical(record))}


def _conclusion(rows):
    return "success" if all(r["state"] == "success" for r in rows) else "failure"


def _receipt_keys(store):
    """One lazy, call-local key observation for one coherent scan."""
    return Publication.key_observation(store.root, policy=store.publication_evidence)


def publication_notice(store, item, *, receipt_keys=None):
    """Non-terminal notice that an exact pinned snapshot was published.

    Only a ``publication_ci`` waiter can receive this event. It reports the
    immutable publication receipt, never a CI conclusion, a wait closure or a
    wake authority. The same exact key resolution as terminal delivery is used;
    a missing, ambiguous or corrupt receipt yields no event. A declared host
    outcome (refused/superseded) is authoritative and suppresses the notice.
    """
    if not isinstance(item, dict) or (item.get("wait") or {}).get("kind") != "publication_ci":
        return None
    try:
        from .host_records import publication_result
        if publication_result(store, item, sync=False) is not None:
            return None
        wait = _resolved(store, item["wait"], receipt_keys=receipt_keys)
        if wait is None or wait["kind"] != "publication_ci":
            return None
        receipt = Publication.read_receipt(store.root, wait["publication_id"])
        stamp = receipt.get("recorded_at")
        observed_at = stamp if _timestamp(stamp) else item["updated_at"]
        event = {"kind": "publication_recorded", "trust": "publication-record",
                 "work_item": item["id"], "rev": item["rev"], "holder": item["holder"],
                 "snapshot_id": wait["snapshot_id"], "code_digest": wait["code_digest"],
                 "publication_id": receipt["publication_id"], "branch": receipt["branch"],
                 "sha": receipt["published_sha"],
                 "wait_digest": digest(canonical(item["wait"])), "observed_at": observed_at}
        if (type(event["rev"]) is not int or not _timestamp(event["observed_at"])
                or any(not isinstance(event[key], str) or not event[key]
                       for key in ("work_item", "holder", "publication_id", "branch", "sha"))):
            return None
        return event
    except (Busy, ConfigError, Denied, LimitExceeded, OSError, ValueError, TypeError,
            KeyError, AttributeError, OverflowError, RecursionError):
        return None  # one broken waiter cannot hide another holder's notice


def pending(store, role, *, limit=10):
    """Read current holder deliveries from exact SharedRecords receipts."""
    with lock(store.root / "locks" / "records.lock"):
        return _shared_page(store, role, limit=limit, persist=False)[0]


def readiness_init(store, role, *, limit=10):
    """Start a read-only readiness accumulator for the shared wait scan.

    Validates the role and limit exactly like the read-only page, retains
    only O(limit) candidates and performs no reads, writes, syncs or
    recovery. The caller holds ``records.lock`` for the traversal and
    finalization.
    """
    identifier(role)
    if type(limit) is not int or not 1 <= limit <= 100:
        raise Denied("Invalid CI wait delivery limit")
    return {"role": role, "limit": limit, "shared": shared_store(store),
            "receipt_keys": _receipt_keys(store), "selected": []}


def readiness_feed(state, store, item):
    """Feed one fully reconstructed work item to the CI readiness accumulator.

    Items that are not held CI waiters (blocked or doing) for this role are ignored.
    Per-item route failures use the exact read-only page contract
    ``(Denied, LimitExceeded, OSError, ValueError)`` and skip only that
    waiter so another holder's evidence is still found. Iterator, seed and
    full-chain reconstruction failures are never caught here; they abort
    the shared traversal. No recovery, writes or syncs are performed.
    """
    if item["status"] not in ("blocked", "doing"):
        return
    if (item.get("wait") or {}).get("kind") not in ("ci", "publication_ci"):
        return
    if item["holder"] != state["role"]:
        return
    try:
        for envelope, computed in _delivery_candidates(
                store, item, sync=False, receipt_keys=state["receipt_keys"]):
            if (computed is not None
                    and state["shared"].received(state["role"], envelope["id"], computed)):
                continue
            state["selected"].append((item["updated_at"], item["id"], envelope))
    except (Denied, LimitExceeded, OSError, ValueError):
        return  # one broken waiter cannot hide another holder's evidence
    state["selected"].sort(key=_delivery_order)
    del state["selected"][state["limit"]:]


def readiness_events(state):
    """Finalize the CI readiness accumulator without writes or syncs.

    Preserves the read-only page ordering and generic-frame byte checks.
    Raises ``LimitExceeded`` exactly like the read-only page when a single
    valid row cannot fit the frame.
    """
    selected = state["selected"]
    role = state["role"]
    if _page_bytes([]) > MAX_FRAME:
        raise LimitExceeded("CI wait page metadata exceeds byte bound")
    events = []
    for _, _, envelope in selected:
        computed = digest(canonical(envelope))
        event = {**envelope["payload"], "record_id": envelope["id"],
                 "record_digest": computed,
                 "ack_token": _token(role, envelope["id"], computed)}
        if _page_bytes(events + [event]) > MAX_FRAME:
            if not events:
                raise LimitExceeded("CI wait event exceeds the generic prompt frame bound")
            break
        events.append(event)
    return events


# CI and declared host publication outcomes remain source authorities.
# SharedRecords owns only immutable envelopes,
# manifests and explicit per-role receipts; legacy auto-acks are never imported.


_NOTICE_FIELDS = frozenset({"kind", "trust", "work_item", "rev", "holder",
                            "snapshot_id", "code_digest", "publication_id", "branch", "sha",
                            "wait_digest", "observed_at"})


def _validate_record(subject, payload):
    if (set(subject) != {"work_item", "rev", "holder"}
            or any(subject[key] != payload.get(key) for key in subject)):
        raise Denied("Invalid shared CI wait binding")
    pair = (payload.get("kind"), payload.get("trust"))
    if pair in (("ci", "external-untrusted"), ("ci_cancelled", "external-untrusted"),
                ("publication_outcome", "host-record")):
        return
    if pair != ("publication_recorded", "publication-record"):
        raise Denied("Invalid shared CI wait binding")
    if (set(payload) != _NOTICE_FIELDS or type(payload["rev"]) is not int
            or not _timestamp(payload["observed_at"])
            or any(not isinstance(payload[key], str) or not payload[key]
                   for key in ("work_item", "holder", "publication_id", "branch", "sha"))
            or any(not isinstance(payload[key], str) or len(payload[key]) != 64
                   or any(char not in "0123456789abcdef" for char in payload[key])
                   for key in ("snapshot_id", "code_digest", "publication_id", "wait_digest"))
            or (len(payload["sha"]) not in (40, 64)
                or any(char not in "0123456789abcdef" for char in payload["sha"]))):
        raise Denied("Invalid shared publication notice")


def _delivery_order(row):
    """Oldest waiter first; a notice precedes terminal evidence of that waiter."""
    updated, item_id, envelope = row
    variant = 0 if envelope["payload"].get("kind") == "publication_recorded" else 1
    return (updated, item_id, variant, envelope["id"])


def _notice_observation(store, item, *, receipt_keys=None):
    if item["wait"]["kind"] == "ci":
        notice = _cancel_observation(shared_store(store), item)
        if notice is not None and _read(store, item) is None:
            return notice
        return None
    event = publication_notice(store, item, receipt_keys=receipt_keys)
    if event is None:
        return None
    shared = shared_store(store)
    envelope = _envelope(item, event)
    shared._validate(envelope)
    return envelope, _existing(shared, envelope)


def _cancellation(item, row):
    wait = item["wait"]
    if (row["check"] not in wait["checks"] or row["sha"] != wait["sha"]
            or row["state"] != "cancelled" or "completed_at" not in row):
        return None
    return _envelope(item, {"kind": "ci_cancelled", "trust": "external-untrusted",
                            "work_item": item["id"], "rev": item["rev"], "holder": item["holder"],
                            "publication_id": wait["publication_id"], "branch": wait["branch"],
                            "sha": wait["sha"], "checks": [{k: row[k] for k in
                                ("check", "state", "sha", "completed_at", "run") if k in row}]})


def _cancel_observation(shared, item):
    identity = _delivery_id(item["id"], item["rev"]) + ":cancelled"
    if shared._read(shared.record_name(identity), RECORD_BYTES) is None:
        return None
    envelope, computed = shared.get(identity)
    rows = parse_status_checks({"checks": envelope["payload"].get("checks")})
    if len(rows) != 1 or envelope != _cancellation(item, rows[0]):
        raise Denied("Invalid CI cancellation observation")
    return envelope, computed


def _delivery_candidates(store, item, *, sync=False, receipt_keys=None):
    """Yield current notice then terminal envelopes, independently validated."""
    builders = (lambda: _notice_observation(store, item, receipt_keys=receipt_keys),
                lambda: evidence(store, item, sync=sync))
    for build in builders:
        try:
            observed = build()
        except (Denied, LimitExceeded, OSError, ValueError):
            # Missing or invalid evidence suppresses only this route; it cannot
            # prevent independent admissions or another waiter's delivery.
            continue
        if observed is None or observed[1] is _LEGACY_ACKNOWLEDGED:
            continue
        yield observed


def shared_store(store):
    # Generic record bound only. The per-source 128 KiB evidence limit stays at
    # poll/write (canonical source record); no smaller aggregate cap is added.
    return _shared_store(store.root)


def _shared_store(root):
    return SharedRecords(root, {"ci.wait": KindPolicy(
        frozenset({"host.ci"}), _validate_record, maximum=RECORD_BYTES)})


def _delivery_id(item_id, rev):
    return f"ci-wait:{item_id}:{rev}"


def retire_waiter(store, item, *, replay=False):
    """Release only a superseded receipt-pinned CI delivery.

    Replay callers have reconstructed the supersession from the append-only
    item history; flush that history directory before writing the release
    witness so a crash cannot retire a waiter whose superseding event vanished.
    """
    if item["status"] not in ("blocked", "doing") or (item.get("wait") or {}).get("kind") != "ci":
        return
    shared = shared_store(store)
    for cancellation in (True, False):
        # An uncertain projection must not reject a committed transition.
        with contextlib.suppress(Denied, LimitExceeded, OSError, ValueError):
            if cancellation:
                observed = _cancel_observation(shared, item)
            else:
                identity = _delivery_id(item["id"], item["rev"])
                if shared._read(shared.record_name(identity), RECORD_BYTES) is None:
                    continue
                observed = _terminal_observation(store, item)
            if observed is None or not isinstance(observed[1], str):
                continue
            if replay:
                sync_dir(store.root / "work-items" / item["id"])
            envelope, computed = observed
            holder, identity = item["holder"], envelope["id"]
            entry = Delivery(holder, identity, computed, _token(holder, identity, computed))
            delivery_settlement.retire_ci(shared, entry)


def _envelope(item, event):
    identity = _delivery_id(item["id"], item["rev"])
    if event.get("kind") == "ci_cancelled":
        identity += ":cancelled"
    elif event.get("kind") == "publication_recorded":
        identity += ":publication-delivered-v1"
    elif "ancestry_distance" in event:
        identity += ":snapshot-proof-v2"
    elif "snapshot_relation" in event:
        identity += ":snapshot-relation-v1"
    return {"schema": 1, "id": identity,
            "kind": "ci.wait", "created_at": item["updated_at"], "writer": "host.ci",
            "subject": {key: item[key] for key in ("rev", "holder")} | {"work_item": item["id"]},
            "payload": event}


_LEGACY_ACKNOWLEDGED = object()


def _legacy_acknowledged(shared, envelope):
    """Do not redeliver a receipted result under an older snapshot identity."""
    event = envelope["payload"]
    if "snapshot_relation" not in event:
        return False
    subject = envelope["subject"]
    base = _delivery_id(subject["work_item"], subject["rev"])
    current = {key: value for key, value in event.items()
               if key not in {"evidence_digest", "ancestry_distance"}}
    if "ancestry_distance" in event:
        prior = {**current, "evidence_digest": digest(canonical(current))}
        variants = [({**envelope, "id": base + ":snapshot-relation-v1", "payload": prior},
                     "Snapshot-proof shared CI evidence differs from its prior version")]
        current = {key: value for key, value in current.items() if key != "snapshot_relation"}
        variants.append(({**envelope, "id": base,
                          "payload": {**current, "evidence_digest": digest(canonical(current))}},
                         "Legacy shared CI evidence differs from its source"))
    else:
        current = {key: value for key, value in current.items() if key != "snapshot_relation"}
        variants = [({**envelope, "id": base,
                      "payload": {**current, "evidence_digest": digest(canonical(current))}},
                     "Legacy shared CI evidence differs from its source")]
    for legacy, error in variants:
        identity = legacy["id"]
        if shared._read(shared.record_name(identity), RECORD_BYTES) is not None:
            _, computed = shared.get(identity)
            if computed != digest(canonical(legacy)):
                raise Denied(error)
            return shared.received(subject["holder"], identity, computed)
        if shared._read(shared._receipt_name(subject["holder"], identity),
                        RECEIPT_BYTES) is not None:
            raise Denied("Legacy shared CI receipt has no record")
    return False


def _existing(shared, envelope):
    # Read-only eligibility/wake checks must not create records. Exact replay
    # also handles a previous create-only write whose directory sync failed.
    if shared._read(shared.record_name(envelope["id"]), RECORD_BYTES) is not None:
        _, computed = shared.get(envelope["id"])
        if computed != digest(canonical(envelope)):
            raise Denied("Shared CI evidence differs from current source")
        return computed
    if shared._read(shared._receipt_name(envelope["subject"]["holder"], envelope["id"]),
                    RECEIPT_BYTES) is not None:
        raise Denied("Shared CI receipt has no record")
    if _legacy_acknowledged(shared, envelope):
        return _LEGACY_ACKNOWLEDGED
    return None


def _terminal_observation(store, item, *, sync=False):
    event = _evidence(store, item, sync=sync)
    if event is None:
        return None
    shared = shared_store(store)
    envelope = _envelope(item, event)
    shared._validate(envelope)
    return envelope, _existing(shared, envelope)


def terminal_evidence(store, item, *, sync=False):
    """Current immutable terminal result, whether or not its notice was acked."""
    observed = _terminal_observation(store, item, sync=sync)
    if observed is None:
        return None
    envelope, existing = observed
    return envelope, None if existing is _LEGACY_ACKNOWLEDGED else existing


def evidence(store, item, *, sync=False):
    """Current notification candidate, suppressing receipted legacy identity.

    Readiness and delivery use this view to avoid redelivery. Terminal
    settlement uses :func:`terminal_evidence` so acknowledgement cannot erase
    the durable CI outcome.
    """
    observed = _terminal_observation(store, item, sync=sync)
    if observed is None or observed[1] is _LEGACY_ACKNOWLEDGED:
        return None
    return observed


def unreachable(store, item):
    """Return the adapter's reason only when it reports an unreachable commit.

    The adapter owns liveness: one bounded ``ci_reachable`` query for the
    pinned revision, with no inference from refs, requests or poll state.
    A ``no`` answer carries the reason shown to the holder; ``yes``,
    ``unknown``, adapter failures and bounded read errors stay unknown.
    """
    try:
        if _read(store, item) is not None:
            return None
        wait = _resolved(store, item["wait"])
        if wait is None:
            return None
        settings = (store.ci_wait_settings() if callable(getattr(store, "ci_wait_settings", None))
                    else store.vcs)
        answer = vcs.ci_reachable(settings, wait["sha"])
        return answer["reason"] if answer["answer"] == "no" else None
    except (Busy, Denied, LimitExceeded, OSError, ValueError, TypeError, AttributeError,
            KeyError, OverflowError, RecursionError):
        return None


def _shared_ack_corrupt(store, item):
    observed = evidence(store, item)
    if observed is None or observed[1] is None:
        return False
    envelope, computed = observed
    shared = shared_store(store)
    shared._read(shared._receipt_name(item["holder"], envelope["id"]), RECEIPT_BYTES)
    try:
        shared.received(item["holder"], envelope["id"], computed)
    except Denied:
        return True
    return False


def _page_bytes(events) -> int:
    # Actual prompt serialization for the wait_events contribution, not
    # canonical list framing. prompt_for uses json.dumps with the default
    # ensure_ascii=True, so emoji and framing measure larger here than in
    # canonical bytes; the generic 1 MiB frame is the only aggregate bound.
    return len(json.dumps({"wait_events": events}, ensure_ascii=True).encode("utf-8"))


def _shared_page(store, role, *, limit=10, persist):
    identifier(role)
    if type(limit) is not int or not 1 <= limit <= 100:
        raise Denied("Invalid CI wait delivery limit")
    shared = shared_store(store)
    receipt_keys = _receipt_keys(store)
    selected = []
    for item in _items(store):  # full history replay and publication validation
        if item["holder"] != role:
            continue
        try:
            for envelope, computed in _delivery_candidates(
                    store, item, sync=persist, receipt_keys=receipt_keys):
                if computed is not None and shared.received(role, envelope["id"], computed):
                    continue
                selected.append((item["updated_at"], item["id"], envelope))
        except (Denied, LimitExceeded, OSError, ValueError):
            continue  # one broken waiter cannot hide another holder's evidence
    selected.sort(key=_delivery_order)
    del selected[limit:]
    # No smaller aggregate cap: per-source evidence stays bounded at 128 KiB at
    # poll/write, each shared envelope at the generic record bound, and the
    # page at the existing generic 1 MiB frame measured as serialized above.
    if _page_bytes([]) > MAX_FRAME:
        raise LimitExceeded("CI wait page metadata exceeds byte bound")
    events, manifest = [], ()
    for _, _, envelope in selected:
        computed = digest(canonical(envelope))
        event = {**envelope["payload"], "record_id": envelope["id"], "record_digest": computed,
                 "ack_token": _token(role, envelope["id"], computed)}
        # Keep a contiguous oldest-first prefix. A full page leaves this and
        # later rows pending; after the delivered prefix is receipted, replay
        # starts here. One valid row fits an empty frame under the source bound.
        if _page_bytes(events + [event]) > MAX_FRAME:
            if not events:
                raise LimitExceeded("CI wait event exceeds the generic prompt frame bound")
            break
        if persist:
            shared.put(envelope, writer="host.ci")
            manifest += shared.freeze(role, [envelope["id"]])
        events.append(event)
    return events, manifest


def delivery(store, role, *, limit=10):
    """Freeze only current holder deliveries; no model-supplied manifest."""
    with lock(store.root / "locks" / "records.lock"):
        return _shared_page(store, role, limit=limit, persist=True)


def _selected(context, tokens):
    shared = shared_store(context.project.work_items)
    allowed = shared._manifest(context.role.name, context.ci_wait_manifest)
    if len(set(tokens)) != len(tokens) or any(token not in allowed for token in tokens):
        raise Denied("CI token is not in this unit's manifest")
    selected = [allowed[token] for token in tokens]
    # Acknowledgement records receipt of the exact host-delivered envelope.
    # Current waiter/source checks belong to resolution and new-delivery paths,
    # not to settlement after the holder has acted on this event.
    for entry in selected:
        shared.received(context.role.name, entry.record_id, entry.record_digest)
    return shared, selected


def validate_selection(context, tokens):
    with lock(context.project.root / "locks" / "records.lock"):
        _selected(context, tokens)


def complete(context, finished):
    """Apply explicitly selected frozen CI/publication-wait receipts after success."""
    if (not context.ci_wait_manifest or finished.get("wait_for_check")
            or finished.get("outcome") == "bounded" or context.bound_hit):
        return
    tokens = set(finished.get("ack_events", []))
    selected = [entry.ack_token for entry in context.ci_wait_manifest if entry.ack_token in tokens]
    if not selected:
        return
    with lock(context.project.root / "locks" / "records.lock"):
        shared, entries = _selected(context, selected)
        shared.acknowledge(context.role.name, [asdict(entry) for entry in entries],
                           manifest=context.ci_wait_manifest)


def _candidates(store, item, descendants, *, newest_first=False, wait_distance=None,
                receipt_keys=None, resume=None):
    """Merge rolling history and exact receipt snapshots; strict discovery needs exact negatives."""
    wait = item["wait"]
    if wait["kind"] == "ci":
        yield "", None
        return
    yield wait["snapshot_id"], None
    if descendants:
        # History order is not ancestry. Ordinary polling skips ineligible or
        # corrupt manifests so they cannot consume the status window.
        if wait_distance is None:
            try:
                distance = store.snapshots._descendant_distance_from(wait["snapshot_id"])
            except (Denied, LimitExceeded, OSError, ValueError):
                return
        else:
            distance = wait_distance
        seen = {wait["snapshot_id"]}
        history = store.snapshots._history_ids()[-store.snapshots.history_index:]
        keys = receipt_keys if receipt_keys is not None else _receipt_keys(store)
        try:
            receipts = keys.snapshot_receipts(wait["branch"], store.snapshots,
                                              strict=wait_distance is not None)
        except (Denied, LimitExceeded, OSError, ValueError):
            if wait_distance is not None:
                raise
            receipts = ()
        # Keep legacy history ordering. Exact receipts extend the window in
        # deterministic order and may resume a bounded proof.
        history_set = set(history)
        exact_receipts = {receipt["snapshot_id"]: receipt for receipt in receipts}
        exact = [sid for sid in exact_receipts if sid not in history_set]
        ordered = exact + history
        for sid in reversed(ordered) if newest_first else ordered:
            if sid in seen:
                continue
            seen.add(sid)
            try:
                distance(sid)
            except (Denied, LimitExceeded, OSError, ValueError) as exc:
                # Reconciliation must stop on unknown ancestry, not fall back
                # to an older receipt. Ordinary polling keeps its skip policy.
                if isinstance(exc, SnapshotProofWindow) and resume is not None and sid in exact_receipts:
                    candidate = resume(item, exact_receipts[sid])
                    if candidate is not None:
                        yield sid, candidate
                if wait_distance is not None and not isinstance(exc, SnapshotNotDescendant):
                    raise
                continue
            yield sid, sid


def _candidate_wait(store, wait, candidate, *, receipt_cache=None, wait_distance=None,
                     receipt_keys=None, item=None, proofs=None):
    observed = resumed = None
    if isinstance(candidate, tuple):
        snapshot, distance, proof = proofs.resolve(item, candidate)
        resumed = snapshot, distance, proof, candidate[1]
    elif candidate is not None:
        snapshot = store.snapshots.get(candidate)
    if candidate is not None:
        observed = {"snapshot_id": snapshot["id"], "code_digest": snapshot["code_digest"]}
    return _resolved(store, wait, observed, receipt_cache=receipt_cache, resumed=resumed,
                     wait_distance=wait_distance, receipt_keys=receipt_keys)


def _poll_error_code(exc):
    """Return a bounded diagnostic class, never exception text or an item ID."""
    if isinstance(exc, LimitExceeded):
        return "limit"
    if isinstance(exc, Denied):
        return "denied"
    if isinstance(exc, OSError):
        return "io"
    return "invalid"


def _poll_candidates(store, descendants, errors, limit, *, receipt_cache=None, distances=None,
                      receipt_keys=None, proofs=None, advance=False):
    """Stream eligible receipt-resolved candidates, retaining no waiter list."""
    resume = (lambda item, receipt: proofs.candidate(item, receipt, advance=advance)) if proofs else None
    for item in _items(store):
        try:
            if _evidence(store, item) is not None:
                continue
        except (Denied, LimitExceeded, OSError, ValueError) as exc:
            # Never overwrite invalid immutable evidence or query it.
            if len(errors) < limit:
                errors.append(_poll_error_code(exc))
            continue
        for _, candidate in _candidates(store, item, descendants, receipt_keys=receipt_keys, resume=resume):
            try:
                wait_distance = None
                if isinstance(candidate, str) and distances is not None:
                    sid = item["wait"]["snapshot_id"]
                    # Bind resolution to this wait, across candidates and both
                    # passes. Discovery above keeps its ordinary skip policy.
                    if sid not in distances:
                        distances[sid] = store.snapshots._descendant_distance_from(sid)
                    wait_distance = distances[sid]
                wait = _candidate_wait(store, item["wait"], candidate,
                                       receipt_cache=receipt_cache, wait_distance=wait_distance,
                                       receipt_keys=receipt_keys, item=item, proofs=proofs)
                if wait is not None:
                    yield item, candidate, wait
            except SnapshotNotDescendant:
                continue
            except (Denied, LimitExceeded, OSError, ValueError) as exc:
                if len(errors) < limit:
                    errors.append(_poll_error_code(exc))


def _retry_generation_path(store):
    return store.root / "ci-wait-observations" / _RETRY_GENERATION_FILE


def _read_retry_generation(store):
    """Read the durable retry head; an absent or invalid file is not a head."""
    path = _retry_generation_path(store)
    try:
        data = loads_finite(safe_read(store.root,
            path.relative_to(store.root).as_posix(), 256))
    except (Denied, LimitExceeded, OSError, ValueError, RecursionError):
        return None
    if (not isinstance(data, dict) or set(data) != {"epoch", "token"}
            or any(not isinstance(data[part], str) or len(data[part]) != 32
                   or any(char not in "0123456789abcdef" for char in data[part])
                   for part in ("epoch", "token"))):
        return None
    return data["token"]


def _rotate_retry_generation(store, epoch):
    """Advance the durable retry head before an observation file is mutated."""
    token = uuid.uuid4().hex
    write_json(_retry_generation_path(store), {"epoch": epoch, "token": token})
    return token


class _Enrollment:
    """Disposable per-current-wait observation receipts, never CI evidence.

    One file per live item; candidate hashes are bounded by retained history.
    The polling writer prunes revisions, vanished candidates and settled items.
    Absence means enrollment/retry is needed, including after interrupted writes.
    """
    def __init__(self, store, epoch, *, receipt_cache=None, receipt_keys=None, proofs=None):
        self.store, self.epoch = store, epoch
        self.cached_item, self.cached_keys = None, set()
        self.directory = store.root / "ci-wait-observations"
        _directory(self.directory)
        mkdir(self.directory)
        if _read_retry_generation(store) is None:
            _rotate_retry_generation(store, epoch)
        resume = (lambda item, receipt: proofs.candidate(item, receipt, advance=False)) if proofs else None
        for path in self.directory.iterdir():
            if path.name == _RETRY_GENERATION_FILE:
                continue
            identifier(path.stem)
            try:
                item = store.current(path.stem)
            except Denied:
                path.unlink()
                continue
            if (item is None or item["status"] not in ("blocked", "doing")
                    or (item.get("wait") or {}).get("kind") not in ("ci", "publication_ci")
                    or _evidence(store, item) is not None):
                path.unlink()
                continue
            keys = set()
            for _, candidate in _candidates(store, item, True, receipt_keys=receipt_keys, resume=resume):
                try:
                    wait = _candidate_wait(store, item["wait"], candidate, receipt_cache=receipt_cache,
                                           receipt_keys=receipt_keys, item=item, proofs=proofs)
                except SnapshotNotDescendant:
                    continue
                if wait is not None:
                    keys.add(self.key(candidate, wait))
            old = self._read(item)
            kept = old & keys
            if kept != old or not kept:
                self._write(item, kept)

    @staticmethod
    def retry_generation(store):
        """Current durable retry token used by the quiet-tick fingerprint."""
        return _read_retry_generation(store)

    @staticmethod
    def key(candidate, wait):
        return digest(canonical([candidate, wait]))

    def _path(self, item):
        identifier(item["id"])
        return self.directory / (item["id"] + ".json")

    def _read(self, item):
        identity = (item["id"], item["rev"])
        if identity != self.cached_item:
            keys = self._read_file(item)
            self.cached_item, self.cached_keys = identity, keys
        return self.cached_keys

    def _read_file(self, item):
        path = self._path(item)
        # Canonical local schema: 64 hex chars + JSON framing per hash,
        # and fixed epoch/revision metadata. No prompt-frame policy applies.
        maximum = 256 + 67 * (self.store.snapshots.history_index + 1)
        try:
            data = loads_finite(safe_read(self.store.root,
                path.relative_to(self.store.root).as_posix(), maximum))
        except FileNotFoundError:
            return set()
        except (Denied, LimitExceeded, ValueError):
            return set()  # corrupt advisory observations force enrollment
        if (not isinstance(data, dict) or data.get("epoch") != self.epoch
                or data.get("rev") != item["rev"]):
            return set()
        keys = data.get("observed")
        if (not isinstance(keys, list) or len(keys) > self.store.snapshots.history_index + 1
                or any(not isinstance(key, str) or len(key) != 64
                       or any(c not in "0123456789abcdef" for c in key) for key in keys)):
            return set()
        return set(keys)

    def _write(self, item, keys):
        path = self._path(item)
        identity = (item["id"], item["rev"])
        before = self.cached_keys if self.cached_item == identity else self._read_file(item)
        if keys != before:
            # The generation is durable before the observation changes: a
            # crash in between forces a full scan, never a hidden retry.
            _rotate_retry_generation(self.store, self.epoch)
        if not keys:
            with contextlib.suppress(FileNotFoundError):
                path.unlink()
                sync_dir(self.directory)
        else:
            write_json(path, {"epoch": self.epoch, "rev": item["rev"],
                              "observed": sorted(keys)})
        self.cached_item, self.cached_keys = (item["id"], item["rev"]), keys

    def needed(self, item, candidate, wait):
        return self.key(candidate, wait) not in self._read(item)

    def set(self, item, candidate, wait, observed):
        keys = self._read(item).copy()
        key = self.key(candidate, wait)
        if observed:
            keys.add(key)
        else:
            keys.discard(key)
        self._write(item, keys)


def _change_page(config, state, limit, changes_reader):
    """One bounded page or its durable drain; no opaque cursor arithmetic."""
    from .vcs import (check_artifacts_cursor, check_branch, parse_ci_status_subject,
                      read_changes_or_none)
    from .vcs_poll_policy import capped_vcs_settings, vcs_poll_status_timeout
    cursor = state.get("ci_changes_cursor")
    if cursor is not None:
        check_artifacts_cursor(cursor)
    pending = state.get("ci_changes_pending")
    if pending is not None:
        if (not isinstance(pending, dict)
                or set(pending) != {"cursor", "next_cursor", "branches", "after"}
                or pending["cursor"] != cursor):
            raise Denied("Invalid pending CI changes")
        check_artifacts_cursor(pending["next_cursor"])
        branches = pending["branches"]
        if not isinstance(branches, list) or len(branches) > limit:
            raise Denied("Invalid pending CI branches")
        for branch in branches:
            check_branch(branch)
        after = pending["after"]
        if after != []:
            if (not isinstance(after, list) or len(after) != 2
                    or not all(isinstance(part, str) for part in after)):
                raise Denied("Invalid pending CI target")
            check_branch(after[0])
            if after[0] not in branches:
                raise Denied("Pending CI target is outside invalidated branches")
            from .vcs import _SHA
            if not _SHA.fullmatch(after[1]):
                raise Denied("Invalid pending CI SHA")
        return pending
    params = {"limit": limit}
    if cursor is not None:
        params["cursor"] = cursor
    settings = capped_vcs_settings(config.vcs, vcs_poll_status_timeout(config))
    page = (changes_reader or read_changes_or_none)(settings, params)
    if page is None:
        return None
    # The injected reader has the same validated-result contract as
    # read_changes_or_none. Validate again at this boundary for fake readers.
    from .vcs import parse_changes
    if (not isinstance(page, dict)
            or set(page) - {"op", "trust", "subjects", "next_cursor"}
            or page.get("op", "changes") != "changes"):
        raise Denied("Invalid normalized CI changes page")
    page = parse_changes({"op": "changes", "cursor": cursor,
                          "subjects": page["subjects"], "next_cursor": page["next_cursor"]},
                         cursor=cursor, limit=limit)
    branches = {branch for subject in page["subjects"]
                if (branch := parse_ci_status_subject(subject)) is not None}
    return {"cursor": cursor, "next_cursor": page["next_cursor"],
            "branches": sorted(branches), "after": []}


def _invalidation_fingerprint(store, epoch, receipt_keys, quiet, proofs, descendants):
    """Cheap heads of every source that can change a waiter scan."""
    try:
        token, seq = store.ci_invalidation_head()
        retry = _Enrollment.retry_generation(store)
        if retry is None:
            return None
        heads = [token, seq, store.snapshots.history_head(),
                 receipt_keys.generation(), retry, epoch, quiet, proofs.generation(), descendants]
        return digest(canonical(heads))
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, AttributeError):
        return None


_AUTHOR_PENDING = "ci-wait-author-pending.json"
_CI_FACT = {"success": "ci_succeeded", "failure": "ci_failed"}


def _result_author_snapshot(store, record, *, unique=False):
    """Only an explicit, unique receipt binding can name a snapshot's author."""
    try:
        receipt = Publication.read_receipt(store.root, record["publication_id"])
        snapshot_id = receipt.get("snapshot_id")
        if snapshot_id is None or (receipt["branch"], receipt["published_sha"]) != (
                record["branch"], record["sha"]):
            return None
        target = record.get("observed_snapshot", record)
        if ("snapshot_id" in target and (target["snapshot_id"], target["code_digest"]) !=
                (snapshot_id, receipt["code_digest"])):
            return None
        if not unique and Publication.receipt_for_key(
                store.root, receipt["branch"], receipt["code_digest"],
                policy=store.publication_evidence) != receipt["publication_id"]:
            return None
        snapshot = store.snapshots.get(snapshot_id)
        if snapshot["code_digest"] == receipt["code_digest"] and snapshot.get("author"):
            return snapshot
    except (Denied, LimitExceeded, ValueError, RecursionError):
        pass
    return None


def _emit_author_fact(project, records_lock, snapshot, record):
    # Timing telemetry remains in durable evidence, but does not change the
    # author's identity for the same terminal checks and run IDs.
    checks = [
        {key: row[key] for key in ("check", "sha", "state", "run") if key in row}
        for row in record["checks"]
    ]
    evidence_id = digest(canonical({
        "snapshot_id": snapshot["id"], "publication_id": record["publication_id"],
        "branch": record["branch"], "sha": record["sha"],
        "checks": checks, "conclusion": record["conclusion"],
    }))
    kind = _CI_FACT[record["conclusion"]]
    detail = held_fact_events.fact_detail(kind, snapshot["id"], evidence_id)
    with reuse_owned_locks((records_lock,)):
        row = held_fact_events.emit_snapshot_fact(project, snapshot, kind, detail, evidence_id)
        if row is not None:
            return row
        # Deduplicated terminal facts return None; only clear the replay marker
        # when the fact is durably confirmed. A transient write/sync/read
        # failure or corrupt state keeps the marker for a later already-due poll.
        if held_fact_events.terminal_fact_confirmed(project, snapshot.get("author"), detail):
            return None
        raise OSError("CI author fact not durably stored")


def _clear_author_pending(pending):
    pending.unlink()
    sync_dir(pending.parent)


def _replay_author_fact(project, pending, records_lock):
    if not os.path.lexists(pending):
        return
    with lock(records_lock):
        # The marker precedes the create-only result. An interrupted write
        # with no exact result cannot emit a fact. Replay doesn't depend on
        # the current item revision or another adapter call.
        try:
            intent = loads_finite(safe_read(project.root, pending.name, 320))
            if (not isinstance(intent, dict) or set(intent) != {"id", "rev", "result_digest", "snapshot_id"}
                    or type(intent["rev"]) is not int or intent["rev"] <= 0
                    or any(not isinstance(intent[key], str) or not DIGEST.fullmatch(intent[key])
                           for key in ("result_digest", "snapshot_id"))):
                raise Denied("Invalid CI author replay marker")
            store = project.work_items
            record = _read(store, intent)
            if (record is not None and record.get("work_item") == intent["id"]
                    and record.get("rev") == intent["rev"]
                    and digest(canonical(record)) == intent["result_digest"]):
                conclusion = record["conclusion"]
                if conclusion in _CI_FACT:
                    snapshot = _result_author_snapshot(store, record)
                    if snapshot is not None and snapshot["id"] == intent["snapshot_id"]:
                        sync_dir(_path(store, intent).parent)
                        _emit_author_fact(project, records_lock, snapshot, record)
        except FileNotFoundError:
            # Another poll may have consumed the marker before lock acquisition.
            if not os.path.lexists(pending):
                return
            raise
        except (Denied, LimitExceeded, ValueError, TypeError, KeyError, RecursionError):
            # Bad evidence never authorizes a wake or blocks future results.
            pass
        _clear_author_pending(pending)


def poll(config, project, state, *, now, interval, reader=None, changes_reader=None):
    from .vcs_poll_policy import (capped_vcs_settings, upstream_fetch_due,
                                  vcs_poll_max_ci_wait_targets, vcs_poll_status_timeout)
    from .vcs import read_via
    if not config.vcs.get("poll_enabled") or not config.vcs.get("command"):
        return None
    if not upstream_fetch_due(state.get("last_ci_wait_poll"), now, interval):
        return None
    state["last_ci_wait_poll"] = now
    limit = vcs_poll_max_ci_wait_targets(config)
    cursor = state.get("ci_wait_cursor")
    # Legacy item/revision/candidate strings have a different ordering. Restart
    # their window safely; subsequent ticks use only exact target pairs.
    cursor = (tuple(cursor) if isinstance(cursor, list) and len(cursor) == 2
              and all(isinstance(part, str) for part in cursor) else ())
    after, before = set(), set()
    errors = []
    store = project.work_items
    receipt_cache, distances = {}, {}  # Never retain resolutions across poll ticks.
    # One lazy key inventory per tick: distinct keys share its single index,
    # stamp and receipt-byte observation; a later poll builds a fresh one.
    receipt_keys = Publication.key_observation(
        store.root, policy=store.publication_evidence)
    descendants = config.vcs.get("ci_wait_descendants", True)
    proofs = ci_ancestry.PollProofs(store)
    pending = project.root / _AUTHOR_PENDING
    records_lock = project.root / "locks" / "records.lock"
    try:
        try:
            _replay_author_fact(project, pending, records_lock)
        except OSError as exc:
            # Keep the marker for retry without blocking unrelated waits.
            errors.append(_poll_error_code(exc))
        enrollment = None
        page = None
        fingerprint = None
        stream = config.vcs.get("change_stream_enabled") is True
        if stream:
            try:
                epoch = state.get("ci_changes_epoch")
                if (not isinstance(epoch, str) or len(epoch) != 32
                        or any(c not in "0123456789abcdef" for c in epoch)):
                    if epoch is not None:
                        raise Denied("Invalid CI observation epoch")
                    epoch = state["ci_changes_epoch"] = uuid.uuid4().hex
                page = _change_page(config, state, limit, changes_reader)
                quiet = (page is not None and not page["branches"]
                         and not page.get("subjects")
                         and state.get("ci_changes_pending") is None)
                fingerprint = _invalidation_fingerprint(store, epoch, receipt_keys, quiet, proofs, descendants)
                if quiet and not errors and fingerprint is not None and fingerprint == state.get("ci_wait_invalidation"):
                    # The change page was already fetched. No waiter can have
                    # changed and no retry is queued, so no scan or status read.
                    return {"event": "ci_wait_poll", "ok": True, "polled": 0,
                            "observed": 0, "errors": []}
                enrollment = _Enrollment(store, epoch, receipt_cache=receipt_cache,
                                         receipt_keys=receipt_keys, proofs=proofs)
            except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError) as exc:
                errors.append(_poll_error_code(exc))
                # Forget untrustworthy progress, not authoritative evidence.
                # A new epoch also makes every surviving waiter an enrollment.
                state["ci_changes_cursor"] = None
                state["ci_changes_pending"] = None
                state["ci_changes_epoch"] = uuid.uuid4().hex
                enrollment = None
                fingerprint = None
        page_after = tuple(page["after"]) if page else ()
        tail = False
        enroll_after, enroll_before = set(), set()
        scan_errors = []
        for item, candidate, wait in _poll_candidates(
                store, descendants, scan_errors, limit,
                receipt_cache=receipt_cache, distances=distances, receipt_keys=receipt_keys,
                proofs=proofs, advance=True):
            target = (wait["branch"], wait["sha"])
            invalidated = (page is not None and wait["branch"] in page["branches"]
                           and target > page_after)
            if page is not None:
                if invalidated:
                    after.add(target)
                    if len(after) > limit:
                        tail = True
                        after.remove(max(after))
                elif enrollment.needed(item, candidate, wait):
                    bucket = enroll_after if target > cursor else enroll_before
                    bucket.add(target)
                    if len(bucket) > limit:
                        bucket.remove(max(bucket))
            else:
                bucket = after if target > cursor else before
                bucket.add(target)
                if len(bucket) > limit:
                    bucket.remove(max(bucket))
        proofs.prune()
        targets = (sorted(after) + sorted(before))[:limit]
        frontier = page_after
        if page is not None:
            # Interleave the ordered invalidation prefix with enrollments using
            # the ordinary pair rotation. Only the next invalidated pair may
            # advance the frontier: selecting a later enrollment cannot skip it.
            invalidated = sorted(after)
            enrolling = enroll_after | enroll_before
            targets = []
            position = cursor
            while len(targets) < limit and (invalidated or enrolling):
                choices = ([invalidated[0]] if invalidated else []) + list(enrolling)
                target = min(choices, key=lambda pair: (pair <= position, pair))
                targets.append(target)
                position = target
                if invalidated and target == invalidated[0]:
                    frontier = list(invalidated.pop(0))
                else:
                    enrolling.remove(target)
            tail = tail or bool(invalidated)
        # Advance the selected window even when reads fail or waiters change.
        if targets:
            state["ci_wait_cursor"] = list(targets[-1])
        targets = set(targets)
        # Lazily read while streaming so the triggering waiter's revision is
        # captured before its adapter call and revalidated afterwards. Cache
        # failures too: no selected pair is queried twice in this tick.
        responses = {}
        absences = _Absences(project, config)
        # Revoke all selected targets before the first call, even if its answer
        # is unreadable or a poll is interrupted midway through its waiters.
        absences.prune(targets)
        observed = 0
        # With no selected pairs the response pass would hit `target not in
        # targets` for every candidate: full enumeration and receipt resolution
        # for no effect. Its only other contribution, scan_errors, is already
        # collected by the first pass over the same unchanged store.
        candidates = (_poll_candidates(store, descendants, scan_errors, limit,
                                       receipt_cache=receipt_cache, distances=distances,
                                       receipt_keys=receipt_keys, proofs=proofs)
                      if targets else ())
        for item, candidate, wait in candidates:
            target = (wait["branch"], wait["sha"])
            if target not in targets:
                continue
            retry_ready = enrollment is None
            try:
                if enrollment is not None:
                    # Durable absence is the retry queue. Clear before calling
                    # the adapter or advancing a page, even for old waiters.
                    enrollment.set(item, candidate, wait, False)
                    retry_ready = True
                if target not in responses:
                    responses[target] = None
                    params = {"branch": wait["branch"], "sha": wait["sha"]}
                    stamp = time()
                    data = (reader(config.vcs, "status", params) if reader else read_via(
                        capped_vcs_settings(config.vcs, vcs_poll_status_timeout(config)),
                        "status", params, preserve_status_rows=True))
                    if _complete_status(params, data):
                        status_rows = parse_status_checks(data)
                        empty = _exact_empty(params, data, status_rows, absences.repository)
                        responses[target] = (status_rows, stamp if empty else None)
                response = responses[target]
                if response is None:
                    continue
                status_rows, empty_at = response
                rows = _terminal_rows(wait, status_rows)
                exact_empty = empty_at is not None and candidate is None
                notice = None
                if (rows is None and status_rows and wait["kind"] == "ci"
                        and getattr(config.roles.get(item["holder"]), "ci_wake", False)):
                    for name in wait["checks"]:
                        row = _exact_check(wait, status_rows, name)
                        if row and (notice := _cancellation(item, row)):
                            break
                if rows is None and enrollment is None and not exact_empty and not notice:
                    continue
                with lock(records_lock):
                    current = project.work_items.current(item["id"])
                    if current != item or _evidence(project.work_items, current) is not None:
                        continue
                    # The adapter call may have raced a new publication;
                    # revalidate uncached before writing authoritative evidence.
                    if _candidate_wait(project.work_items, current["wait"], candidate,
                                       item=current, proofs=proofs) != wait:
                        continue
                    if rows is None:
                        if notice:
                            shared = shared_store(store)
                            if _cancel_observation(shared, item) is None:
                                shared.put(notice, writer="host.ci")
                        if exact_empty:
                            absences.remember(item, wait, empty_at)
                            # Recheck this absence within the existing rotating
                            # poll budget even on a quiet change stream.
                        elif enrollment is not None:
                            enrollment.set(item, candidate, wait, True)
                        continue
                    binding = ("publication_id", "branch", "sha")
                    if wait["kind"] == "publication_ci":
                        binding += ("snapshot_id", "code_digest", "snapshot_relation")
                    if "observed_snapshot" in wait:
                        binding += ("observed_snapshot", "ancestry_distance")
                    if "ancestry_prefix" in wait:
                        binding += ("ancestry_prefix",)
                    record = {"kind": "ci", "trust": "external-untrusted",
                              "work_item": item["id"], "rev": item["rev"],
                              "holder": item["holder"],
                              **{k: wait[k] for k in binding},
                              "wait_digest": digest(canonical(item["wait"])), "checks": rows,
                              "conclusion": _conclusion(rows), "observed_at": observed_now()}
                    record_bytes = canonical(record)
                    if len(record_bytes) > PREVIEW_BYTES:
                        raise Denied("CI wait evidence exceeds byte bound")
                    _read(project.work_items, item)  # screen parents before writing
                    path = _path(project.work_items, item)
                    mkdir(path.parent)
                    sync_dir(path.parent.parent)
                    sync_dir(project.root)
                    # The fresh publication_ci resolution above established
                    # uniqueness; direct receipt waits still need to prove it.
                    # An I/O failure is not an unbound result: leave the wait
                    # eligible for the next scheduled poll before writing evidence.
                    snapshot = _result_author_snapshot(
                        store, record, unique=wait["kind"] == "publication_ci")
                    if snapshot is not None:
                        result_digest = digest(record_bytes)
                        write_json(pending, {"id": item["id"], "rev": item["rev"],
                                             "result_digest": result_digest,
                                             "snapshot_id": snapshot["id"]}, exclusive=True)
                    write_json(path, record, exclusive=True)
                    observed += 1
                    proofs.prune(item)
                    absences.forget(item)
                    if enrollment is not None:
                        enrollment.set(item, candidate, wait, False)
                    # Coarse platform-watch hint only, after durable evidence.
                    # Admission rechecks exact current holder/revision/digest.
                    with contextlib.suppress(OSError, NotImplementedError, Denied):
                        directory = project.root / "waits"
                        _directory(directory)
                        mkdir(directory)
                        touch_directory(directory)
                    if snapshot is not None:
                        _emit_author_fact(project, records_lock, snapshot, record)
                        _clear_author_pending(pending)
            except (Denied, LimitExceeded, OSError, ValueError) as exc:
                if not retry_ready and len(scan_errors) < limit:
                    scan_errors.append(_poll_error_code(exc))
                if len(errors) < limit:
                    errors.append(_poll_error_code(exc))
        errors.extend(scan_errors[:max(0, limit - len(errors))])
        if stream:
            # A fingerprint is reusable only after a clean full pass. Any
            # observation write or retry inside this tick advanced its head.
            state["ci_wait_invalidation"] = (
                fingerprint if fingerprint is not None and not errors and not proofs.pending else None)
        if page is not None:
            if scan_errors:
                # Unknown eligibility cannot be treated as covered. Replay the
                # same invalidation after recovery, without advancing its frontier.
                state["ci_changes_pending"] = page
            elif tail:
                state["ci_changes_pending"] = {**page, "after": frontier}
            else:
                state["ci_changes_cursor"] = page["next_cursor"]
                state["ci_changes_pending"] = None
        return {"event": "ci_wait_poll", "ok": not errors, "polled": len(targets),
                "observed": observed, "errors": errors}
    except (Denied, LimitExceeded, OSError, ValueError) as exc:
        return {"event": "ci_wait_poll", "ok": False, "error": _poll_error_code(exc)}
